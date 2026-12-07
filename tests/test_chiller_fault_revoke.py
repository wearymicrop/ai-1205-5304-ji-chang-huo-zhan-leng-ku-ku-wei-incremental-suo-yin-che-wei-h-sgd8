"""Unit tests for chiller_fault_revoke excursion alarms, rollback, and cache invalidation."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.cargo_bay_stream.contracts import BayChangeEvent, BayOpKind
from cold_bay_index.chiller_fault_revoke.contracts import ChillerTelemetryReading
from cold_bay_index.chiller_fault_revoke.service import ChillerFaultRevokeService
from cold_bay_index.cold_slot_searcher.contracts import SlotQuerySpec
from cold_bay_index.cold_slot_searcher.service import ColdSlotSearcherService
from cold_bay_index.core.epoch_db import ApronFault, ApronPolicy, EpochDatabase
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService


class TestChillerFaultRevoke(unittest.TestCase):
    """Verify thermal excursion triggers, tombstoned epoch cutover, rollback, and cache purge."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = EpochDatabase(Path(self.tmp.name) / "revoke.sqlite3")
        self.policy = ApronPolicy(excursion_limit_consecutive=2)
        self.seg_svc = ThermalInvertedSegService()
        self.ring = ApronEpochRingService(self.db, self.seg_svc, self.policy)
        self.searcher = ColdSlotSearcherService(self.db, self.ring, self.policy)
        self.revoker = ChillerFaultRevokeService(self.db, self.ring, self.seg_svc, self.policy)
        events = (
            BayChangeEvent(
                1, "PEK-C01", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                4.2, 4200.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", ("pharma_gdp",),
            ),
            BayChangeEvent(
                2, "PEK-C02", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                5.0, 3500.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", ("active_container",),
            ),
        )
        segs, docs, tombs = self.seg_svc.compile_segments(1, events)
        slot = self.ring.stage_epoch(
            "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", segs, list(docs.values()), tombs, epoch_id=1
        )
        self.ring.publish_epoch(slot.epoch_id, slot.lock_version)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_consecutive_excursion_triggers_revocation_and_invalidates_cache(self) -> None:
        """Chiller excursion cuts a tombstoned epoch and purges stale search_cache."""
        query = SlotQuerySpec(
            "q-cache", "PEK-FRA", "CHILLED_2_8C", 4.2, 1000.0, "2026-07-15T10:00:00Z"
        )
        before = self.searcher.search(query)
        self.assertEqual([h.bay_id for h in before.hits], ["PEK-C01", "PEK-C02"])

        readings = (
            ChillerTelemetryReading("CHILLER-A1", "PEK-C01", "CHILLED_2_8C", 10.5, "OK", "2026-07-15T10:01:00Z"),
            ChillerTelemetryReading("CHILLER-A1", "PEK-C01", "CHILLED_2_8C", 11.2, "OK", "2026-07-15T10:02:00Z"),
        )
        vouchers = self.revoker.evaluate_and_revoke(readings)
        self.assertEqual(len(vouchers), 1)
        self.assertEqual(vouchers[0].revoked_bays, ("PEK-C01",))
        self.assertGreaterEqual(vouchers[0].purged_cache_rows, 1)

        after = self.searcher.search(query)
        self.assertFalse(after.cache_hit)
        self.assertEqual([h.bay_id for h in after.hits], ["PEK-C02"])

    def test_single_transient_spike_does_not_revoke(self) -> None:
        """Verify a single out-of-range reading followed by recovery does not trip revocation."""
        readings = (
            ChillerTelemetryReading("CHILLER-A1", "PEK-C01", "CHILLED_2_8C", 9.8, "OK", "2026-07-15T10:01:00Z"),
            ChillerTelemetryReading("CHILLER-A1", "PEK-C01", "CHILLED_2_8C", 4.5, "OK", "2026-07-15T10:02:00Z"),
        )
        vouchers = self.revoker.evaluate_and_revoke(readings)
        self.assertEqual(vouchers, [])

    def test_compressor_alarm_revokes_immediately_on_single_sample(self) -> None:
        """Verify explicit ALM-COMP-TRIP alarm revokes bay immediately without waiting."""
        readings = (
            ChillerTelemetryReading("CHILLER-B2", "PEK-C02", "CHILLED_2_8C", 4.9, "ALM-COMP-TRIP", "2026-07-15T10:03:00Z"),
        )
        vouchers = self.revoker.evaluate_and_revoke(readings)
        self.assertEqual(len(vouchers), 1)
        self.assertEqual(vouchers[0].fault_code, "ALM-COMP-TRIP")
        self.assertEqual(vouchers[0].revoked_bays, ("PEK-C02",))

    def test_rollback_to_prior_healthy_epoch_restores_pointer_and_records_voucher(self) -> None:
        """Verify rollback_epoch reverts head to epoch 1 and records EPOCH_POINTER_REVERT voucher."""
        events2 = (
            BayChangeEvent(
                3, "PEK-C01", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                4.2, 4200.0, "2026-12-31T00:00:00Z", "2027-06-01T00:00:00Z",
            ),
        )
        segs2, docs2, tombs2 = self.seg_svc.compile_segments(2, events2)
        s2 = self.ring.stage_epoch(
            "2026-12-31T00:00:00Z", "2027-06-01T00:00:00Z", segs2, list(docs2.values()), tombs2, epoch_id=2
        )
        self.ring.publish_epoch(s2.epoch_id, s2.lock_version)

        voucher = self.revoker.rollback_epoch("CHILLER-A1", "ALM-EPOCH-CORRUPT", target_epoch_id=1)
        self.assertEqual(voucher.rollback_mode, "EPOCH_POINTER_REVERT")
        self.assertEqual(self.ring.get_head().head_epoch.epoch_id, 1)
        self.assertEqual(self.ring.load_epoch(2).state, "ROLLED_BACK")

    def test_revoke_empty_bay_list_raises_fault(self) -> None:
        """Verify direct revoke_bays with empty sequence raises NO_FAULTY_BAYS."""
        with self.assertRaises(ApronFault) as ctx:
            self.revoker.revoke_bays("CHILLER-A1", "ALM-NONE", [])
        self.assertEqual(ctx.exception.reason_code, "NO_FAULTY_BAYS")

    def test_list_vouchers_returns_persisted_rows(self) -> None:
        """Verify list_vouchers retrieves stored revocation vouchers newest-first."""
        self.revoker.revoke_bays("CHILLER-A1", "ALM-TEST", ["PEK-C01"])
        rows = self.revoker.list_vouchers()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["fault_code"], "ALM-TEST")


if __name__ == "__main__":
    unittest.main()
