"""Unit tests for apron_index_ledger snapshot logging and invariant audits."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.apron_index_ledger.service import ApronIndexLedgerService
from cold_bay_index.cargo_bay_stream.contracts import BayChangeEvent, BayOpKind
from cold_bay_index.chiller_fault_revoke.service import ChillerFaultRevokeService
from cold_bay_index.cold_slot_searcher.contracts import SlotQuerySpec
from cold_bay_index.cold_slot_searcher.service import ColdSlotSearcherService
from cold_bay_index.core.epoch_db import ApronPolicy, EpochDatabase
from cold_bay_index.ghost_bay_sweeper.service import GhostBaySweeperService
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService


class TestApronIndexLedger(unittest.TestCase):
    """Verify ledger persistence, zero-ghost audit, batch parity, and stale cache audit."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = EpochDatabase(Path(self.tmp.name) / "ledger.sqlite3")
        self.policy = ApronPolicy()
        self.seg_svc = ThermalInvertedSegService()
        self.ring = ApronEpochRingService(self.db, self.seg_svc, self.policy)
        self.searcher = ColdSlotSearcherService(self.db, self.ring, self.policy)
        self.revoker = ChillerFaultRevokeService(self.db, self.ring, self.seg_svc, self.policy)
        self.sweeper = GhostBaySweeperService(self.db, self.ring, self.revoker)
        self.ledger = ApronIndexLedgerService(self.db, self.ring, self.searcher, self.sweeper)

        events = (
            BayChangeEvent(
                1, "PEK-C01", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                4.2, 4200.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z",
            ),
            BayChangeEvent(
                2, "PEK-C02", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                5.0, 3500.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z",
            ),
        )
        segs, docs, tombs = self.seg_svc.compile_segments(1, events)
        slot = self.ring.stage_epoch(
            "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", segs, list(docs.values()), tombs, epoch_id=1
        )
        self.ring.publish_epoch(slot.epoch_id, slot.lock_version)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_verify_and_record_passes_all_invariants(self) -> None:
        """Verify full invariant audit confirms zero ghosts, <1e-6 batch parity, and clean cache."""
        audit, rec = self.ledger.verify_and_record("BASELINE_AUDIT", as_of_utc="2026-07-01T00:00:00Z")
        self.assertTrue(audit.overall_passed)
        self.assertTrue(audit.zero_ghosts_ok)
        self.assertTrue(audit.batch_invariance_ok)
        self.assertTrue(audit.cache_invalidation_ok)
        self.assertLess(audit.batch_parity_max_diff, 1e-6)
        self.assertEqual(rec.event_kind, "BASELINE_AUDIT")

    def test_audit_flags_ghost_bay_when_registry_diverges(self) -> None:
        """Verify invariant audit detects ghost bay if registry status diverges from segment."""
        self.db.run_dml("UPDATE bay_registry SET bay_status = 'REVOKED' WHERE bay_id = 'PEK-C01'")
        audit, _ = self.ledger.verify_and_record("DIVERGE_AUDIT", as_of_utc="2026-07-01T00:00:00Z")
        self.assertFalse(audit.overall_passed)
        self.assertFalse(audit.zero_ghosts_ok)
        self.assertEqual(audit.ghost_count, 1)

    def test_audit_confirms_zero_stale_cache_after_revocation(self) -> None:
        """Verify revoking a bay cleans search_cache so stale_cache_rows == 0."""
        self.searcher.search(
            SlotQuerySpec("q1", "PEK-FRA", "CHILLED_2_8C", 4.2, 1000.0, "2026-07-01T00:00:00Z")
        )
        self.revoker.revoke_bays("CHILLER-A1", "ALM-TEST", ["PEK-C01"])
        audit, _ = self.ledger.verify_and_record("POST_REVOKE", as_of_utc="2026-07-01T00:00:00Z")
        self.assertTrue(audit.cache_invalidation_ok)
        self.assertEqual(audit.stale_cache_rows, 0)

    def test_record_event_persists_custom_ledger_id(self) -> None:
        """Verify record_event stores explicit ledger_id and metadata JSON."""
        rec = self.ledger.record_event(
            "MANUAL_CHECK", epoch_id=1, ghost_count=0, parity_max_diff=0.0, summary={"ok": True}, ledger_id="ldg-custom-1"
        )
        self.assertEqual(rec.ledger_id, "ldg-custom-1")
        recent = self.ledger.recent_records(limit=5)
        self.assertEqual(recent[0].ledger_id, "ldg-custom-1")

    def test_recent_records_respects_limit_and_descending_order(self) -> None:
        """Verify recent_records returns newest records first bounded by limit."""
        for idx in range(4):
            self.ledger.record_event("STEP", 1, 0, 0.0, {"idx": idx}, ledger_id=f"ldg-{idx}")
        rows = self.ledger.recent_records(limit=2)
        self.assertEqual([r.ledger_id for r in rows], ["ldg-3", "ldg-2"])

    def test_ledger_recovers_after_sweeper_reconciliation(self) -> None:
        """Verify audit passes again immediately after ghost_bay_sweeper reconciles segment."""
        self.db.run_dml("UPDATE bay_registry SET bay_status = 'REVOKED' WHERE bay_id = 'PEK-C02'")
        self.sweeper.sweep_ghosts(as_of_utc="2026-07-01T00:00:00Z")
        audit, _ = self.ledger.verify_and_record("RECOVERED", as_of_utc="2026-07-01T00:00:00Z")
        self.assertTrue(audit.overall_passed)
        self.assertEqual(audit.ghost_count, 0)


if __name__ == "__main__":
    unittest.main()
