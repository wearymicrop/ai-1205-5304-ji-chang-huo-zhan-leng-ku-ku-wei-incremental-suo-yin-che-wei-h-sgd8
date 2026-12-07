"""Unit tests for ghost_bay_sweeper ghost detection and zero-ghost reconciliation."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.cargo_bay_stream.contracts import BayChangeEvent, BayOpKind
from cold_bay_index.chiller_fault_revoke.service import ChillerFaultRevokeService
from cold_bay_index.core.epoch_db import ApronPolicy, EpochDatabase
from cold_bay_index.ghost_bay_sweeper.service import GhostBaySweeperService
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService


class TestGhostBaySweeper(unittest.TestCase):
    """Verify ghost bay detection for revoked and expired bays and automated reconciliation."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = EpochDatabase(Path(self.tmp.name) / "sweep.sqlite3")
        self.policy = ApronPolicy()
        self.seg_svc = ThermalInvertedSegService()
        self.ring = ApronEpochRingService(self.db, self.seg_svc, self.policy)
        self.revoker = ChillerFaultRevokeService(self.db, self.ring, self.seg_svc, self.policy)
        self.sweeper = GhostBaySweeperService(self.db, self.ring, self.revoker)

        events = (
            BayChangeEvent(
                1, "PEK-C01", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                4.2, 4200.0, "2026-06-01T00:00:00Z", "2026-08-01T00:00:00Z",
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

    def test_clean_epoch_reports_zero_ghosts(self) -> None:
        """Verify healthy published epoch passes inspect_ghosts with CLEAN_ZERO_GHOSTS."""
        report = self.sweeper.inspect_ghosts(as_of_utc="2026-07-15T00:00:00Z")
        self.assertEqual(report.ghost_count, 0)
        self.assertEqual(report.status_code, "CLEAN_ZERO_GHOSTS")

    def test_detects_and_sweeps_revoked_registry_ghost_bay(self) -> None:
        """Verify bay marked REVOKED in bay_registry but still in segment is swept to zero ghosts."""
        self.db.run_dml("UPDATE bay_registry SET bay_status = 'REVOKED' WHERE bay_id = 'PEK-C01'")
        initial = self.sweeper.inspect_ghosts(as_of_utc="2026-07-15T00:00:00Z")
        self.assertEqual(initial.ghost_count, 1)
        self.assertEqual(initial.revoked_ghost_bays, ("PEK-C01",))

        repaired = self.sweeper.sweep_ghosts(as_of_utc="2026-07-15T00:00:00Z")
        self.assertEqual(repaired.ghost_count, 0)
        self.assertEqual(repaired.status_code, "REPAIRED_ZERO_GHOSTS")
        self.assertIsNotNone(repaired.repaired_epoch_id)

    def test_detects_and_sweeps_expired_bay_at_exact_valid_until_boundary(self) -> None:
        """Verify bay reaching exact valid_until boundary is flagged expired and swept."""
        initial = self.sweeper.inspect_ghosts(as_of_utc="2026-08-01T00:00:00Z")
        self.assertEqual(initial.expired_ghost_bays, ("PEK-C01",))
        repaired = self.sweeper.sweep_ghosts(as_of_utc="2026-08-01T00:00:00Z")
        self.assertEqual(repaired.ghost_count, 0)
        self.assertEqual(repaired.live_indexed_bays, ("PEK-C02",))

    def test_sweep_noop_when_clean(self) -> None:
        """Verify sweep_ghosts returns CLEAN_ZERO_GHOSTS without cutting extra epoch when clean."""
        res = self.sweeper.sweep_ghosts(as_of_utc="2026-07-01T00:00:00Z")
        self.assertEqual(res.status_code, "CLEAN_ZERO_GHOSTS")
        self.assertIsNone(res.repaired_epoch_id)
        self.assertEqual(res.epoch_id, 1)

    def test_sweep_after_chiller_revocation_remains_clean(self) -> None:
        """Verify normal chiller revocation leaves zero ghost bays behind."""
        self.revoker.revoke_bays("CHILLER-A1", "ALM-TEMP", ["PEK-C02"])
        report = self.sweeper.inspect_ghosts(as_of_utc="2026-07-01T00:00:00Z")
        self.assertEqual(report.ghost_count, 0)
        self.assertEqual(report.live_indexed_bays, ("PEK-C01",))

    def test_registry_live_bays_matches_indexed_live_bays_after_sweep(self) -> None:
        """Verify live_indexed_bays equals registry_live_bays and dual-epoch diff matches."""
        self.db.run_dml("UPDATE bay_registry SET bay_status = 'REVOKED' WHERE bay_id = 'PEK-C02'")
        repaired = self.sweeper.sweep_ghosts(as_of_utc="2026-07-01T00:00:00Z")
        self.assertEqual(repaired.live_indexed_bays, repaired.registry_live_bays)
        self.assertTrue(self.sweeper.assert_zero_ghosts(as_of_utc="2026-07-01T00:00:00Z"))
        self.assertEqual(len(repaired.corridor_breakdowns), 1)
        diff = self.sweeper.compare_epochs(1, repaired.epoch_id)
        self.assertEqual(diff.removed_bays, ("PEK-C02",))
        self.assertEqual(diff.newly_tombstoned, ("PEK-C02",))


if __name__ == "__main__":
    unittest.main()
