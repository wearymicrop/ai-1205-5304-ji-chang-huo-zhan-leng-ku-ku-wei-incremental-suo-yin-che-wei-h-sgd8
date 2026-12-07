"""Unit tests for apron_epoch_ring CAS locks and schedule window checks."""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.cargo_bay_stream.contracts import BayChangeEvent, BayOpKind
from cold_bay_index.core.epoch_db import ApronFault, ApronPolicy, EpochDatabase
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService


class TestApronEpochRing(unittest.TestCase):
    """Verify atomic epoch ring transitions, CAS optimistic locking, and window overlaps."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = EpochDatabase(Path(self.tmp.name) / "ring.sqlite3")
        self.seg_svc = ThermalInvertedSegService()
        self.ring = ApronEpochRingService(self.db, self.seg_svc, ApronPolicy())
        self.sample_ev = (
            BayChangeEvent(
                1, "PEK-C01", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                4.2, 4200.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z",
            ),
        )

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_stale_lock_version_rejected_without_overwriting_published_head(self) -> None:
        """Stale expected_lock_version raises STALE_EPOCH_LOCK cleanly."""
        segs, docs, tombs = self.seg_svc.compile_segments(1, self.sample_ev)
        slot = self.ring.stage_epoch(
            "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", segs, list(docs.values()), tombs, epoch_id=1
        )
        published = self.ring.publish_epoch(slot.epoch_id, expected_lock_version=slot.lock_version)
        self.assertEqual(published.state, "PUBLISHED")
        self.assertEqual(published.lock_version, 2)

        segs2, docs2, tombs2 = self.seg_svc.compile_segments(2, self.sample_ev)
        slot2 = self.ring.stage_epoch(
            "2026-12-31T00:00:00Z", "2027-06-01T00:00:00Z", segs2, list(docs2.values()), tombs2, epoch_id=2
        )
        with self.assertRaises(ApronFault) as ctx:
            self.ring.publish_epoch(slot2.epoch_id, expected_lock_version=99)
        self.assertEqual(ctx.exception.reason_code, "STALE_EPOCH_LOCK")
        self.assertEqual(self.ring.get_head().head_epoch.epoch_id, 1)

    def test_overlapping_staged_and_published_windows_flagged(self) -> None:
        """Overlapping flight schedule windows raise EPOCH_WINDOW_OVERLAP."""
        segs1, docs1, _ = self.seg_svc.compile_segments(1, self.sample_ev)
        s1 = self.ring.stage_epoch("2026-06-01T00:00:00Z", "2026-09-01T00:00:00Z", segs1, list(docs1.values()), epoch_id=1)
        self.ring.publish_epoch(s1.epoch_id, s1.lock_version)

        segs2, docs2, _ = self.seg_svc.compile_segments(2, self.sample_ev)
        self.ring.stage_epoch("2026-08-01T00:00:00Z", "2026-10-01T00:00:00Z", segs2, list(docs2.values()), epoch_id=2)
        overlaps = self.ring.detect_overlaps()
        self.assertEqual(len(overlaps), 1)
        self.assertEqual(overlaps[0].reason_code, "EPOCH_WINDOW_OVERLAP")
        self.assertEqual(overlaps[0].overlap_from, "2026-08-01T00:00:00Z")

    def test_publishing_supersedes_previous_epoch_atomically(self) -> None:
        """Verify publishing epoch 2 transitions epoch 1 to SUPERSEDED."""
        segs1, docs1, _ = self.seg_svc.compile_segments(1, self.sample_ev)
        s1 = self.ring.stage_epoch("2026-06-01T00:00:00Z", "2026-09-01T00:00:00Z", segs1, list(docs1.values()), epoch_id=1)
        self.ring.publish_epoch(s1.epoch_id, s1.lock_version)

        segs2, docs2, _ = self.seg_svc.compile_segments(2, self.sample_ev)
        s2 = self.ring.stage_epoch("2026-09-01T00:00:00Z", "2026-12-01T00:00:00Z", segs2, list(docs2.values()), epoch_id=2)
        self.ring.publish_epoch(s2.epoch_id, s2.lock_version)

        self.assertEqual(self.ring.load_epoch(1).state, "SUPERSEDED")
        self.assertEqual(self.ring.get_head().head_epoch.epoch_id, 2)

    def test_rollback_restores_target_epoch_and_marks_faulty_rolled_back(self) -> None:
        """Verify rollback_to_epoch sets faulty epoch ROLLED_BACK and restores target epoch."""
        segs1, docs1, _ = self.seg_svc.compile_segments(1, self.sample_ev)
        s1 = self.ring.stage_epoch("2026-06-01T00:00:00Z", "2026-09-01T00:00:00Z", segs1, list(docs1.values()), epoch_id=1)
        self.ring.publish_epoch(s1.epoch_id, s1.lock_version)

        segs2, docs2, _ = self.seg_svc.compile_segments(2, self.sample_ev)
        s2 = self.ring.stage_epoch("2026-09-01T00:00:00Z", "2026-12-01T00:00:00Z", segs2, list(docs2.values()), epoch_id=2)
        self.ring.publish_epoch(s2.epoch_id, s2.lock_version)

        e1_now = self.ring.load_epoch(1)
        restored = self.ring.rollback_to_epoch(1, e1_now.lock_version, faulty_epoch_id=2)
        self.assertEqual(restored.state, "PUBLISHED")
        self.assertEqual(self.ring.load_epoch(2).state, "ROLLED_BACK")

    def test_ring_slot_wraps_by_capacity(self) -> None:
        """Verify ring_slot wraps modulo epoch_ring_capacity."""
        policy = ApronPolicy(epoch_ring_capacity=4)
        ring_small = ApronEpochRingService(self.db, self.seg_svc, policy)
        segs, docs, _ = self.seg_svc.compile_segments(5, self.sample_ev)
        slot = ring_small.stage_epoch("2026-06-01T00:00:00Z", "2026-07-01T00:00:00Z", segs, list(docs.values()), epoch_id=5)
        self.assertEqual(slot.ring_slot, 1)

    def test_inverted_epoch_window_rejected(self) -> None:
        """Verify stage_epoch rejects active_from >= active_to with INVALID_EPOCH_WINDOW."""
        segs, _, _ = self.seg_svc.compile_segments(1, self.sample_ev)
        with self.assertRaises(ApronFault) as ctx:
            self.ring.stage_epoch("2026-07-01T00:00:00Z", "2026-07-01T00:00:00Z", segs, epoch_id=1)
        self.assertEqual(ctx.exception.reason_code, "INVALID_EPOCH_WINDOW")


if __name__ == "__main__":
    unittest.main()
