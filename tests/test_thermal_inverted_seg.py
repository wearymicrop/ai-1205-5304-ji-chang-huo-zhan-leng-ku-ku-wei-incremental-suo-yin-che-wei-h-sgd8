"""Unit tests for thermal_inverted_seg immutable tuple postings and tombstones."""

from __future__ import annotations

import unittest

from cold_bay_index.cargo_bay_stream.contracts import BayChangeEvent, BayOpKind
from cold_bay_index.thermal_inverted_seg.contracts import PostingTuple
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService


class TestThermalInvertedSeg(unittest.TestCase):
    """Verify immutable tuple-based posting lists, corridor sharding, and tombstoning."""

    def setUp(self) -> None:
        self.svc = ThermalInvertedSegService()
        self.events = (
            BayChangeEvent(
                1, "PEK-C01", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                4.2, 4000.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", ("pharma_gdp",),
            ),
            BayChangeEvent(
                2, "PEK-C02", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                5.5, 3500.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", ("active_container",),
            ),
            BayChangeEvent(
                3, "PVG-F09", "PVG-LAX", "FROZEN_-18C", BayOpKind.BAY_OPEN,
                -18.2, 5000.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", ("dry_ice_ok",),
            ),
        )

    def test_postings_are_immutable_tuples_sharded_by_corridor(self) -> None:
        """Verify compile_segments produces immutable tuple-backed postings per corridor."""
        segs, docs, tombs = self.svc.compile_segments(1, self.events)
        self.assertEqual(set(segs.keys()), {"PEK-FRA", "PVG-LAX"})
        self.assertEqual(len(docs), 3)
        self.assertEqual(tombs, frozenset())
        pek_seg = segs["PEK-FRA"]
        self.assertIsInstance(pek_seg.postings_by_term, tuple)
        plist = pek_seg.lookup_term("corridor:pek-fra")
        self.assertIsInstance(plist, tuple)
        self.assertIsInstance(plist[0], PostingTuple)
        self.assertEqual([p.bay_id for p in plist], ["PEK-C01", "PEK-C02"])

    def test_tombstone_segment_preserves_prior_immutable_segment(self) -> None:
        """Verify tombstoning returns a new immutable segment without mutating prior epoch."""
        segs, _, _ = self.svc.compile_segments(1, self.events)
        orig = segs["PEK-FRA"]
        updated = self.svc.tombstone_segment(orig, new_epoch_id=2, revoked_bays=["PEK-C01"])
        self.assertEqual(orig.doc_count, 2)
        self.assertEqual(orig.live_bay_ids(), frozenset({"PEK-C01", "PEK-C02"}))
        self.assertEqual(updated.doc_count, 1)
        self.assertEqual(updated.live_bay_ids(), frozenset({"PEK-C02"}))
        self.assertIn("PEK-C01", updated.tombstones)
        self.assertNotEqual(orig.segment_hash, updated.segment_hash)

    def test_revoke_event_in_stream_excludes_bay_and_marks_tombstone(self) -> None:
        """Verify BAY_REVOKE in stream removes bay from postings and records tombstone."""
        events = self.events + (
            BayChangeEvent(
                4, "PEK-C02", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_REVOKE,
                14.0, 3500.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z",
            ),
        )
        segs, docs, tombs = self.svc.compile_segments(1, events)
        self.assertNotIn("PEK-C02", docs)
        self.assertIn("PEK-C02", tombs)
        self.assertEqual(segs["PEK-FRA"].live_bay_ids(), frozenset({"PEK-C01"}))

    def test_encode_and_decode_roundtrip_preserves_hash(self) -> None:
        """Verify JSON serialization/deserialization preserves immutable segment_hash exactly."""
        segs, _, _ = self.svc.compile_segments(7, self.events)
        orig = segs["PEK-FRA"]
        p_json, t_json = self.svc.encode_segment(orig)
        rehydrated = self.svc.decode_segment(7, "PEK-FRA", p_json, t_json)
        self.assertEqual(orig.segment_hash, rehydrated.segment_hash)
        self.assertEqual(orig.postings_by_term, rehydrated.postings_by_term)

    def test_lookup_unknown_term_returns_empty_tuple(self) -> None:
        """Verify lookup_term returns empty tuple () for missing capability terms."""
        segs, _, _ = self.svc.compile_segments(1, self.events)
        self.assertEqual(segs["PVG-LAX"].lookup_term("cap:nonexistent"), ())

    def test_tombstone_all_bays_sets_doc_count_zero(self) -> None:
        """Verify tombstoning every bay in a segment produces doc_count=0 and avg_doc_len=0."""
        segs, _, _ = self.svc.compile_segments(1, self.events)
        cleared = self.svc.tombstone_segment(segs["PVG-LAX"], 2, ["PVG-F09"])
        self.assertEqual(cleared.doc_count, 0)
        self.assertEqual(cleared.avg_doc_len, 0.0)


if __name__ == "__main__":
    unittest.main()
