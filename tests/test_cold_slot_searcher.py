"""Unit tests for cold_slot_searcher RRF+IPS, batch invariance, stability, and empty metrics."""

from __future__ import annotations

import math
import tempfile
import unittest
from pathlib import Path

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.cargo_bay_stream.contracts import BayChangeEvent, BayOpKind
from cold_bay_index.cold_slot_searcher.contracts import SlotQuerySpec
from cold_bay_index.cold_slot_searcher.rank_calibrator import shifted_logsumexp, shifted_softmax
from cold_bay_index.cold_slot_searcher.service import ColdSlotSearcherService
from cold_bay_index.core.epoch_db import ApronPolicy, EpochDatabase
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService


class TestColdSlotSearcher(unittest.TestCase):
    """Verify , , , and  in cold bay retrieval and ranking."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = EpochDatabase(Path(self.tmp.name) / "search.sqlite3")
        self.policy = ApronPolicy()
        self.seg_svc = ThermalInvertedSegService()
        self.ring = ApronEpochRingService(self.db, self.seg_svc, self.policy)
        self.searcher = ColdSlotSearcherService(self.db, self.ring, self.policy)
        events = (
            BayChangeEvent(
                1, "PEK-C01", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                4.1, 4200.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", ("pharma_gdp",),
            ),
            BayChangeEvent(
                2, "PEK-C02", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                6.2, 3600.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", ("active_container",),
            ),
            BayChangeEvent(
                3, "PEK-C03", "PEK-FRA", "CHILLED_2_8C", BayOpKind.BAY_OPEN,
                4.3, 4500.0, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", ("pharma_gdp", "active_container"),
            ),
        )
        segs, docs, tombs = self.seg_svc.compile_segments(1, events)
        slot = self.ring.stage_epoch(
            "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", segs, list(docs.values()), tombs, epoch_id=1
        )
        self.ring.publish_epoch(slot.epoch_id, slot.lock_version)

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_shifted_softmax_handles_extreme_500_logits(self) -> None:
        """Logits at +-500 remain finite and sum strictly to 1.0."""
        logits = [500.0, 498.0, -500.0]
        lse = shifted_logsumexp(logits)
        probs = shifted_softmax(logits, temperature=1.0)
        self.assertFalse(math.isnan(lse) or math.isinf(lse))
        self.assertAlmostEqual(sum(probs), 1.0, places=9)
        self.assertGreater(probs[0], probs[1])
        self.assertGreater(probs[1], probs[2])

    def test_rrf_ips_scale_invariant_and_position_debiased(self) -> None:
        """Scaling one channel by 100x preserves rank order; IPS boosts deep quality items."""
        lex = {"BAY-A": 12.0, "BAY-B": 9.5, "BAY-C": 7.0}
        thm = {"BAY-A": 0.25, "BAY-B": 0.45, "BAY-C": 0.30}
        fused_base = self.searcher.fuse_ranks_ips(lex, thm)
        fused_scaled = self.searcher.fuse_ranks_ips({k: v * 100.0 for k, v in lex.items()}, thm)
        order_base = sorted(fused_base, key=lambda k: -fused_base[k])
        order_scaled = sorted(fused_scaled, key=lambda k: -fused_scaled[k])
        self.assertEqual(order_base, order_scaled)

        # Item exposed at position 6 gets higher inverse-propensity boost than position 1
        debiased = self.searcher.fuse_ranks_ips(
            {"BAY-TOP": 10.0, "BAY-TAIL": 9.8},
            {"BAY-TOP": 0.49, "BAY-TAIL": 0.51},
            historical_positions={"BAY-TOP": 1, "BAY-TAIL": 6},
        )
        self.assertGreater(debiased["BAY-TAIL"], debiased["BAY-TOP"])

    def test_batch_invariance_with_dynamic_padding_masks(self) -> None:
        """batch=1 scoring matches padded batch=4 scoring within < 1e-6."""
        raw_rows = [
            [4.5, 1.2],
            [2.0, 3.8, 0.5],
            [-500.0, 500.0, 499.0, 495.0],
            [1.0],
        ]
        singles = [self.searcher.score_padded_batch([r], [[1] * len(r)])[0] for r in raw_rows]
        max_w = max(len(r) for r in raw_rows)
        padded = [r + [999.0] * (max_w - len(r)) for r in raw_rows]
        masks = [[1] * len(r) + [0] * (max_w - len(r)) for r in raw_rows]
        batched = self.searcher.score_padded_batch(padded, masks)

        for s_row, b_row in zip(singles, batched):
            for idx, s_val in enumerate(s_row):
                self.assertLess(abs(s_val - b_row[idx]), 1e-6)
            for pad_val in b_row[len(s_row):]:
                self.assertEqual(pad_val, 0.0)

        # All-masked row must produce finite zeros, never NaN
        all_masked = self.searcher.score_padded_batch([[10.0, 20.0]], [[0, 0]])
        self.assertEqual(all_masked[0], (0.0, 0.0))

    def test_empty_hit_set_and_zero_relevant_metrics_no_zero_division(self) -> None:
        """Empty hit sets and empty relevant sets return explicit status codes without ZeroDivisionError."""
        empty_hits = self.searcher.evaluate_hits("q-empty", [], ["PEK-C01", "PEK-C02"])
        self.assertEqual(empty_hits.status_code, "EMPTY_HIT_SET")
        self.assertEqual(empty_hits.ndcg_at_k, 0.0)
        self.assertEqual(empty_hits.f1_at_k, 0.0)

        empty_rel = self.searcher.evaluate_hits("q-norel", ["PEK-C01"], [])
        self.assertEqual(empty_rel.status_code, "EMPTY_RELEVANT_SET")
        self.assertEqual(empty_rel.precision_at_k, 0.0)

    def test_search_returns_ranked_hits_and_caches_by_epoch_digest(self) -> None:
        """Verify search returns ranked hits and hits search_cache on second identical call."""
        spec = SlotQuerySpec(
            query_id="q-1",
            corridor="PEK-FRA",
            thermal_zone="CHILLED_2_8C",
            target_temp_c=4.2,
            min_capacity_kg=3000.0,
            probe_utc="2026-07-15T10:00:00Z",
            required_capabilities=("pharma_gdp",),
        )
        res1 = self.searcher.search(spec)
        self.assertFalse(res1.cache_hit)
        self.assertEqual(res1.status_code, "OK")
        self.assertGreaterEqual(len(res1.hits), 2)
        res2 = self.searcher.search(spec)
        self.assertTrue(res2.cache_hit)
        self.assertEqual(res1.hits, res2.hits)

    def test_search_unknown_corridor_returns_empty_hit_set(self) -> None:
        """Verify querying a missing corridor returns EMPTY_HIT_SET cleanly."""
        spec = SlotQuerySpec(
            query_id="q-miss",
            corridor="SYD-SIN",
            thermal_zone="CHILLED_2_8C",
            target_temp_c=4.0,
            min_capacity_kg=100.0,
            probe_utc="2026-07-15T10:00:00Z",
        )
        res = self.searcher.search(spec)
        self.assertEqual(res.status_code, "EMPTY_HIT_SET")
        self.assertEqual(res.hits, ())


if __name__ == "__main__":
    unittest.main()
