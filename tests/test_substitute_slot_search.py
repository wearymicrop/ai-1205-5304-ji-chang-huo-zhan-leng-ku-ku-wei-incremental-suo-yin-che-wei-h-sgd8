"""Unit tests for urgent-order substitute-slot gating, separate ranking, and cache recalculation."""

from __future__ import annotations

import dataclasses
import tempfile
import unittest
from pathlib import Path

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.cargo_bay_stream.contracts import BayChangeEvent, BayOpKind
from cold_bay_index.cold_slot_searcher.contracts import SlotQuerySpec
from cold_bay_index.cold_slot_searcher.service import ColdSlotSearcherService
from cold_bay_index.core.epoch_db import ApronPolicy, EpochDatabase
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService


def _event(seq: int, bay_id: str, zone: str, temp: float, kg: float, caps: tuple[str, ...]) -> BayChangeEvent:
    return BayChangeEvent(
        seq,
        bay_id,
        "PEK-FRA",
        zone,
        BayOpKind.BAY_OPEN,
        temp,
        kg,
        "2026-06-01T00:00:00Z",
        "2026-12-31T00:00:00Z",
        caps,
    )


class TestSubstituteSlotSearch(unittest.TestCase):
    """Verify strict primary hits, compatibility-gated substitutes, and policy-bound cache keys."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = EpochDatabase(Path(self.tmp.name) / "substitute.sqlite3")
        self.policy = ApronPolicy()
        self.seg_svc = ThermalInvertedSegService()
        self.ring = ApronEpochRingService(self.db, self.seg_svc, self.policy)
        self.searcher = ColdSlotSearcherService(self.db, self.ring, self.policy)
        events = (
            # Exact-zone bays
            _event(1, "PEK-C01", "CHILLED_2_8C", 4.2, 4200.0, ("pharma_gdp", "active_container")),
            _event(2, "PEK-C02", "CHILLED_2_8C", 5.5, 3500.0, ("active_container",)),
            # Cross-zone near-temperature bays carrying every required capability
            _event(3, "PEK-F11", "FROZEN_-18C", 2.6, 4800.0, ("pharma_gdp", "active_container")),
            _event(4, "PEK-P12", "PHARMA_15_25C", 6.0, 4600.0, ("pharma_gdp", "active_container")),
            # Cross-zone bay missing a required capability
            _event(5, "PEK-F13", "FROZEN_-18C", 3.0, 4700.0, ("active_container",)),
            # Cross-zone bay outside the 3.0C tolerance (|10.5 - 4.0| = 6.5)
            _event(6, "PEK-P14", "PHARMA_15_25C", 10.5, 4600.0, ("pharma_gdp", "active_container")),
        )
        segs, docs, tombs = self.seg_svc.compile_segments(1, events)
        slot = self.ring.stage_epoch(
            "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z", segs, list(docs.values()), tombs, epoch_id=1
        )
        self.ring.publish_epoch(slot.epoch_id, slot.lock_version)
        self.probe = "2026-07-15T10:00:00Z"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def _query(self, **overrides: object) -> SlotQuerySpec:
        base: dict[str, object] = dict(
            query_id="q-sub",
            corridor="PEK-FRA",
            thermal_zone="CHILLED_2_8C",
            target_temp_c=4.0,
            min_capacity_kg=4000.0,
            probe_utc=self.probe,
            required_capabilities=("pharma_gdp",),
        )
        base.update(overrides)
        return SlotQuerySpec(**base)  # type: ignore[arg-type]

    def test_primary_hits_strictly_target_zone_with_all_capabilities(self) -> None:
        """Primary results never include cross-zone or capability-incomplete bays."""
        res = self.searcher.search(self._query())
        self.assertEqual(res.status_code, "OK")
        self.assertFalse(res.substitution_applied)
        self.assertEqual(res.substitute_hits, ())
        hit_ids = [h.bay_id for h in res.hits]
        self.assertEqual(hit_ids, ["PEK-C01"])
        # PEK-C02 lacks pharma_gdp and is under capacity; cross-zone bays are excluded entirely.
        self.assertNotIn("PEK-C02", hit_ids)
        self.assertTrue(all(h.bay_id.startswith("PEK-C") for h in res.hits))

    def test_non_urgent_or_unflagged_query_directly_rejects_when_no_primary_match(self) -> None:
        """Without both urgent and allow_substitution flags, no-exact-match yields a clean reject."""
        no_match = self._query(min_capacity_kg=4500.0)
        plain = self.searcher.search(no_match)
        self.assertEqual(plain.status_code, "EMPTY_HIT_SET")
        self.assertEqual(plain.hits, ())
        self.assertEqual(plain.substitute_hits, ())

        urgent_only = self.searcher.search(dataclasses.replace(no_match, urgent=True))
        self.assertEqual(urgent_only.status_code, "EMPTY_HIT_SET")
        self.assertEqual(urgent_only.substitute_hits, ())

        flag_only = self.searcher.search(dataclasses.replace(no_match, allow_substitution=True))
        self.assertEqual(flag_only.status_code, "EMPTY_HIT_SET")
        self.assertEqual(flag_only.substitute_hits, ())

    def test_urgent_opt_in_returns_compatible_substitutes_ranked_separately(self) -> None:
        """Substitutes require both flags, pass zone compatibility + tolerance, and rank alone."""
        no_match = self._query(min_capacity_kg=4500.0, urgent=True, allow_substitution=True)
        res = self.searcher.search(no_match)
        self.assertEqual(res.status_code, "SUBSTITUTE_ONLY")
        self.assertTrue(res.substitution_applied)
        self.assertEqual(res.hits, ())
        sub_ids = [h.bay_id for h in res.substitute_hits]
        # PEK-F13 fails capabilities; PEK-P14 fails tolerance; only F11 and P12 survive.
        self.assertEqual(set(sub_ids), {"PEK-F11", "PEK-P12"})
        for hit in res.substitute_hits:
            self.assertEqual(hit.target_zone, "CHILLED_2_8C")
            self.assertNotEqual(hit.substitute_zone, "CHILLED_2_8C")
            self.assertLessEqual(hit.temp_deviation_c, self.policy.substitute_temp_tolerance_c)
            self.assertTrue(hit.downweight_reason.startswith("SUBSTITUTE_ZONE_DOWNGRADE"))
            self.assertEqual(hit.rule_id, "SUB-ZONE-COMPAT")
            self.assertGreater(hit.penalty_factor, 0.0)
            self.assertLess(hit.adjusted_score, hit.rrf_ips_score)

    def test_substitute_ranking_prefers_smaller_temperature_deviation(self) -> None:
        """Within the substitute population the closer-temperature bay ranks first."""
        no_match = self._query(min_capacity_kg=4500.0, urgent=True, allow_substitution=True)
        res = self.searcher.search(no_match)
        deviations = {h.bay_id: h.temp_deviation_c for h in res.substitute_hits}
        self.assertLess(deviations["PEK-F11"], deviations["PEK-P12"])
        self.assertEqual(res.substitute_hits[0].bay_id, "PEK-F11")

    def test_direction_aware_substitution_graph_blocks_incompatible_zones(self) -> None:
        """Frozen target zone has no permitted substitutes; warmer zones never substitute it."""
        frozen_query = SlotQuerySpec(
            query_id="q-frozen",
            corridor="PEK-FRA",
            thermal_zone="FROZEN_-18C",
            target_temp_c=-18.0,
            min_capacity_kg=6000.0,
            probe_utc=self.probe,
            required_capabilities=("pharma_gdp",),
            urgent=True,
            allow_substitution=True,
        )
        res = self.searcher.search(frozen_query)
        self.assertEqual(res.status_code, "EMPTY_HIT_SET")
        self.assertEqual(res.substitute_hits, ())

    def _rebuild_searcher(self, policy: ApronPolicy) -> ColdSlotSearcherService:
        """Rebuild ring + searcher over the same WAL DB under a replacement policy.

        The epoch ring owns combined_digest (it folds in policy_digest), so a rule
        update must be visible to both components; persisted segments are shared.
        """
        ring = ApronEpochRingService(self.db, self.seg_svc, policy)
        return ColdSlotSearcherService(self.db, ring, policy)

    def test_tolerance_update_changes_digest_and_recalculates_without_stale_cache(self) -> None:
        """Widening tolerance admits more substitutes under a new digest; old cache never reused."""
        no_match = self._query(min_capacity_kg=4500.0, urgent=True, allow_substitution=True)
        before = self.searcher.search(no_match)
        self.assertEqual({h.bay_id for h in before.substitute_hits}, {"PEK-F11", "PEK-P12"})
        first_digest = before.cache_digest
        self.assertFalse(before.cache_hit)

        # A second identical call under the unchanged policy is served from cache.
        cached = self.searcher.search(no_match)
        self.assertTrue(cached.cache_hit)
        self.assertEqual(cached.cache_digest, first_digest)

        widened = dataclasses.replace(self.policy, substitute_temp_tolerance_c=8.0)
        reworked = self._rebuild_searcher(widened)
        after = reworked.search(no_match)
        self.assertFalse(after.cache_hit)
        self.assertNotEqual(after.cache_digest, first_digest)
        # PEK-P14 (6.5C deviation) now clears the widened tolerance.
        self.assertEqual(
            {h.bay_id for h in after.substitute_hits}, {"PEK-F11", "PEK-P12", "PEK-P14"}
        )
        # No stale rows bound to the previous digest may remain.
        stale = self.db.query_one_tuple(
            "SELECT COUNT(*) FROM search_cache WHERE cache_digest != ?", (after.cache_digest,)
        )
        self.assertEqual(int(stale[0]), 0)

    def test_substitution_rule_graph_update_changes_digest_and_result_set(self) -> None:
        """Removing a zone from the substitution map removes its bays and changes the digest."""
        no_match = self._query(min_capacity_kg=4500.0, urgent=True, allow_substitution=True)
        before = self.searcher.search(no_match)
        restricted_map = (
            ("FROZEN_-18C", ()),
            ("CHILLED_2_8C", ("FROZEN_-18C",)),
            ("PHARMA_15_25C", ("CHILLED_2_8C",)),
        )
        restricted_policy = dataclasses.replace(self.policy, zone_substitution_map=restricted_map)
        reworked = self._rebuild_searcher(restricted_policy)
        after = reworked.search(no_match)
        self.assertNotEqual(before.cache_digest, after.cache_digest)
        self.assertEqual([h.bay_id for h in after.substitute_hits], ["PEK-F11"])
        self.assertEqual(
            after.substitute_hits[0].substitute_zone, "FROZEN_-18C"
        )

    def test_primary_and_substitute_populations_never_overlap(self) -> None:
        """When exact-zone capacity exists, primary hits stay separate from substitute hits."""
        res = self.searcher.search(self._query(urgent=True, allow_substitution=True))
        self.assertEqual(res.status_code, "OK")
        primary_ids = {h.bay_id for h in res.hits}
        sub_ids = {h.bay_id for h in res.substitute_hits}
        self.assertTrue(primary_ids)
        self.assertTrue(sub_ids)
        self.assertTrue(primary_ids.isdisjoint(sub_ids))
        self.assertFalse(res.substitution_applied)


if __name__ == "__main__":
    unittest.main()
