"""Command-line interface for cold_bay_index publishing, search, fault revocation, and audit."""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import tempfile
from pathlib import Path
from typing import Any

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.apron_index_ledger.service import ApronIndexLedgerService
from cold_bay_index.cargo_bay_stream.service import CargoBayStreamService
from cold_bay_index.chiller_fault_revoke.contracts import ChillerTelemetryReading
from cold_bay_index.chiller_fault_revoke.service import ChillerFaultRevokeService
from cold_bay_index.cold_slot_searcher.contracts import SlotQuerySpec
from cold_bay_index.cold_slot_searcher.service import ColdSlotSearcherService
from cold_bay_index.core.epoch_db import ApronFault, ApronPolicy, EpochDatabase, load_apron_policy
from cold_bay_index.ghost_bay_sweeper.service import GhostBaySweeperService
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService

BASELINE_BAY_EVENTS: tuple[dict[str, Any], ...] = (
    {
        "seq_no": 1,
        "bay_id": "PEK-C01",
        "corridor": "PEK-FRA",
        "thermal_zone": "CHILLED_2_8C",
        "op_kind": "BAY_OPEN",
        "measured_temp_c": 4.2,
        "capacity_kg": 4200.0,
        "valid_from": "2026-06-01T00:00:00Z",
        "valid_until": "2026-12-31T00:00:00Z",
        "capabilities": ["active_container", "pharma_gdp"],
    },
    {
        "seq_no": 2,
        "bay_id": "PEK-C02",
        "corridor": "PEK-FRA",
        "thermal_zone": "CHILLED_2_8C",
        "op_kind": "BAY_OPEN",
        "measured_temp_c": 5.8,
        "capacity_kg": 3600.0,
        "valid_from": "2026-06-01T00:00:00Z",
        "valid_until": "2026-12-31T00:00:00Z",
        "capabilities": ["active_container"],
    },
    {
        "seq_no": 3,
        "bay_id": "PVG-F09",
        "corridor": "PVG-LAX",
        "thermal_zone": "FROZEN_-18C",
        "op_kind": "BAY_OPEN",
        "measured_temp_c": -18.5,
        "capacity_kg": 5500.0,
        "valid_from": "2026-06-01T00:00:00Z",
        "valid_until": "2026-12-31T00:00:00Z",
        "capabilities": ["dry_ice_ok"],
    },
)


class ColdBayWorkbench:
    """Wired runtime orchestrating the seven cold_bay_index subpackages."""

    def __init__(self, db_file: str | Path, policy_file: str | Path | None = None) -> None:
        self.policy: ApronPolicy = load_apron_policy(policy_file)
        self.db = EpochDatabase(db_file)
        self.stream = CargoBayStreamService()
        self.seg_svc = ThermalInvertedSegService()
        self.ring = ApronEpochRingService(self.db, self.seg_svc, self.policy)
        self.searcher = ColdSlotSearcherService(self.db, self.ring, self.policy)
        self.revoker = ChillerFaultRevokeService(self.db, self.ring, self.seg_svc, self.policy)
        self.sweeper = GhostBaySweeperService(self.db, self.ring, self.revoker)
        self.ledger = ApronIndexLedgerService(self.db, self.ring, self.searcher, self.sweeper)

    def ensure_baseline_epoch(self) -> int:
        """Seed and publish initial baseline epoch if the ring has no PUBLISHED head."""
        try:
            head = self.ring.get_head()
            return head.head_epoch.epoch_id
        except ApronFault:
            return self.ingest_and_publish(
                raw_events=BASELINE_BAY_EVENTS,
                active_from="2026-06-01T00:00:00Z",
                active_to="2026-12-31T00:00:00Z",
            )["published_epoch"]["epoch_id"]

    def ingest_and_publish(
        self,
        raw_events: tuple[dict[str, Any], ...] | list[dict[str, Any]],
        active_from: str,
        active_to: str,
    ) -> dict[str, Any]:
        """Normalize bay events, build corridor segments, stage, and CAS-publish epoch."""
        batch = self.stream.ingest_batch(raw_events)
        next_id = self._next_id()
        segs, docs, tombs = self.seg_svc.compile_segments(next_id, batch.accepted)
        staged = self.ring.stage_epoch(
            active_from=active_from,
            active_to=active_to,
            segments=segs,
            documents=list(docs.values()),
            tombstones=tombs,
            epoch_id=next_id,
        )
        published = self.ring.publish_epoch(staged.epoch_id, staged.lock_version)
        audit, rec = self.ledger.verify_and_record("EPOCH_PUBLISH", as_of_utc=active_from)
        return {
            "stream_batch": batch.to_dict(),
            "published_epoch": published.to_dict(),
            "invariant_audit": audit.to_dict(),
            "ledger_record": rec.to_dict(),
        }

    def _next_id(self) -> int:
        row = self.db.query_one_tuple("SELECT COALESCE(MAX(epoch_id), 0) FROM epoch_ring")
        return (int(row[0]) if row else 0) + 1


def execute_demo_flow(wb: ColdBayWorkbench) -> dict[str, Any]:
    """Run incremental publish, search caching, chiller fault revocation, and zero-ghost audit."""
    wb.ensure_baseline_epoch()
    query = SlotQuerySpec(
        query_id="q-pek-fra-demo",
        corridor="PEK-FRA",
        thermal_zone="CHILLED_2_8C",
        target_temp_c=4.0,
        min_capacity_kg=2000.0,
        probe_utc="2026-07-15T10:00:00Z",
    )
    before_search = wb.searcher.search(query)
    readings = (
        ChillerTelemetryReading("CHILLER-A1", "PEK-C01", "CHILLED_2_8C", 11.4, "OK", "2026-07-15T10:05:00Z"),
        ChillerTelemetryReading("CHILLER-A1", "PEK-C01", "CHILLED_2_8C", 12.1, "ALM-TEMP-HIGH", "2026-07-15T10:10:00Z"),
    )
    vouchers = wb.revoker.evaluate_and_revoke(readings)
    after_search = wb.searcher.search(query)
    audit, _ = wb.ledger.verify_and_record("POST_REVOKE_AUDIT", as_of_utc="2026-07-15T10:15:00Z")
    return {
        "scenario": "demo",
        "search_before_fault": before_search.to_dict(),
        "revocation_vouchers": [v.to_dict() for v in vouchers],
        "search_after_fault": after_search.to_dict(),
        "invariant_audit": audit.to_dict(),
    }


def execute_degraded_flow(wb: ColdBayWorkbench) -> dict[str, Any]:
    """Exercise dirty stream rows, stale CAS epoch lock, and empty-hit IR evaluation."""
    wb.ensure_baseline_epoch()
    dirty_batch = wb.stream.ingest_batch(
        [
            {
                "seq_no": 99,
                "bay_id": "BAD-BAY-NEG",
                "corridor": "PEK-FRA",
                "thermal_zone": "CHILLED_2_8C",
                "capacity_kg": -50.0,
                "valid_from": "2026-07-01T00:00:00Z",
                "valid_until": "2026-07-02T00:00:00Z",
            },
            {
                "seq_no": 100,
                "bay_id": "BAD-BAY-WIN",
                "corridor": "PEK-FRA",
                "thermal_zone": "CHILLED_2_8C",
                "capacity_kg": 1000.0,
                "valid_from": "2026-07-05T00:00:00Z",
                "valid_until": "2026-07-05T00:00:00Z",
            },
        ]
    )
    stale_lock: dict[str, Any] = {}
    staged_deg = wb.ring.stage_epoch(
        active_from="2027-01-01T00:00:00Z",
        active_to="2027-02-01T00:00:00Z",
        segments={},
        epoch_id=wb._next_id(),
    )
    try:
        wb.ring.publish_epoch(staged_deg.epoch_id, expected_lock_version=999)
    except ApronFault as exc:
        stale_lock = {"reason_code": exc.reason_code, "detail": exc.detail}

    empty_search = wb.searcher.search(
        SlotQuerySpec(
            query_id="q-empty-corridor",
            corridor="CAN-AMS",
            thermal_zone="PHARMA_15_25C",
            target_temp_c=20.0,
            min_capacity_kg=500.0,
            probe_utc="2026-07-15T10:00:00Z",
        )
    )
    empty_metrics = wb.searcher.evaluate_hits("q-empty-corridor", [], ["CAN-P01"])
    return {
        "scenario": "degraded",
        "quarantined_events": dirty_batch.to_dict()["quarantined"],
        "stale_epoch_lock": stale_lock,
        "empty_search_status": empty_search.status_code,
        "empty_ir_metrics": empty_metrics.to_dict(),
    }


def execute_substitute_flow(wb: ColdBayWorkbench) -> dict[str, Any]:
    """Demo urgent-order substitution: strict reject, opt-in substitute, and rule-update recalc."""
    wb.ensure_baseline_epoch()
    # Publish a second epoch containing cross-zone near-temperature bays in PEK-FRA.
    cross_zone_events = [
        {
            "seq_no": 20,
            "bay_id": "PEK-F11",
            "corridor": "PEK-FRA",
            "thermal_zone": "FROZEN_-18C",
            "op_kind": "BAY_OPEN",
            "measured_temp_c": 2.4,
            "capacity_kg": 4800.0,
            "valid_from": "2026-06-01T00:00:00Z",
            "valid_until": "2026-12-31T00:00:00Z",
            "capabilities": ["active_container", "pharma_gdp"],
        },
        {
            "seq_no": 21,
            "bay_id": "PEK-P12",
            "corridor": "PEK-FRA",
            "thermal_zone": "PHARMA_15_25C",
            "op_kind": "BAY_OPEN",
            "measured_temp_c": 5.9,
            "capacity_kg": 4600.0,
            "valid_from": "2026-06-01T00:00:00Z",
            "valid_until": "2026-12-31T00:00:00Z",
            "capabilities": ["active_container", "pharma_gdp"],
        },
        {
            "seq_no": 22,
            "bay_id": "PEK-P13",
            "corridor": "PEK-FRA",
            "thermal_zone": "PHARMA_15_25C",
            "op_kind": "BAY_OPEN",
            "measured_temp_c": 9.4,
            "capacity_kg": 4550.0,
            "valid_from": "2026-06-01T00:00:00Z",
            "valid_until": "2026-12-31T00:00:00Z",
            "capabilities": ["active_container", "pharma_gdp"],
        },
    ]
    wb.ingest_and_publish(
        cross_zone_events,
        active_from="2026-06-01T00:00:00Z",
        active_to="2026-12-31T00:00:00Z",
    )

    urgent_query = SlotQuerySpec(
        query_id="q-urgent-sub",
        corridor="PEK-FRA",
        thermal_zone="CHILLED_2_8C",
        target_temp_c=4.0,
        min_capacity_kg=4300.0,  # excludes every exact-zone baseline bay, cross-zone bays still qualify
        probe_utc="2026-07-15T10:00:00Z",
        required_capabilities=("pharma_gdp",),
        urgent=True,
        allow_substitution=False,
    )
    rejected = wb.searcher.search(urgent_query)

    opted_in = dataclasses.replace(urgent_query, allow_substitution=True)
    substituted = wb.searcher.search(opted_in)
    first_digest = substituted.cache_digest

    # Widen the temperature tolerance: the same query must be recalculated under the new
    # policy, producing a different cache digest with no stale-cache hit. The epoch ring
    # owns the combined digest (it folds in policy_digest), so rebuild it over the same DB.
    widened_policy = dataclasses.replace(wb.policy, substitute_temp_tolerance_c=6.0)
    widened_ring = ApronEpochRingService(wb.db, wb.seg_svc, widened_policy)
    recalc_searcher = ColdSlotSearcherService(wb.db, widened_ring, widened_policy)
    recalculated = recalc_searcher.search(opted_in, use_cache=True)

    stale_rows = wb.db.query_one_tuple(
        "SELECT COUNT(*) FROM search_cache WHERE cache_digest != ?",
        (recalculated.cache_digest,),
    )
    return {
        "scenario": "substitute",
        "strict_reject": rejected.to_dict(),
        "opt_in_substitute": substituted.to_dict(),
        "recalculated_after_rule_update": recalculated.to_dict(),
        "digest_changed_on_rule_update": first_digest != recalculated.cache_digest,
        "stale_cache_rows_after_recalc": int(stale_rows[0]) if stale_rows else 0,
    }


def make_cli_parser() -> argparse.ArgumentParser:
    """Create CLI argument parser for cold_bay_index."""
    parser = argparse.ArgumentParser(prog="cold-bay-index", description="Airport cold bay index CLI")
    parser.add_argument("--db", default=os.environ.get("APRON_EPOCH_DB", ""), help="SQLite WAL path")
    parser.add_argument("--policy", default=os.environ.get("APRON_POLICY_FILE", ""), help="Policy JSON path")
    sub = parser.add_subparsers(dest="subcmd", required=True)

    sub.add_parser("demo", help="Run cold bay publish and fault revocation demo")
    sub.add_parser("degraded", help="Run degraded stream, lock conflict, and empty hit demo")

    sr = sub.add_parser("search", help="Search live cold bays by corridor and temperature")
    sr.add_argument("--corridor", default="PEK-FRA")
    sr.add_argument("--zone", default="CHILLED_2_8C")
    sr.add_argument("--temp-c", type=float, default=4.0)
    sr.add_argument("--min-kg", type=float, default=1000.0)
    sr.add_argument("--probe-utc", default="2026-07-15T10:00:00Z")
    sr.add_argument("--caps", nargs="*", default=(), help="Required capability terms")
    sr.add_argument("--urgent", action="store_true", help="Mark the order urgent")
    sr.add_argument(
        "--allow-substitution",
        action="store_true",
        help="Permit compatible near-temperature substitute zones for an urgent order",
    )

    sub.add_parser("substitute", help="Demo urgent-order substitute slot ranking and cache recalculation")

    rv = sub.add_parser("revoke", help="Revoke one or more cold bays due to chiller fault")
    rv.add_argument("--chiller", default="CHILLER-A1")
    rv.add_argument("--fault-code", default="ALM-COMP-TRIP")
    rv.add_argument("--bays", nargs="+", required=True)

    return parser


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint writing structured JSON to stdout."""
    parser = make_cli_parser()
    args = parser.parse_args(argv)
    policy_file = args.policy or None
    if args.db:
        wb = ColdBayWorkbench(args.db, policy_file=policy_file)
        return _run_subcmd(args, wb)
    with tempfile.TemporaryDirectory() as tmpdir:
        wb = ColdBayWorkbench(Path(tmpdir) / "apron_cli.sqlite3", policy_file=policy_file)
        return _run_subcmd(args, wb)


def _run_subcmd(args: argparse.Namespace, wb: ColdBayWorkbench) -> int:
    if args.subcmd == "demo":
        payload = execute_demo_flow(wb)
    elif args.subcmd == "degraded":
        payload = execute_degraded_flow(wb)
    elif args.subcmd == "search":
        wb.ensure_baseline_epoch()
        res = wb.searcher.search(
            SlotQuerySpec(
                query_id="cli-search",
                corridor=args.corridor,
                thermal_zone=args.zone,
                target_temp_c=args.temp_c,
                min_capacity_kg=args.min_kg,
                probe_utc=args.probe_utc,
                required_capabilities=tuple(args.caps),
                urgent=bool(args.urgent),
                allow_substitution=bool(args.allow_substitution),
            )
        )
        payload = res.to_dict()
    elif args.subcmd == "substitute":
        payload = execute_substitute_flow(wb)
    elif args.subcmd == "revoke":
        wb.ensure_baseline_epoch()
        voucher = wb.revoker.revoke_bays(args.chiller, args.fault_code, args.bays)
        audit, _ = wb.ledger.verify_and_record("CLI_REVOKE", as_of_utc="2026-07-15T10:00:00Z")
        payload = {"voucher": voucher.to_dict(), "invariant_audit": audit.to_dict()}
    else:
        raise SystemExit(2)
    print(json.dumps(payload, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
