"""End-to-end integration tests for cold_bay_index WAL propagation, CLI, and HTTP server."""

from __future__ import annotations

import io
import json
import tempfile
import threading
import unittest
import urllib.request
from contextlib import redirect_stdout
from pathlib import Path

from cold_bay_index.cli import ColdBayWorkbench, main as cli_main
from cold_bay_index.server import build_http_server, create_app


class TestColdBayEndToEnd(unittest.TestCase):
    """Verify cross-module WAL epoch propagation, CLI commands, and ThreadingHTTPServer."""

    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self.tmp.name) / "apron_e2e.sqlite3"
        self.policy_path = Path(__file__).resolve().parents[1] / "configs" / "apron_policy.json"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_incremental_publish_and_chiller_revocation_end_to_end(self) -> None:
        """Verify stream -> segment -> epoch publish -> chiller revoke -> zero-ghost ledger flow."""
        wb = ColdBayWorkbench(self.db_path, self.policy_path)
        sample_events = json.loads(
            (Path(__file__).resolve().parents[1] / "sample_data" / "apron_bay_events.json").read_text(encoding="utf-8")
        )["events"]
        pub = wb.ingest_and_publish(sample_events, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z")
        self.assertTrue(pub["invariant_audit"]["overall_passed"])

        voucher = wb.revoker.revoke_bays("CHILLER-A1", "ALM-COMP-TRIP", ["PEK-C01"])
        self.assertEqual(voucher.revoked_bays, ("PEK-C01",))
        audit, _ = wb.ledger.verify_and_record("E2E_AFTER_REVOKE", as_of_utc="2026-07-15T00:00:00Z")
        self.assertTrue(audit.overall_passed)
        self.assertEqual(audit.ghost_count, 0)

    def test_cli_demo_and_degraded_subcommands(self) -> None:
        """Verify CLI demo and degraded emit valid JSON capturing revocation and lock checks."""
        buf_demo = io.StringIO()
        with redirect_stdout(buf_demo):
            rc1 = cli_main(["--db", str(self.db_path), "demo"])
        self.assertEqual(rc1, 0)
        demo_out = json.loads(buf_demo.getvalue())
        self.assertEqual(demo_out["scenario"], "demo")
        self.assertTrue(demo_out["invariant_audit"]["overall_passed"])
        self.assertNotIn(
            "PEK-C01",
            [h["bay_id"] for h in demo_out["search_after_fault"]["hits"]],
        )

        buf_deg = io.StringIO()
        with redirect_stdout(buf_deg):
            rc2 = cli_main(["--db", str(self.db_path), "degraded"])
        self.assertEqual(rc2, 0)
        deg_out = json.loads(buf_deg.getvalue())
        self.assertEqual(deg_out["stale_epoch_lock"]["reason_code"], "STALE_EPOCH_LOCK")
        self.assertEqual(deg_out["empty_search_status"], "EMPTY_HIT_SET")

    def test_cli_search_and_revoke_subcommands(self) -> None:
        """Verify CLI search and revoke commands persist across invocations on same WAL DB."""
        buf_s = io.StringIO()
        with redirect_stdout(buf_s):
            rc_s = cli_main(["--db", str(self.db_path), "search", "--corridor", "PEK-FRA", "--zone", "CHILLED_2_8C"])
        self.assertEqual(rc_s, 0)
        s_data = json.loads(buf_s.getvalue())
        self.assertEqual(len(s_data["hits"]), 2)

        buf_r = io.StringIO()
        with redirect_stdout(buf_r):
            rc_r = cli_main(["--db", str(self.db_path), "revoke", "--bays", "PEK-C02"])
        self.assertEqual(rc_r, 0)
        r_data = json.loads(buf_r.getvalue())
        self.assertTrue(r_data["invariant_audit"]["overall_passed"])

    def test_http_server_healthz_routes_and_search_revoke(self) -> None:
        """Verify ThreadingHTTPServer bound to 127.0.0.1:0 serves /healthz, /routes, and API."""
        router = create_app(self.db_path, self.policy_path)
        srv = build_http_server("127.0.0.1", 0, router)
        port = srv.server_address[1]
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port}/healthz", timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                health = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(health["status"], "ok")

            with urllib.request.urlopen(f"http://127.0.0.1:{port}/routes", timeout=3) as resp:
                routes = json.loads(resp.read().decode("utf-8"))
                self.assertGreaterEqual(len(routes["routes"]), 10)

            req = urllib.request.Request(
                f"http://127.0.0.1:{port}/api/search",
                data=json.dumps(
                    {
                        "corridor": "PEK-FRA",
                        "thermal_zone": "CHILLED_2_8C",
                        "target_temp_c": 4.2,
                        "probe_utc": "2026-07-15T10:00:00Z",
                    }
                ).encode("utf-8"),
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=3) as resp:
                self.assertEqual(resp.status, 200)
                sr = json.loads(resp.read().decode("utf-8"))
                self.assertEqual(sr["status_code"], "OK")
        finally:
            srv.shutdown()
            srv.server_close()
            thread.join(timeout=2)

    def test_router_getattr_handles_404_and_bad_payload(self) -> None:
        """Verify ColdBayRouter.dispatch returns 404 on unknown routes and 400 on missing fields."""
        router = create_app(self.db_path, self.policy_path)
        st_404, b_404 = router.dispatch("GET", "/api/unknown", {})
        self.assertEqual(st_404, 404)
        self.assertEqual(b_404["error"], "ROUTE_NOT_FOUND")

        st_400, b_400 = router.dispatch("POST", "/api/search", {})
        self.assertEqual(st_400, 400)
        self.assertEqual(b_400["error"], "BAD_PAYLOAD")

    def test_http_server_urgent_substitute_search_partitions_hits(self) -> None:
        """Verify urgent opt-in search returns strict primary hits plus separate substitute hits."""
        router = create_app(self.db_path, self.policy_path)
        cross_zone_events = [
            {
                "seq_no": 30,
                "bay_id": "PEK-F11",
                "corridor": "PEK-FRA",
                "thermal_zone": "FROZEN_-18C",
                "op_kind": "BAY_OPEN",
                "measured_temp_c": 2.6,
                "capacity_kg": 4800.0,
                "valid_from": "2026-06-01T00:00:00Z",
                "valid_until": "2026-12-31T00:00:00Z",
                "capabilities": ["active_container", "pharma_gdp"],
            },
            {
                "seq_no": 31,
                "bay_id": "PEK-P12",
                "corridor": "PEK-FRA",
                "thermal_zone": "PHARMA_15_25C",
                "op_kind": "BAY_OPEN",
                "measured_temp_c": 6.0,
                "capacity_kg": 4600.0,
                "valid_from": "2026-06-01T00:00:00Z",
                "valid_until": "2026-12-31T00:00:00Z",
                "capabilities": ["active_container", "pharma_gdp"],
            },
        ]
        router.wb.ingest_and_publish(
            cross_zone_events, "2026-06-01T00:00:00Z", "2026-12-31T00:00:00Z"
        )
        # Strict query (no substitution flags) at a capacity only cross-zone bays satisfy.
        st_strict, strict = router.dispatch(
            "POST",
            "/api/search",
            {
                "corridor": "PEK-FRA",
                "thermal_zone": "CHILLED_2_8C",
                "target_temp_c": 4.0,
                "min_capacity_kg": 4500.0,
                "probe_utc": "2026-07-15T10:00:00Z",
                "required_capabilities": ["pharma_gdp"],
            },
        )
        self.assertEqual(st_strict, 200)
        self.assertEqual(strict["status_code"], "EMPTY_HIT_SET")
        self.assertEqual(strict["hits"], [])

        st_sub, sub = router.dispatch(
            "POST",
            "/api/search",
            {
                "corridor": "PEK-FRA",
                "thermal_zone": "CHILLED_2_8C",
                "target_temp_c": 4.0,
                "min_capacity_kg": 4500.0,
                "probe_utc": "2026-07-15T10:00:00Z",
                "required_capabilities": ["pharma_gdp"],
                "urgent": True,
                "allow_substitution": True,
            },
        )
        self.assertEqual(st_sub, 200)
        self.assertEqual(sub["status_code"], "SUBSTITUTE_ONLY")
        self.assertEqual({h["bay_id"] for h in sub["substitute_hits"]}, {"PEK-F11", "PEK-P12"})
        self.assertTrue(all(h["downweight_reason"] for h in sub["substitute_hits"]))
        self.assertTrue(all(h["target_zone"] == "CHILLED_2_8C" for h in sub["substitute_hits"]))

    def test_sample_faults_and_degraded_data_execute_cleanly(self) -> None:
        """Verify sample_data chiller_faults.json and degraded_stream.json execute cleanly."""
        base = Path(__file__).resolve().parents[1] / "sample_data"
        faults = json.loads((base / "chiller_faults.json").read_text(encoding="utf-8"))["telemetry"]
        degraded = json.loads((base / "degraded_stream.json").read_text(encoding="utf-8"))["degraded_events"]

        router = create_app(self.db_path, self.policy_path)
        st_deg, body_deg = router.dispatch("POST", "/api/stream/ingest", {"events": degraded})
        self.assertEqual(st_deg, 200)
        self.assertEqual(len(body_deg["quarantined"]), 2)

        st_rev, body_rev = router.dispatch("POST", "/api/chiller/revoke", {"readings": faults})
        self.assertEqual(st_rev, 200)
        self.assertEqual(body_rev["vouchers"][0]["fault_code"], "ALM-COMP-TRIP")


if __name__ == "__main__":
    unittest.main()
