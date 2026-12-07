"""Standard library ThreadingHTTPServer using method-lookup getattr handler routing."""

from __future__ import annotations

import argparse
import json
import os
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from cold_bay_index.chiller_fault_revoke.contracts import ChillerTelemetryReading
from cold_bay_index.cli import ColdBayWorkbench, execute_degraded_flow, execute_demo_flow
from cold_bay_index.cold_slot_searcher.contracts import SlotQuerySpec
from cold_bay_index.core.epoch_db import ApronFault


class ColdBayRouter:
    """Method-lookup getattr router exposing cold_bay_index module operations."""

    ROUTE_ACTIONS: dict[tuple[str, str], str] = {
        ("GET", "/healthz"): "healthz",
        ("GET", "/routes"): "routes",
        ("GET", "/api/epoch/head"): "epoch_head",
        ("GET", "/api/ledger"): "ledger_list",
        ("POST", "/api/stream/ingest"): "stream_ingest",
        ("POST", "/api/epoch/publish"): "epoch_publish",
        ("POST", "/api/search"): "slot_search",
        ("POST", "/api/chiller/revoke"): "chiller_revoke",
        ("POST", "/api/sweeper/run"): "sweeper_run",
        ("POST", "/api/demo"): "demo",
        ("POST", "/api/degraded"): "degraded",
    }

    def __init__(self, db_file: str | Path, policy_file: str | Path | None = None) -> None:
        self.wb = ColdBayWorkbench(db_file=db_file, policy_file=policy_file)
        self.wb.ensure_baseline_epoch()

    def dispatch(self, method: str, path: str, body: dict[str, Any] | None = None) -> tuple[int, dict[str, Any]]:
        """Resolve (method, path) via ROUTE_ACTIONS and invoke handle_<action> with getattr."""
        clean_path = path.split("?", 1)[0]
        action = self.ROUTE_ACTIONS.get((method.upper(), clean_path))
        if action is None:
            return int(HTTPStatus.NOT_FOUND), {"error": "ROUTE_NOT_FOUND", "path": clean_path}
        handler = getattr(self, f"handle_{action}", None)
        if handler is None:
            return int(HTTPStatus.NOT_IMPLEMENTED), {"error": "HANDLER_MISSING", "action": action}
        try:
            return handler(body or {})
        except ApronFault as exc:
            code = int(HTTPStatus.CONFLICT) if "LOCK" in exc.reason_code or "OVERLAP" in exc.reason_code else int(HTTPStatus.BAD_REQUEST)
            return code, {"error": exc.reason_code, "message": exc.detail, "metadata": exc.metadata}
        except (KeyError, TypeError, ValueError) as exc:
            return int(HTTPStatus.BAD_REQUEST), {"error": "BAD_PAYLOAD", "message": str(exc)}

    def handle_healthz(self, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        head = self.wb.ring.get_head()
        return int(HTTPStatus.OK), {
            "status": "ok",
            "service": "cold_bay_index",
            "head_epoch_id": head.head_epoch.epoch_id,
            "combined_digest": head.combined_digest,
        }

    def handle_routes(self, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return int(HTTPStatus.OK), {
            "routes": [
                {"method": m, "path": p, "action": act}
                for (m, p), act in sorted(self.ROUTE_ACTIONS.items())
            ]
        }

    def handle_epoch_head(self, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return int(HTTPStatus.OK), self.wb.ring.get_head().to_dict()

    def handle_ledger_list(self, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return int(HTTPStatus.OK), {
            "ledger": [rec.to_dict() for rec in self.wb.ledger.recent_records(limit=25)],
            "vouchers": self.wb.revoker.list_vouchers(),
        }

    def handle_stream_ingest(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        events = body.get("events", [])
        watermark = int(body.get("watermark", 0))
        return int(HTTPStatus.OK), self.wb.stream.ingest_batch(events, current_watermark=watermark).to_dict()

    def handle_epoch_publish(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        res = self.wb.ingest_and_publish(
            raw_events=body["events"],
            active_from=str(body["active_from"]),
            active_to=str(body["active_to"]),
        )
        return int(HTTPStatus.CREATED), res

    def handle_slot_search(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        spec = SlotQuerySpec(
            query_id=str(body.get("query_id", "api-q")),
            corridor=str(body["corridor"]),
            thermal_zone=str(body["thermal_zone"]),
            target_temp_c=float(body.get("target_temp_c", 4.0)),
            min_capacity_kg=float(body.get("min_capacity_kg", 0.0)),
            probe_utc=str(body.get("probe_utc", "2026-07-15T10:00:00Z")),
            required_capabilities=tuple(body.get("required_capabilities", [])),
            urgent=bool(body.get("urgent", False)),
            allow_substitution=bool(body.get("allow_substitution", False)),
        )
        return int(HTTPStatus.OK), self.wb.searcher.search(spec).to_dict()

    def handle_chiller_revoke(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        if "readings" in body:
            readings = [ChillerTelemetryReading(**r) for r in body["readings"]]
            vouchers = self.wb.revoker.evaluate_and_revoke(readings)
            return int(HTTPStatus.OK), {"vouchers": [v.to_dict() for v in vouchers]}
        voucher = self.wb.revoker.revoke_bays(
            chiller_unit=str(body["chiller_unit"]),
            fault_code=str(body["fault_code"]),
            revoked_bays=[str(b) for b in body["revoked_bays"]],
        )
        return int(HTTPStatus.OK), {"vouchers": [voucher.to_dict()]}

    def handle_sweeper_run(self, body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        as_of = body.get("as_of_utc")
        report = self.wb.sweeper.sweep_ghosts(as_of_utc=as_of)
        return int(HTTPStatus.OK), report.to_dict()

    def handle_demo(self, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return int(HTTPStatus.OK), execute_demo_flow(self.wb)

    def handle_degraded(self, _body: dict[str, Any]) -> tuple[int, dict[str, Any]]:
        return int(HTTPStatus.OK), execute_degraded_flow(self.wb)


def create_app(db_path: str | Path, policy_path: str | Path | None = None) -> ColdBayRouter:
    """Instantiate a ColdBayRouter application."""
    return ColdBayRouter(db_file=db_path, policy_file=policy_path)


def build_http_server(host: str, port: int, router: ColdBayRouter) -> ThreadingHTTPServer:
    """Create a ThreadingHTTPServer backed by ColdBayRouter."""

    class _ApronHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _write_json(self, status_code: int, payload: dict[str, Any]) -> None:
            encoded = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(encoded)))
            self.end_headers()
            self.wfile.write(encoded)

        def do_GET(self) -> None:
            code, payload = router.dispatch("GET", self.path, {})
            self._write_json(code, payload)

        def do_POST(self) -> None:
            size = int(self.headers.get("Content-Length", "0") or "0")
            raw = self.rfile.read(size) if size > 0 else b"{}"
            try:
                body = json.loads(raw.decode("utf-8")) if raw.strip() else {}
            except json.JSONDecodeError as exc:
                self._write_json(int(HTTPStatus.BAD_REQUEST), {"error": "INVALID_JSON", "message": str(exc)})
                return
            code, payload = router.dispatch("POST", self.path, body)
            self._write_json(code, payload)

    return ThreadingHTTPServer((host, port), _ApronHandler)


def main(argv: list[str] | None = None) -> int:
    """Run the cold_bay_index HTTP server."""
    parser = argparse.ArgumentParser(description="cold_bay_index HTTP server")
    parser.add_argument("--host", default=os.environ.get("APRON_HTTP_HOST", "127.0.0.1"))
    parser.add_argument("--port", type=int, default=int(os.environ.get("APRON_HTTP_PORT", "18404")))
    parser.add_argument("--db", default=os.environ.get("APRON_EPOCH_DB", "/tmp/apron_index.sqlite3"))
    parser.add_argument("--policy", default=os.environ.get("APRON_POLICY_FILE", "configs/apron_policy.json"))
    args = parser.parse_args(argv)
    router = create_app(args.db, args.policy)
    srv = build_http_server(args.host, args.port, router)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        srv.shutdown()
        srv.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
