"""Explicit contextlib.closing SQLite WAL storage and policy helpers for cold_bay_index."""

from __future__ import annotations

import contextlib
import hashlib
import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator


class ApronFault(Exception):
    """Structured exception carrying an apron index reason code."""

    def __init__(self, reason_code: str, detail: str, metadata: dict[str, Any] | None = None) -> None:
        super().__init__(detail)
        self.reason_code = reason_code
        self.detail = detail
        self.metadata = metadata or {}


def hash_canonical_json(obj: Any) -> str:
    """Produce a deterministic SHA-256 hex digest over sorted canonical JSON."""
    serialized = json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(serialized.encode("utf-8")).hexdigest()


def utc_stamp_now() -> str:
    """Return current UTC timestamp formatted as ISO-8601 Z string."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def normalize_utc_ts(raw_ts: str) -> datetime:
    """Convert ISO-8601 timestamp with Z or offset into UTC-aware datetime."""
    text = raw_ts.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    parsed = datetime.fromisoformat(text)
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=timezone.utc)
    return parsed.astimezone(timezone.utc)


@dataclass(frozen=True)
class ApronPolicy:
    """Immutable configuration controlling RRF/IPS ranking, temperature bounds, and epoch ring."""

    engine_tag: str = "cold_bay_index-0.1.0"
    rrf_k: int = 60
    ips_power: float = 0.45
    softmax_temperature: float = 1.15
    bm25_k1: float = 1.4
    bm25_b: float = 0.72
    excursion_limit_consecutive: int = 2
    zone_bounds_c: tuple[tuple[str, float, float], ...] = (
        ("FROZEN_-18C", -25.0, -15.0),
        ("CHILLED_2_8C", 1.5, 8.5),
        ("PHARMA_15_25C", 14.0, 25.5),
    )
    # Maximum |measured_temp_c - target_temp_c| allowed for an urgent-order substitute bay.
    substitute_temp_tolerance_c: float = 3.0
    # Direction-aware thermal-zone substitution graph. A frozen shipment may only be moved
    # toward a colder zone; chilled/pharma cargo may move toward the warmer adjacent zone.
    zone_substitution_map: tuple[tuple[str, tuple[str, ...]], ...] = (
        ("FROZEN_-18C", ()),
        ("CHILLED_2_8C", ("FROZEN_-18C", "PHARMA_15_25C")),
        ("PHARMA_15_25C", ("CHILLED_2_8C",)),
    )
    # Down-weight applied to every substitute bay before temperature-deviation scaling.
    substitute_base_penalty: float = 0.4
    substitute_deviation_penalty_per_c: float = 0.12
    substitute_max_penalty: float = 0.85
    epoch_ring_capacity: int = 64

    def bounds_for_zone(self, thermal_zone: str) -> tuple[float, float] | None:
        """Look up (min_temp_c, max_temp_c) tuple for a thermal zone."""
        for zone_name, low_c, high_c in self.zone_bounds_c:
            if zone_name == thermal_zone:
                return (low_c, high_c)
        return None

    def allowed_substitute_zones(self, thermal_zone: str) -> tuple[str, ...]:
        """Look up the direction-aware compatible zones permitted to substitute a target zone."""
        for zone_name, targets in self.zone_substitution_map:
            if zone_name == thermal_zone:
                return tuple(targets)
        return ()

    def policy_digest(self) -> str:
        """Compute SHA-256 fingerprint of ranking, thermal, and substitution policy thresholds."""
        return hash_canonical_json(
            {
                "engine_tag": self.engine_tag,
                "rrf_k": self.rrf_k,
                "ips_power": self.ips_power,
                "softmax_temperature": self.softmax_temperature,
                "bm25_k1": self.bm25_k1,
                "bm25_b": self.bm25_b,
                "excursion_limit_consecutive": self.excursion_limit_consecutive,
                "zone_bounds_c": [list(item) for item in self.zone_bounds_c],
                "substitute_temp_tolerance_c": self.substitute_temp_tolerance_c,
                "zone_substitution_map": [
                    [zone, list(targets)] for zone, targets in self.zone_substitution_map
                ],
                "substitute_base_penalty": self.substitute_base_penalty,
                "substitute_deviation_penalty_per_c": self.substitute_deviation_penalty_per_c,
                "substitute_max_penalty": self.substitute_max_penalty,
                "epoch_ring_capacity": self.epoch_ring_capacity,
            }
        )


def load_apron_policy(config_path: str | Path | None = None) -> ApronPolicy:
    """Load ApronPolicy from JSON file or return built-in defaults."""
    if config_path is None:
        return ApronPolicy()
    path = Path(config_path)
    if not path.is_file():
        return ApronPolicy()
    raw = json.loads(path.read_text(encoding="utf-8"))
    raw_bounds = raw.get("zone_bounds_c", {})
    bounds_tuple = tuple(
        (str(k), float(v[0]), float(v[1]))
        for k, v in sorted(raw_bounds.items())
    ) if raw_bounds else ApronPolicy().zone_bounds_c
    defaults = ApronPolicy()
    raw_sub_map = raw.get("zone_substitution_map", {})
    if raw_sub_map:
        substitution_tuple = tuple(
            (str(zone), tuple(str(z) for z in targets))
            for zone, targets in sorted(raw_sub_map.items())
        )
    else:
        substitution_tuple = defaults.zone_substitution_map
    return ApronPolicy(
        engine_tag=str(raw.get("engine_tag", "cold_bay_index-0.1.0")),
        rrf_k=int(raw.get("rrf_k", 60)),
        ips_power=float(raw.get("ips_power", 0.45)),
        softmax_temperature=float(raw.get("softmax_temperature", 1.15)),
        bm25_k1=float(raw.get("bm25_k1", 1.4)),
        bm25_b=float(raw.get("bm25_b", 0.72)),
        excursion_limit_consecutive=int(raw.get("excursion_limit_consecutive", 2)),
        zone_bounds_c=bounds_tuple,
        substitute_temp_tolerance_c=float(
            raw.get("substitute_temp_tolerance_c", defaults.substitute_temp_tolerance_c)
        ),
        zone_substitution_map=substitution_tuple,
        substitute_base_penalty=float(
            raw.get("substitute_base_penalty", defaults.substitute_base_penalty)
        ),
        substitute_deviation_penalty_per_c=float(
            raw.get(
                "substitute_deviation_penalty_per_c",
                defaults.substitute_deviation_penalty_per_c,
            )
        ),
        substitute_max_penalty=float(
            raw.get("substitute_max_penalty", defaults.substitute_max_penalty)
        ),
        epoch_ring_capacity=int(raw.get("epoch_ring_capacity", 64)),
    )


APRON_SCHEMA_DDL = """
CREATE TABLE IF NOT EXISTS epoch_ring (
    epoch_id INTEGER PRIMARY KEY,
    parent_epoch_id INTEGER,
    ring_slot INTEGER NOT NULL,
    state TEXT NOT NULL,
    lock_version INTEGER NOT NULL DEFAULT 1,
    active_from TEXT NOT NULL,
    active_to TEXT NOT NULL,
    segment_digest TEXT NOT NULL,
    tombstone_digest TEXT NOT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS bay_registry (
    bay_id TEXT PRIMARY KEY,
    corridor TEXT NOT NULL,
    thermal_zone TEXT NOT NULL,
    target_temp_c REAL NOT NULL,
    capacity_kg REAL NOT NULL,
    valid_from TEXT NOT NULL,
    valid_until TEXT NOT NULL,
    bay_status TEXT NOT NULL,
    last_epoch_id INTEGER NOT NULL,
    capabilities_json TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS epoch_segments (
    epoch_id INTEGER NOT NULL,
    corridor TEXT NOT NULL,
    postings_json TEXT NOT NULL,
    tombstones_json TEXT NOT NULL,
    segment_hash TEXT NOT NULL,
    PRIMARY KEY (epoch_id, corridor)
);

CREATE TABLE IF NOT EXISTS search_cache (
    query_digest TEXT PRIMARY KEY,
    epoch_id INTEGER NOT NULL,
    cache_digest TEXT NOT NULL,
    response_json TEXT NOT NULL,
    stored_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS revocation_vouchers (
    voucher_id TEXT PRIMARY KEY,
    fault_code TEXT NOT NULL,
    chiller_unit TEXT NOT NULL,
    from_epoch_id INTEGER NOT NULL,
    target_epoch_id INTEGER NOT NULL,
    revoked_bays_json TEXT NOT NULL,
    tombstone_digest TEXT NOT NULL,
    issued_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS index_ledger (
    ledger_id TEXT PRIMARY KEY,
    event_kind TEXT NOT NULL,
    epoch_id INTEGER NOT NULL,
    ghost_count INTEGER NOT NULL,
    parity_max_diff REAL NOT NULL,
    summary_json TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);
"""


class EpochDatabase:
    """SQLite WAL database managed exclusively via explicit contextlib.closing helpers."""

    def __init__(self, db_file: str | Path) -> None:
        self.db_file = Path(db_file)
        self.db_file.parent.mkdir(parents=True, exist_ok=True)
        self._bootstrap_tables()

    @contextlib.contextmanager
    def open_closing(self) -> Iterator[sqlite3.Connection]:
        """Yield a WAL-configured SQLite connection guaranteed to close via contextlib.closing."""
        raw_conn = sqlite3.connect(str(self.db_file), timeout=10.0)
        with contextlib.closing(raw_conn) as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("PRAGMA synchronous=NORMAL")
            conn.execute("PRAGMA foreign_keys=ON")
            yield conn

    def _bootstrap_tables(self) -> None:
        with self.open_closing() as conn:
            conn.executescript(APRON_SCHEMA_DDL)
            conn.commit()

    def query_tuples(self, sql: str, args: tuple[Any, ...] = ()) -> list[tuple[Any, ...]]:
        """Run a SELECT query and return raw immutable row tuples."""
        with self.open_closing() as conn:
            with contextlib.closing(conn.execute(sql, args)) as cur:
                return [tuple(r) for r in cur.fetchall()]

    def query_one_tuple(self, sql: str, args: tuple[Any, ...] = ()) -> tuple[Any, ...] | None:
        """Run a SELECT query and return a single row tuple or None."""
        with self.open_closing() as conn:
            with contextlib.closing(conn.execute(sql, args)) as cur:
                row = cur.fetchone()
                return tuple(row) if row is not None else None

    def run_dml(self, sql: str, args: tuple[Any, ...] = ()) -> int:
        """Execute an INSERT/UPDATE/DELETE statement in a single transaction."""
        with self.open_closing() as conn:
            with contextlib.closing(conn.cursor()) as cur:
                cur.execute(sql, args)
                conn.commit()
                return cur.rowcount

    def cas_epoch_transition(
        self,
        epoch_id: int,
        expected_lock_version: int,
        next_state: str,
    ) -> tuple[int, str, int]:
        """Atomically transition an epoch row via optimistic CAS lock_version."""
        stamp = utc_stamp_now()
        with self.open_closing() as conn:
            conn.execute("BEGIN IMMEDIATE")
            row = conn.execute(
                "SELECT epoch_id, state, lock_version FROM epoch_ring WHERE epoch_id = ?",
                (epoch_id,),
            ).fetchone()
            if row is None:
                conn.rollback()
                raise ApronFault("EPOCH_NOT_FOUND", f"Epoch {epoch_id} does not exist")
            _, prev_state, curr_lock = int(row[0]), str(row[1]), int(row[2])
            if curr_lock != expected_lock_version:
                conn.rollback()
                raise ApronFault(
                    "STALE_EPOCH_LOCK",
                    f"Epoch {epoch_id} lock mismatch: expected {expected_lock_version}, actual {curr_lock}",
                    metadata={"epoch_id": epoch_id, "expected": expected_lock_version, "actual": curr_lock},
                )
            if next_state == "PUBLISHED":
                conn.execute(
                    "UPDATE epoch_ring SET state = 'SUPERSEDED', updated_at = ? "
                    "WHERE state = 'PUBLISHED' AND epoch_id != ?",
                    (stamp, epoch_id),
                )
            cur = conn.execute(
                "UPDATE epoch_ring SET state = ?, lock_version = lock_version + 1, updated_at = ? "
                "WHERE epoch_id = ? AND lock_version = ?",
                (next_state, stamp, epoch_id, expected_lock_version),
            )
            if cur.rowcount != 1:
                conn.rollback()
                raise ApronFault("STALE_EPOCH_LOCK", f"Concurrent epoch transition conflict on {epoch_id}")
            conn.commit()
            return epoch_id, prev_state, curr_lock + 1
