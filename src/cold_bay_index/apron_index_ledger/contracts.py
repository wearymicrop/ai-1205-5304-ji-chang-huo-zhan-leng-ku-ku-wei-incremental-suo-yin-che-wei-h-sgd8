"""Contracts for apron publish ledger records and batch/ghost invariant audits."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class LedgerRecord:
    """Persisted ledger row recording an epoch publish, rollback, or sweep verification."""

    ledger_id: str
    event_kind: str
    epoch_id: int
    ghost_count: int
    parity_max_diff: float
    summary: dict[str, Any]
    recorded_at: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize ledger record to JSON dict."""
        return asdict(self)


@dataclass(frozen=True)
class InvariantAuditReport:
    """Comprehensive verification across ghost count, batch parity, and cache digests."""

    epoch_id: int
    ghost_count: int
    zero_ghosts_ok: bool
    batch_parity_max_diff: float
    batch_invariance_ok: bool
    stale_cache_rows: int
    cache_invalidation_ok: bool
    overall_passed: bool

    def to_dict(self) -> dict[str, Any]:
        """Serialize invariant audit report."""
        return asdict(self)
