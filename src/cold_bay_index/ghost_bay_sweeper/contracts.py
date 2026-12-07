"""Contracts for ghost-bay reconciliation, corridor diffs, and tombstoned segment audits."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class CorridorGhostBreakdown:
    """Per-corridor comparison between indexed postings and live bay registry."""

    corridor: str
    indexed_live_count: int
    registry_live_count: int
    revoked_ghosts: tuple[str, ...]
    expired_ghosts: tuple[str, ...]
    unindexed_live_bays: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize corridor breakdown into dictionary."""
        return {
            "corridor": self.corridor,
            "indexed_live_count": self.indexed_live_count,
            "registry_live_count": self.registry_live_count,
            "revoked_ghosts": list(self.revoked_ghosts),
            "expired_ghosts": list(self.expired_ghosts),
            "unindexed_live_bays": list(self.unindexed_live_bays),
        }


@dataclass(frozen=True)
class EpochDeltaDiff:
    """Dual-epoch set difference tracking added, dropped, and tombstoned bays."""

    base_epoch_id: int
    target_epoch_id: int
    added_bays: tuple[str, ...]
    removed_bays: tuple[str, ...]
    newly_tombstoned: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize dual-epoch delta diff."""
        return {
            "base_epoch_id": self.base_epoch_id,
            "target_epoch_id": self.target_epoch_id,
            "added_bays": list(self.added_bays),
            "removed_bays": list(self.removed_bays),
            "newly_tombstoned": list(self.newly_tombstoned),
        }


@dataclass(frozen=True)
class GhostSweepReport:
    """Audit report verifying live segment postings against bay_registry and tombstones."""

    epoch_id: int
    live_indexed_bays: tuple[str, ...]
    registry_live_bays: tuple[str, ...]
    revoked_ghost_bays: tuple[str, ...]
    expired_ghost_bays: tuple[str, ...]
    unindexed_live_bays: tuple[str, ...]
    corridor_breakdowns: tuple[CorridorGhostBreakdown, ...]
    ghost_count: int
    repaired_epoch_id: int | None
    status_code: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize sweep report into JSON dict."""
        data = asdict(self)
        data["live_indexed_bays"] = list(self.live_indexed_bays)
        data["registry_live_bays"] = list(self.registry_live_bays)
        data["revoked_ghost_bays"] = list(self.revoked_ghost_bays)
        data["expired_ghost_bays"] = list(self.expired_ghost_bays)
        data["unindexed_live_bays"] = list(self.unindexed_live_bays)
        data["corridor_breakdowns"] = [c.to_dict() for c in self.corridor_breakdowns]
        return data
