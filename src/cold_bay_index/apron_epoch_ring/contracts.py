"""Contracts for apron index epoch ring slots, snapshots, and window conflicts."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class EpochRingSlot:
    """Single generation descriptor in the circular apron index epoch ring."""

    epoch_id: int
    parent_epoch_id: int | None
    ring_slot: int
    state: str
    lock_version: int
    active_from: str
    active_to: str
    segment_digest: str
    tombstone_digest: str
    created_at: str
    updated_at: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize epoch ring slot to JSON-ready dict."""
        return asdict(self)


@dataclass(frozen=True)
class ScheduleWindowConflict:
    """Overlap conflict between two epoch flight-schedule effective windows."""

    epoch_a: int
    epoch_b: int
    overlap_from: str
    overlap_to: str
    reason_code: str = "EPOCH_WINDOW_OVERLAP"

    def to_dict(self) -> dict[str, Any]:
        """Serialize overlap conflict."""
        return asdict(self)


@dataclass(frozen=True)
class EpochHeadSnapshot:
    """Consistent snapshot of the currently published epoch and its corridor digests."""

    head_epoch: EpochRingSlot
    corridor_hashes: tuple[tuple[str, str], ...]
    combined_digest: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize head snapshot."""
        return {
            "head_epoch": self.head_epoch.to_dict(),
            "corridor_hashes": {k: v for k, v in self.corridor_hashes},
            "combined_digest": self.combined_digest,
        }
