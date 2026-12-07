"""Contracts for airport cold-storage bay stream events and half-open intervals."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from enum import Enum
from typing import Any


class BayOpKind(str, Enum):
    """Supported cargo cold bay lifecycle event kinds."""

    BAY_OPEN = "BAY_OPEN"
    ULD_RESERVE = "ULD_RESERVE"
    TEMP_TELEMETRY = "TEMP_TELEMETRY"
    BAY_HOLD = "BAY_HOLD"
    BAY_REVOKE = "BAY_REVOKE"


@dataclass(frozen=True)
class BayChangeEvent:
    """Normalized cargo cold-storage bay event with half-open [valid_from, valid_until) UTC."""

    seq_no: int
    bay_id: str
    corridor: str
    thermal_zone: str
    op_kind: BayOpKind
    measured_temp_c: float
    capacity_kg: float
    valid_from: str
    valid_until: str
    capabilities: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize bay event into JSON-ready dict."""
        data = asdict(self)
        data["op_kind"] = self.op_kind.value
        data["capabilities"] = list(self.capabilities)
        return data


@dataclass(frozen=True)
class BayIntervalSplit:
    """Result of checking adjacent half-open UTC availability partitions."""

    bay_id: str
    intervals: tuple[tuple[str, str], ...]
    is_contiguous_partition: bool
    double_counted_boundaries: int
    gap_seconds: float

    def to_dict(self) -> dict[str, Any]:
        """Serialize interval split audit."""
        return {
            "bay_id": self.bay_id,
            "intervals": [list(pair) for pair in self.intervals],
            "is_contiguous_partition": self.is_contiguous_partition,
            "double_counted_boundaries": self.double_counted_boundaries,
            "gap_seconds": self.gap_seconds,
        }


@dataclass(frozen=True)
class StreamBatchReport:
    """Normalized stream batch separating valid ordered events from quarantined anomalies."""

    accepted: tuple[BayChangeEvent, ...]
    quarantined: tuple[tuple[int, str, str], ...]
    high_watermark_seq: int
    late_events_count: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize stream batch report."""
        return {
            "accepted": [ev.to_dict() for ev in self.accepted],
            "quarantined": [
                {"seq_no": s, "bay_id": b, "reason_code": r} for s, b, r in self.quarantined
            ],
            "high_watermark_seq": self.high_watermark_seq,
            "late_events_count": self.late_events_count,
        }
