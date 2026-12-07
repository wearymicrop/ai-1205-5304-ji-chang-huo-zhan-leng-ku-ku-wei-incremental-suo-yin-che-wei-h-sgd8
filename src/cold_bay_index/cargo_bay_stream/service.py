"""Service facade for cargo bay stream ingestion and half-open interval checks."""

from __future__ import annotations

from typing import Any, Sequence

from .contracts import BayIntervalSplit, StreamBatchReport
from .stream_normalizer import (
    audit_interval_partition,
    half_open_contains,
    normalize_stream_records,
    sum_slot_hours_half_open,
)


class CargoBayStreamService:
    """Service validating half-open UTC bay intervals and normalizing event batches."""

    def ingest_batch(
        self,
        raw_records: Sequence[dict[str, Any]],
        current_watermark: int = 0,
    ) -> StreamBatchReport:
        """Normalize incoming bay stream records and quarantine malformed rows."""
        return normalize_stream_records(raw_records, current_watermark=current_watermark)

    def is_bay_active_at(self, valid_from: str, valid_until: str, probe_utc: str) -> bool:
        """Check whether probe_utc falls inside half-open [valid_from, valid_until)."""
        return half_open_contains(valid_from, valid_until, probe_utc)

    def verify_adjacent_partition(
        self,
        bay_id: str,
        windows: Sequence[tuple[str, str]],
    ) -> BayIntervalSplit:
        """Audit adjacent half-open intervals for exact boundary conservation."""
        return audit_interval_partition(bay_id, windows)

    def compute_capacity_hours(
        self,
        windows: Sequence[tuple[str, str, float]],
        query_start_utc: str,
        query_end_utc: str,
    ) -> float:
        """Sum available kg-hours over [query_start_utc, query_end_utc) without endpoint overlap."""
        return sum_slot_hours_half_open(windows, query_start_utc, query_end_utc)
