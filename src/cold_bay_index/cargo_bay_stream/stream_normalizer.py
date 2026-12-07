"""UTC half-open [start, end) interval partitioning and out-of-order stream normalization."""

from __future__ import annotations

from datetime import datetime
from typing import Any, Sequence

from cold_bay_index.core.epoch_db import ApronFault, normalize_utc_ts

from .contracts import BayChangeEvent, BayIntervalSplit, BayOpKind, StreamBatchReport


def half_open_contains(start_utc: str, end_utc: str, probe_utc: str) -> bool:
    """Return True iff probe_utc lies in half-open interval [start_utc, end_utc)."""
    s_dt = normalize_utc_ts(start_utc)
    e_dt = normalize_utc_ts(end_utc)
    p_dt = normalize_utc_ts(probe_utc)
    if s_dt >= e_dt:
        raise ApronFault("INVALID_HALF_OPEN_INTERVAL", f"Interval [{start_utc}, {end_utc}) is empty or inverted")
    return s_dt <= p_dt < e_dt


def audit_interval_partition(bay_id: str, raw_windows: Sequence[tuple[str, str]]) -> BayIntervalSplit:
    """Verify half-open [start, end) intervals cover a timeline with zero boundary overlap."""
    parsed: list[tuple[datetime, datetime, str, str]] = []
    for s_str, e_str in raw_windows:
        s_dt = normalize_utc_ts(s_str)
        e_dt = normalize_utc_ts(e_str)
        if s_dt >= e_dt:
            raise ApronFault("INVALID_HALF_OPEN_INTERVAL", f"Bay {bay_id} has inverted interval [{s_str}, {e_str})")
        parsed.append((s_dt, e_dt, s_dt.strftime("%Y-%m-%dT%H:%M:%SZ"), e_dt.strftime("%Y-%m-%dT%H:%M:%SZ")))

    parsed.sort(key=lambda item: (item[0], item[1]))
    double_counted = 0
    gap_secs = 0.0
    for left, right in zip(parsed, parsed[1:]):
        if left[1] > right[0]:
            # Overlap inside half-open intervals
            double_counted += 1
        elif left[1] < right[0]:
            gap_secs += (right[0] - left[1]).total_seconds()

    return BayIntervalSplit(
        bay_id=bay_id,
        intervals=tuple((item[2], item[3]) for item in parsed),
        is_contiguous_partition=(double_counted == 0 and gap_secs == 0.0 and len(parsed) > 0),
        double_counted_boundaries=double_counted,
        gap_seconds=round(gap_secs, 3),
    )


def sum_slot_hours_half_open(
    windows: Sequence[tuple[str, str, float]],
    query_start_utc: str,
    query_end_utc: str,
) -> float:
    """Compute capacity-hours across adjacent half-open [start, end) intervals without double counting."""
    q_start = normalize_utc_ts(query_start_utc)
    q_end = normalize_utc_ts(query_end_utc)
    if q_start >= q_end:
        return 0.0
    total_kg_hours = 0.0
    for s_str, e_str, cap_kg in windows:
        w_start = normalize_utc_ts(s_str)
        w_end = normalize_utc_ts(e_str)
        if w_start >= w_end or cap_kg <= 0.0:
            continue
        inter_start = max(q_start, w_start)
        inter_end = min(q_end, w_end)
        if inter_start < inter_end:
            hours = (inter_end - inter_start).total_seconds() / 3600.0
            total_kg_hours += hours * cap_kg
    return round(total_kg_hours, 4)


def normalize_stream_records(
    raw_records: Sequence[dict[str, Any]],
    current_watermark: int = 0,
) -> StreamBatchReport:
    """Parse raw cargo bay event dicts, normalize UTC timestamps, and quarantine malformed items."""
    accepted: list[BayChangeEvent] = []
    quarantined: list[tuple[int, str, str]] = []
    high_wm = current_watermark
    late_count = 0

    for item in raw_records:
        seq = int(item.get("seq_no", -1))
        bay_id = str(item.get("bay_id", "")).strip()
        corridor = str(item.get("corridor", "")).strip().upper()
        zone = str(item.get("thermal_zone", "")).strip().upper()
        cap_kg = float(item.get("capacity_kg", -1.0))
        temp_c = float(item.get("measured_temp_c", 0.0))
        v_from = str(item.get("valid_from", ""))
        v_until = str(item.get("valid_until", ""))

        if not bay_id or not corridor or not zone:
            quarantined.append((seq, bay_id or "UNKNOWN", "MISSING_BAY_METADATA"))
            continue
        if cap_kg < 0.0:
            quarantined.append((seq, bay_id, "NEGATIVE_CAPACITY"))
            continue
        try:
            op = BayOpKind(str(item.get("op_kind", "BAY_OPEN")))
        except ValueError:
            quarantined.append((seq, bay_id, "UNKNOWN_OP_KIND"))
            continue
        try:
            dt_from = normalize_utc_ts(v_from)
            dt_until = normalize_utc_ts(v_until)
        except Exception:
            quarantined.append((seq, bay_id, "INVALID_UTC_TIMESTAMP"))
            continue
        if dt_from >= dt_until:
            quarantined.append((seq, bay_id, "INVERTED_VALID_INTERVAL"))
            continue

        if seq <= current_watermark:
            late_count += 1
        high_wm = max(high_wm, seq)
        caps = tuple(sorted(str(c).strip().lower() for c in item.get("capabilities", []) if str(c).strip()))
        accepted.append(
            BayChangeEvent(
                seq_no=seq,
                bay_id=bay_id,
                corridor=corridor,
                thermal_zone=zone,
                op_kind=op,
                measured_temp_c=temp_c,
                capacity_kg=cap_kg,
                valid_from=dt_from.strftime("%Y-%m-%dT%H:%M:%SZ"),
                valid_until=dt_until.strftime("%Y-%m-%dT%H:%M:%SZ"),
                capabilities=caps,
            )
        )

    accepted.sort(key=lambda ev: (ev.seq_no, ev.bay_id))
    return StreamBatchReport(
        accepted=tuple(accepted),
        quarantined=tuple(quarantined),
        high_watermark_seq=high_wm,
        late_events_count=late_count,
    )
