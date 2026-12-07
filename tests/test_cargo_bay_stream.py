"""Unit tests for cargo_bay_stream half-open intervals and stream normalization."""

from __future__ import annotations

import unittest

from cold_bay_index.cargo_bay_stream.contracts import BayOpKind
from cold_bay_index.cargo_bay_stream.service import CargoBayStreamService
from cold_bay_index.core.epoch_db import ApronFault


class TestCargoBayStream(unittest.TestCase):
    """Verify half-open [start, end) interval partitioning, UTC normalization, and quarantine."""

    def setUp(self) -> None:
        self.svc = CargoBayStreamService()

    def test_half_open_boundary_no_double_counting(self) -> None:
        """Adjacent [t0, t1) and [t1, t2) intervals do not double count boundary t1."""
        windows = (
            ("2026-07-01T00:00:00Z", "2026-07-01T06:00:00Z", 1000.0),
            ("2026-07-01T06:00:00Z", "2026-07-01T12:00:00Z", 1000.0),
        )
        split = self.svc.verify_adjacent_partition(
            "PEK-C01",
            [("2026-07-01T00:00:00Z", "2026-07-01T06:00:00Z"), ("2026-07-01T06:00:00Z", "2026-07-01T12:00:00Z")],
        )
        self.assertTrue(split.is_contiguous_partition)
        self.assertEqual(split.double_counted_boundaries, 0)
        self.assertEqual(
            self.svc.compute_capacity_hours(windows, "2026-07-01T00:00:00Z", "2026-07-01T12:00:00Z"),
            12000.0,
        )
        self.assertTrue(self.svc.is_bay_active_at("2026-07-01T00:00:00Z", "2026-07-01T06:00:00Z", "2026-07-01T00:00:00Z"))
        self.assertFalse(self.svc.is_bay_active_at("2026-07-01T00:00:00Z", "2026-07-01T06:00:00Z", "2026-07-01T06:00:00Z"))

    def test_overlapping_intervals_detected_in_partition_audit(self) -> None:
        """Overlapping intervals increment double_counted_boundaries."""
        split = self.svc.verify_adjacent_partition(
            "PEK-C02",
            [("2026-07-01T00:00:00Z", "2026-07-01T07:00:00Z"), ("2026-07-01T06:00:00Z", "2026-07-01T12:00:00Z")],
        )
        self.assertFalse(split.is_contiguous_partition)
        self.assertEqual(split.double_counted_boundaries, 1)

    def test_timezone_offset_normalized_to_utc_on_ingest(self) -> None:
        """Verify +08:00 timestamps normalize to identical UTC Z instants."""
        report = self.svc.ingest_batch(
            [
                {
                    "seq_no": 5,
                    "bay_id": "PEK-C01",
                    "corridor": "pek-fra",
                    "thermal_zone": "chilled_2_8c",
                    "op_kind": "BAY_OPEN",
                    "measured_temp_c": 4.0,
                    "capacity_kg": 3000.0,
                    "valid_from": "2026-07-01T08:00:00+08:00",
                    "valid_until": "2026-07-01T20:00:00+08:00",
                }
            ]
        )
        self.assertEqual(len(report.accepted), 1)
        self.assertEqual(report.accepted[0].valid_from, "2026-07-01T00:00:00Z")
        self.assertEqual(report.accepted[0].valid_until, "2026-07-01T12:00:00Z")
        self.assertEqual(report.accepted[0].op_kind, BayOpKind.BAY_OPEN)

    def test_quarantines_negative_capacity_and_inverted_interval(self) -> None:
        """Verify malformed records are quarantined with explicit reason codes."""
        report = self.svc.ingest_batch(
            [
                {
                    "seq_no": 1,
                    "bay_id": "BAD-NEG",
                    "corridor": "PEK-FRA",
                    "thermal_zone": "CHILLED_2_8C",
                    "capacity_kg": -10.0,
                    "valid_from": "2026-07-01T00:00:00Z",
                    "valid_until": "2026-07-02T00:00:00Z",
                },
                {
                    "seq_no": 2,
                    "bay_id": "BAD-INV",
                    "corridor": "PEK-FRA",
                    "thermal_zone": "CHILLED_2_8C",
                    "capacity_kg": 500.0,
                    "valid_from": "2026-07-02T00:00:00Z",
                    "valid_until": "2026-07-02T00:00:00Z",
                },
            ]
        )
        self.assertEqual(len(report.accepted), 0)
        reasons = {r[1]: r[2] for r in report.quarantined}
        self.assertEqual(reasons["BAD-NEG"], "NEGATIVE_CAPACITY")
        self.assertEqual(reasons["BAD-INV"], "INVERTED_VALID_INTERVAL")

    def test_late_watermark_tracking_and_sequence_sorting(self) -> None:
        """Verify out-of-order events are sorted by seq_no and late events are counted."""
        report = self.svc.ingest_batch(
            [
                {
                    "seq_no": 12,
                    "bay_id": "B2",
                    "corridor": "PVG-LAX",
                    "thermal_zone": "FROZEN_-18C",
                    "capacity_kg": 2000.0,
                    "valid_from": "2026-07-01T00:00:00Z",
                    "valid_until": "2026-07-02T00:00:00Z",
                },
                {
                    "seq_no": 8,
                    "bay_id": "B1",
                    "corridor": "PVG-LAX",
                    "thermal_zone": "FROZEN_-18C",
                    "capacity_kg": 2000.0,
                    "valid_from": "2026-07-01T00:00:00Z",
                    "valid_until": "2026-07-02T00:00:00Z",
                },
            ],
            current_watermark=10,
        )
        self.assertEqual([e.bay_id for e in report.accepted], ["B1", "B2"])
        self.assertEqual(report.late_events_count, 1)
        self.assertEqual(report.high_watermark_seq, 12)

    def test_inverted_probe_interval_raises_apron_fault(self) -> None:
        """Verify inverted interval in is_bay_active_at raises INVALID_HALF_OPEN_INTERVAL."""
        with self.assertRaises(ApronFault) as ctx:
            self.svc.is_bay_active_at("2026-07-02T00:00:00Z", "2026-07-01T00:00:00Z", "2026-07-01T12:00:00Z")
        self.assertEqual(ctx.exception.reason_code, "INVALID_HALF_OPEN_INTERVAL")


if __name__ == "__main__":
    unittest.main()
