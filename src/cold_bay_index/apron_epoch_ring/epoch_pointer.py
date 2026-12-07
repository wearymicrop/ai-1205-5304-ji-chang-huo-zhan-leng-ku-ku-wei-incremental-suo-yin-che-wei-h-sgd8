"""Circular epoch pointer manager backed by contextlib.closing SQLite transactions."""

from __future__ import annotations

import json
from typing import Sequence

from cold_bay_index.core.epoch_db import (
    ApronFault,
    ApronPolicy,
    EpochDatabase,
    hash_canonical_json,
    normalize_utc_ts,
    utc_stamp_now,
)
from cold_bay_index.thermal_inverted_seg.contracts import BayDocument, CorridorSegment
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService

from .contracts import EpochHeadSnapshot, EpochRingSlot, ScheduleWindowConflict


class EpochRingManager:
    """Manages atomic epoch slots, segment persistence, and window overlap verification."""

    def __init__(
        self,
        db: EpochDatabase,
        seg_service: ThermalInvertedSegService,
        policy: ApronPolicy | None = None,
    ) -> None:
        self.db = db
        self.seg_service = seg_service
        self.policy = policy or ApronPolicy()

    def _row_to_slot(self, row: tuple[object, ...]) -> EpochRingSlot:
        return EpochRingSlot(
            epoch_id=int(row[0]),  # type: ignore[arg-type]
            parent_epoch_id=int(row[1]) if row[1] is not None else None,  # type: ignore[arg-type]
            ring_slot=int(row[2]),  # type: ignore[arg-type]
            state=str(row[3]),
            lock_version=int(row[4]),  # type: ignore[arg-type]
            active_from=str(row[5]),
            active_to=str(row[6]),
            segment_digest=str(row[7]),
            tombstone_digest=str(row[8]),
            created_at=str(row[9]),
            updated_at=str(row[10]),
        )

    def next_epoch_id(self) -> int:
        """Compute next monotonic epoch_id from epoch_ring."""
        row = self.db.query_one_tuple("SELECT COALESCE(MAX(epoch_id), 0) FROM epoch_ring")
        return (int(row[0]) if row else 0) + 1

    def check_window_overlaps(self, states: tuple[str, ...] = ("PUBLISHED", "STAGED")) -> list[ScheduleWindowConflict]:
        """Detect overlapping half-open [active_from, active_to) intervals across epochs."""
        placeholders = ",".join("?" for _ in states)
        rows = self.db.query_tuples(
            f"SELECT epoch_id, active_from, active_to FROM epoch_ring WHERE state IN ({placeholders}) ORDER BY active_from, epoch_id",
            states,
        )
        conflicts: list[ScheduleWindowConflict] = []
        for idx, left in enumerate(rows):
            l_id = int(left[0])
            l_start = normalize_utc_ts(str(left[1]))
            l_end = normalize_utc_ts(str(left[2]))
            for right in rows[idx + 1:]:
                r_id = int(right[0])
                r_start = normalize_utc_ts(str(right[1]))
                r_end = normalize_utc_ts(str(right[2]))
                ov_start = max(l_start, r_start)
                ov_end = min(l_end, r_end)
                if ov_start < ov_end:
                    conflicts.append(
                        ScheduleWindowConflict(
                            epoch_a=l_id,
                            epoch_b=r_id,
                            overlap_from=ov_start.strftime("%Y-%m-%dT%H:%M:%SZ"),
                            overlap_to=ov_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
                        )
                    )
        return conflicts

    def stage_epoch_segments(
        self,
        epoch_id: int,
        parent_epoch_id: int | None,
        active_from: str,
        active_to: str,
        segments: dict[str, CorridorSegment],
        documents: Sequence[BayDocument] = (),
        tombstones: frozenset[str] = frozenset(),
        state: str = "STAGED",
    ) -> EpochRingSlot:
        """Persist a new epoch ring slot, its corridor segments, and bay registry entries."""
        s_dt = normalize_utc_ts(active_from)
        e_dt = normalize_utc_ts(active_to)
        if s_dt >= e_dt:
            raise ApronFault("INVALID_EPOCH_WINDOW", f"Epoch {epoch_id} has inverted window [{active_from}, {active_to})")

        ring_slot = epoch_id % max(1, self.policy.epoch_ring_capacity)
        seg_digest = hash_canonical_json({k: v.segment_hash for k, v in sorted(segments.items())})
        tomb_digest = hash_canonical_json(sorted(tombstones))
        stamp = utc_stamp_now()

        with self.db.open_closing() as conn:
            conn.execute("BEGIN IMMEDIATE")
            dup = conn.execute("SELECT 1 FROM epoch_ring WHERE epoch_id = ?", (epoch_id,)).fetchone()
            if dup is not None:
                conn.rollback()
                raise ApronFault("DUPLICATE_EPOCH_ID", f"Epoch {epoch_id} already exists")
            conn.execute(
                "INSERT INTO epoch_ring (epoch_id, parent_epoch_id, ring_slot, state, lock_version, "
                "active_from, active_to, segment_digest, tombstone_digest, created_at, updated_at) "
                "VALUES (?, ?, ?, ?, 1, ?, ?, ?, ?, ?, ?)",
                (
                    epoch_id,
                    parent_epoch_id,
                    ring_slot,
                    state,
                    s_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    e_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    seg_digest,
                    tomb_digest,
                    stamp,
                    stamp,
                ),
            )
            for corridor, seg in sorted(segments.items()):
                p_json, t_json = self.seg_service.encode_segment(seg)
                conn.execute(
                    "INSERT INTO epoch_segments (epoch_id, corridor, postings_json, tombstones_json, segment_hash) "
                    "VALUES (?, ?, ?, ?, ?)",
                    (epoch_id, corridor, p_json, t_json, seg.segment_hash),
                )
            for doc in documents:
                conn.execute(
                    "INSERT OR REPLACE INTO bay_registry "
                    "(bay_id, corridor, thermal_zone, target_temp_c, capacity_kg, valid_from, valid_until, "
                    "bay_status, last_epoch_id, capabilities_json) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, 'LIVE', ?, ?)",
                    (
                        doc.bay_id,
                        doc.corridor,
                        doc.thermal_zone,
                        doc.measured_temp_c,
                        doc.capacity_kg,
                        doc.valid_from,
                        doc.valid_until,
                        epoch_id,
                        json.dumps(list(doc.capabilities), ensure_ascii=False),
                    ),
                )
            for bay_id in tombstones:
                conn.execute(
                    "UPDATE bay_registry SET bay_status = 'REVOKED', last_epoch_id = ? WHERE bay_id = ?",
                    (epoch_id, bay_id),
                )
            conn.commit()
        return self.load_epoch(epoch_id)

    def load_epoch(self, epoch_id: int) -> EpochRingSlot:
        """Load one EpochRingSlot by ID."""
        row = self.db.query_one_tuple(
            "SELECT epoch_id, parent_epoch_id, ring_slot, state, lock_version, "
            "active_from, active_to, segment_digest, tombstone_digest, created_at, updated_at "
            "FROM epoch_ring WHERE epoch_id = ?",
            (epoch_id,),
        )
        if row is None:
            raise ApronFault("EPOCH_NOT_FOUND", f"Epoch {epoch_id} not found")
        return self._row_to_slot(row)

    def load_epoch_segments(self, epoch_id: int) -> dict[str, CorridorSegment]:
        """Rehydrate all immutable CorridorSegments belonging to epoch_id."""
        rows = self.db.query_tuples(
            "SELECT corridor, postings_json, tombstones_json FROM epoch_segments WHERE epoch_id = ? ORDER BY corridor",
            (epoch_id,),
        )
        return {
            str(corr): self.seg_service.decode_segment(epoch_id, str(corr), str(p_json), str(t_json))
            for corr, p_json, t_json in rows
        }

    def get_published_head(self) -> EpochHeadSnapshot:
        """Return the currently PUBLISHED head epoch and verify no overlapping PUBLISHED rows."""
        overlaps = self.check_window_overlaps(states=("PUBLISHED",))
        if overlaps:
            raise ApronFault(
                "EPOCH_WINDOW_OVERLAP",
                f"Published epochs {overlaps[0].epoch_a} and {overlaps[0].epoch_b} overlap",
                metadata={"conflicts": [c.to_dict() for c in overlaps]},
            )
        row = self.db.query_one_tuple(
            "SELECT epoch_id, parent_epoch_id, ring_slot, state, lock_version, "
            "active_from, active_to, segment_digest, tombstone_digest, created_at, updated_at "
            "FROM epoch_ring WHERE state = 'PUBLISHED' ORDER BY epoch_id DESC LIMIT 1"
        )
        if row is None:
            raise ApronFault("NO_PUBLISHED_EPOCH", "No PUBLISHED epoch available in apron ring")
        slot = self._row_to_slot(row)
        seg_rows = self.db.query_tuples(
            "SELECT corridor, segment_hash FROM epoch_segments WHERE epoch_id = ? ORDER BY corridor",
            (slot.epoch_id,),
        )
        hashes = tuple((str(c), str(h)) for c, h in seg_rows)
        combined = hash_canonical_json(
            {
                "epoch_id": slot.epoch_id,
                "segment_digest": slot.segment_digest,
                "tombstone_digest": slot.tombstone_digest,
                "policy_digest": self.policy.policy_digest(),
            }
        )
        return EpochHeadSnapshot(head_epoch=slot, corridor_hashes=hashes, combined_digest=combined)
