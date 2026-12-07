"""Service facade for atomic epoch ring publishing, CAS switching, and inspection."""

from __future__ import annotations

from typing import Sequence

from cold_bay_index.core.epoch_db import ApronFault, ApronPolicy, EpochDatabase, normalize_utc_ts
from cold_bay_index.thermal_inverted_seg.contracts import BayDocument, CorridorSegment
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService

from .contracts import EpochHeadSnapshot, EpochRingSlot, ScheduleWindowConflict
from .epoch_pointer import EpochRingManager


class ApronEpochRingService:
    """Service coordinating incremental epoch staging, CAS publish, and pointer inspection."""

    def __init__(
        self,
        db: EpochDatabase,
        seg_service: ThermalInvertedSegService,
        policy: ApronPolicy | None = None,
    ) -> None:
        self._db = db
        self._policy = policy or ApronPolicy()
        self._mgr = EpochRingManager(db, seg_service, self._policy)

    def stage_epoch(
        self,
        active_from: str,
        active_to: str,
        segments: dict[str, CorridorSegment],
        documents: Sequence[BayDocument] = (),
        tombstones: frozenset[str] = frozenset(),
        epoch_id: int | None = None,
        parent_epoch_id: int | None = None,
    ) -> EpochRingSlot:
        """Stage a new epoch with its corridor segments into the ring."""
        eid = epoch_id if epoch_id is not None else self._mgr.next_epoch_id()
        return self._mgr.stage_epoch_segments(
            epoch_id=eid,
            parent_epoch_id=parent_epoch_id,
            active_from=active_from,
            active_to=active_to,
            segments=segments,
            documents=documents,
            tombstones=tombstones,
            state="STAGED",
        )

    def publish_epoch(self, epoch_id: int, expected_lock_version: int) -> EpochRingSlot:
        """Atomically promote a STAGED or ROLLED_BACK epoch to PUBLISHED via CAS lock."""
        slot = self._mgr.load_epoch(epoch_id)
        if slot.state not in {"STAGED", "ROLLED_BACK", "SUPERSEDED"}:
            raise ApronFault(
                "ILLEGAL_EPOCH_STATE",
                f"Epoch {epoch_id} in state {slot.state} cannot be published",
            )
        s_dt = normalize_utc_ts(slot.active_from)
        e_dt = normalize_utc_ts(slot.active_to)
        staged_others = self._db.query_tuples(
            "SELECT epoch_id, active_from, active_to FROM epoch_ring WHERE state = 'STAGED' AND epoch_id != ?",
            (epoch_id,),
        )
        for other_id, o_from, o_to in staged_others:
            if max(s_dt, normalize_utc_ts(str(o_from))) < min(e_dt, normalize_utc_ts(str(o_to))):
                raise ApronFault(
                    "EPOCH_WINDOW_OVERLAP",
                    f"Epoch {epoch_id} overlaps STAGED epoch {other_id}",
                    metadata={"epoch_id": epoch_id, "conflicting_epoch_id": int(other_id)},
                )
        self._db.cas_epoch_transition(epoch_id, expected_lock_version, "PUBLISHED")
        return self._mgr.load_epoch(epoch_id)

    def rollback_to_epoch(self, target_epoch_id: int, expected_lock_version: int, faulty_epoch_id: int) -> EpochRingSlot:
        """Mark faulty_epoch_id as ROLLED_BACK and republish target_epoch_id atomically."""
        faulty = self._mgr.load_epoch(faulty_epoch_id)
        self._db.cas_epoch_transition(faulty.epoch_id, faulty.lock_version, "ROLLED_BACK")
        self._db.cas_epoch_transition(target_epoch_id, expected_lock_version, "PUBLISHED")
        return self._mgr.load_epoch(target_epoch_id)

    def get_head(self) -> EpochHeadSnapshot:
        """Return currently PUBLISHED head snapshot."""
        return self._mgr.get_published_head()

    def load_epoch(self, epoch_id: int) -> EpochRingSlot:
        """Load metadata for a specific epoch."""
        return self._mgr.load_epoch(epoch_id)

    def load_segments(self, epoch_id: int) -> dict[str, CorridorSegment]:
        """Load immutable segments for a specific epoch."""
        return self._mgr.load_epoch_segments(epoch_id)

    def detect_overlaps(self) -> list[ScheduleWindowConflict]:
        """Inspect STAGED and PUBLISHED epochs for overlapping flight-schedule intervals."""
        return self._mgr.check_window_overlaps(states=("PUBLISHED", "STAGED"))
