"""Service facade for building, merging, and tombstoning immutable corridor segments."""

from __future__ import annotations

from typing import Iterable, Sequence

from cold_bay_index.cargo_bay_stream.contracts import BayChangeEvent

from .contracts import BayDocument, CorridorSegment
from .posting_segment import (
    apply_tombstones_to_segment,
    build_corridor_segment,
    deserialize_segment_json,
    events_to_documents,
    serialize_segment_json,
)


class ThermalInvertedSegService:
    """Service constructing immutable tuple-based inverted segments per air route corridor."""

    def compile_segments(
        self,
        epoch_id: int,
        events: Sequence[BayChangeEvent],
        prior_tombstones: frozenset[str] = frozenset(),
    ) -> tuple[dict[str, CorridorSegment], dict[str, BayDocument], frozenset[str]]:
        """Compile stream events into immutable CorridorSegments keyed by corridor."""
        docs, event_tombs = events_to_documents(events)
        all_tombstones = prior_tombstones | event_tombs
        corridors = sorted({doc.corridor for doc in docs.values()})
        segments = {
            corr: build_corridor_segment(
                epoch_id=epoch_id,
                corridor=corr,
                documents=list(docs.values()),
                tombstones=all_tombstones,
            )
            for corr in corridors
        }
        return segments, docs, all_tombstones

    def tombstone_segment(
        self,
        segment: CorridorSegment,
        new_epoch_id: int,
        revoked_bays: Iterable[str],
    ) -> CorridorSegment:
        """Apply bay revocations to produce a new immutable segment without mutating prior data."""
        return apply_tombstones_to_segment(segment, new_epoch_id, revoked_bays)

    def encode_segment(self, segment: CorridorSegment) -> tuple[str, str]:
        """Serialize immutable segment postings and tombstones to JSON strings."""
        return serialize_segment_json(segment)

    def decode_segment(
        self,
        epoch_id: int,
        corridor: str,
        postings_json: str,
        tombstones_json: str,
    ) -> CorridorSegment:
        """Deserialize an immutable CorridorSegment from SQLite payloads."""
        return deserialize_segment_json(epoch_id, corridor, postings_json, tombstones_json)
