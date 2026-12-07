"""Contracts for immutable tuple-based posting lists and corridor inverted segments."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, NamedTuple


class PostingTuple(NamedTuple):
    """Immutable posting entry stored inside corridor inverted index segments."""

    bay_id: str
    term_freq: int
    bay_doc_len: int
    measured_temp_c: float
    capacity_kg: float
    valid_from: str
    valid_until: str

    def as_dict(self) -> dict[str, Any]:
        """Convert posting tuple to JSON-ready dict."""
        return {
            "bay_id": self.bay_id,
            "term_freq": self.term_freq,
            "bay_doc_len": self.bay_doc_len,
            "measured_temp_c": self.measured_temp_c,
            "capacity_kg": self.capacity_kg,
            "valid_from": self.valid_from,
            "valid_until": self.valid_until,
        }


@dataclass(frozen=True)
class BayDocument:
    """Indexed cold bay descriptor extracted from stream events."""

    bay_id: str
    corridor: str
    thermal_zone: str
    measured_temp_c: float
    capacity_kg: float
    valid_from: str
    valid_until: str
    capabilities: tuple[str, ...]

    def terms(self) -> tuple[str, ...]:
        """Generate normalized index terms for this cold bay document."""
        base = [
            f"corridor:{self.corridor.lower()}",
            f"zone:{self.thermal_zone.lower()}",
        ]
        for cap in self.capabilities:
            base.append(f"cap:{cap.lower()}")
        return tuple(base)


@dataclass(frozen=True)
class CorridorSegment:
    """Immutable corridor-sharded inverted segment with tuple postings and tombstones."""

    epoch_id: int
    corridor: str
    postings_by_term: tuple[tuple[str, tuple[PostingTuple, ...]], ...]
    tombstones: frozenset[str]
    doc_count: int
    avg_doc_len: float
    segment_hash: str

    def lookup_term(self, term: str, include_tombstoned: bool = False) -> tuple[PostingTuple, ...]:
        """Retrieve immutable posting tuple for a term, filtering tombstones by default."""
        for key, postings in self.postings_by_term:
            if key == term:
                if include_tombstoned:
                    return postings
                return tuple(p for p in postings if p.bay_id not in self.tombstones)
        return ()

    def live_bay_ids(self) -> frozenset[str]:
        """Return set of all non-tombstoned bay IDs indexed in this segment."""
        ids: set[str] = set()
        for _term, postings in self.postings_by_term:
            for p in postings:
                if p.bay_id not in self.tombstones:
                    ids.add(p.bay_id)
        return frozenset(ids)

    def to_dict(self) -> dict[str, Any]:
        """Serialize corridor segment to dictionary."""
        return {
            "epoch_id": self.epoch_id,
            "corridor": self.corridor,
            "postings_by_term": {
                term: [p.as_dict() for p in plist] for term, plist in self.postings_by_term
            },
            "tombstones": sorted(self.tombstones),
            "doc_count": self.doc_count,
            "avg_doc_len": round(self.avg_doc_len, 4),
            "segment_hash": self.segment_hash,
        }
