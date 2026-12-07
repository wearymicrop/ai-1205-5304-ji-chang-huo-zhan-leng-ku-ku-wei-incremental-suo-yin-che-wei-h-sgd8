"""Thermal inverted index segment builder with immutable tuple-based posting lists."""

from .contracts import BayDocument, CorridorSegment, PostingTuple
from .service import ThermalInvertedSegService

__all__ = [
    "BayDocument",
    "CorridorSegment",
    "PostingTuple",
    "ThermalInvertedSegService",
]
