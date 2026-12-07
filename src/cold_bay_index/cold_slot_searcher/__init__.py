"""Cold bay searcher with RRF/IPS debiasing, batch invariance, and empty-set safe metrics."""

from .contracts import (
    BatchSearchOutput,
    IRMetricReport,
    RankedBayHit,
    SlotQuerySpec,
)
from .service import ColdSlotSearcherService

__all__ = [
    "BatchSearchOutput",
    "ColdSlotSearcherService",
    "IRMetricReport",
    "RankedBayHit",
    "SlotQuerySpec",
]
