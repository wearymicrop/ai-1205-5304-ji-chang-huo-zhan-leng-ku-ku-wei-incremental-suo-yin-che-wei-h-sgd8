"""Cargo cold-storage bay event stream normalizer and half-open UTC interval guard."""

from .contracts import BayChangeEvent, BayIntervalSplit, StreamBatchReport
from .service import CargoBayStreamService

__all__ = [
    "BayChangeEvent",
    "BayIntervalSplit",
    "CargoBayStreamService",
    "StreamBatchReport",
]
