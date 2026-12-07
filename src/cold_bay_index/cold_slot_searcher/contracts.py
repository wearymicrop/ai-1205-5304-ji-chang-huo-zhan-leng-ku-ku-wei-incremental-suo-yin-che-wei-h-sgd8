"""Contracts for cold-storage bay slot queries, ranked hits, and IR audit metrics."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class SlotQuerySpec:
    """Search request specifying route corridor, thermal zone, probe time, and required kg."""

    query_id: str
    corridor: str
    thermal_zone: str
    target_temp_c: float
    min_capacity_kg: float
    probe_utc: str
    required_capabilities: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        """Serialize query spec into JSON dict."""
        data = asdict(self)
        data["required_capabilities"] = list(self.required_capabilities)
        return data


@dataclass(frozen=True)
class RankedBayHit:
    """Single cold bay candidate scored via RRF+IPS fusion and thermal softmax suitability."""

    bay_id: str
    corridor: str
    bm25_score: float
    thermal_prob: float
    rrf_ips_score: float
    measured_temp_c: float
    capacity_kg: float

    def to_dict(self) -> dict[str, Any]:
        """Serialize ranked bay hit."""
        return {
            "bay_id": self.bay_id,
            "corridor": self.corridor,
            "bm25_score": round(self.bm25_score, 6),
            "thermal_prob": round(self.thermal_prob, 6),
            "rrf_ips_score": round(self.rrf_ips_score, 8),
            "measured_temp_c": self.measured_temp_c,
            "capacity_kg": self.capacity_kg,
        }


@dataclass(frozen=True)
class BatchSearchOutput:
    """Search output bound to an epoch_id and cache digest."""

    query_id: str
    epoch_id: int
    cache_digest: str
    cache_hit: bool
    status_code: str
    hits: tuple[RankedBayHit, ...]

    def to_dict(self) -> dict[str, Any]:
        """Serialize search result."""
        return {
            "query_id": self.query_id,
            "epoch_id": self.epoch_id,
            "cache_digest": self.cache_digest,
            "cache_hit": self.cache_hit,
            "status_code": self.status_code,
            "hits": [h.to_dict() for h in self.hits],
        }


@dataclass(frozen=True)
class IRMetricReport:
    """IR evaluation metrics with explicit zero-denominator / empty-positive semantics."""

    query_id: str
    status_code: str
    precision_at_k: float
    recall_at_k: float
    ndcg_at_k: float
    f1_at_k: float
    relevant_count: int
    retrieved_count: int

    def to_dict(self) -> dict[str, Any]:
        """Serialize IR metric report."""
        return asdict(self)
