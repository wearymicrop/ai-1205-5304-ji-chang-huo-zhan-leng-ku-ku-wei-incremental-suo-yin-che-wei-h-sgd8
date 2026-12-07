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
    # Urgent cargo may accept a compatible near-temperature substitute zone when no
    # exact-zone bay is available; substitution still requires an explicit allow flag.
    urgent: bool = False
    allow_substitution: bool = False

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
class SubstituteBayHit:
    """Compatible cross-zone bay ranked independently of primary hits, with down-weight reason."""

    bay_id: str
    corridor: str
    target_zone: str
    substitute_zone: str
    measured_temp_c: float
    capacity_kg: float
    temp_deviation_c: float
    bm25_score: float
    thermal_prob: float
    rrf_ips_score: float
    adjusted_score: float
    penalty_factor: float
    downweight_reason: str
    rule_id: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize substitute bay hit including the explicit down-weight reason."""
        return {
            "bay_id": self.bay_id,
            "corridor": self.corridor,
            "target_zone": self.target_zone,
            "substitute_zone": self.substitute_zone,
            "measured_temp_c": self.measured_temp_c,
            "capacity_kg": self.capacity_kg,
            "temp_deviation_c": round(self.temp_deviation_c, 6),
            "bm25_score": round(self.bm25_score, 6),
            "thermal_prob": round(self.thermal_prob, 6),
            "rrf_ips_score": round(self.rrf_ips_score, 8),
            "adjusted_score": round(self.adjusted_score, 8),
            "penalty_factor": round(self.penalty_factor, 6),
            "downweight_reason": self.downweight_reason,
            "rule_id": self.rule_id,
        }


@dataclass(frozen=True)
class BatchSearchOutput:
    """Search output bound to an epoch_id and cache digest.

    ``hits`` only ever contains exact target-zone bays that carry every required
    capability. Cross-zone substitutes are isolated in ``substitute_hits`` and are
    populated solely for urgent queries that explicitly opt into substitution.
    """

    query_id: str
    epoch_id: int
    cache_digest: str
    cache_hit: bool
    status_code: str
    hits: tuple[RankedBayHit, ...]
    substitute_hits: tuple[SubstituteBayHit, ...] = ()
    substitution_applied: bool = False

    def to_dict(self) -> dict[str, Any]:
        """Serialize search result."""
        return {
            "query_id": self.query_id,
            "epoch_id": self.epoch_id,
            "cache_digest": self.cache_digest,
            "cache_hit": self.cache_hit,
            "status_code": self.status_code,
            "hits": [h.to_dict() for h in self.hits],
            "substitute_hits": [h.to_dict() for h in self.substitute_hits],
            "substitution_applied": self.substitution_applied,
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
