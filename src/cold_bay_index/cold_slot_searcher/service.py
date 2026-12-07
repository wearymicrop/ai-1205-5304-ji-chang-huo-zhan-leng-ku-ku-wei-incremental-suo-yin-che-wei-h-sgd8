"""Service facade for searching published cold bay segments with cache invalidation."""

from __future__ import annotations

import json
from typing import Sequence

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.core.epoch_db import ApronPolicy, EpochDatabase, hash_canonical_json, utc_stamp_now

from .contracts import BatchSearchOutput, IRMetricReport, RankedBayHit, SlotQuerySpec, SubstituteBayHit
from .rank_calibrator import (
    evaluate_ir_metrics,
    fuse_rrf_with_ips,
    partition_and_score,
    score_batch_with_masks,
)


class ColdSlotSearcherService:
    """Service executing epoch-bound cold bay retrieval, batch scoring, and IR evaluation."""

    def __init__(
        self,
        db: EpochDatabase,
        epoch_ring: ApronEpochRingService,
        policy: ApronPolicy | None = None,
    ) -> None:
        self._db = db
        self._ring = epoch_ring
        self._policy = policy or ApronPolicy()

    def search(
        self,
        query: SlotQuerySpec,
        historical_positions: dict[str, int] | None = None,
        use_cache: bool = True,
    ) -> BatchSearchOutput:
        """Search the currently PUBLISHED epoch segments with digest-keyed query caching.

        The cache digest binds epoch_id + segment/tombstone digests + the full policy
        digest (including temperature tolerance and substitution rules). Any rule update
        therefore changes the digest: old rows never match, and are purged on the miss.
        """
        head = self._ring.get_head()
        epoch_id = head.head_epoch.epoch_id
        cache_digest = head.combined_digest
        query_digest = hash_canonical_json(
            {
                "query": query.to_dict(),
                "epoch_id": epoch_id,
                "cache_digest": cache_digest,
                "hist_pos": sorted((historical_positions or {}).items()),
            }
        )

        if use_cache:
            cached = self._db.query_one_tuple(
                "SELECT response_json FROM search_cache WHERE query_digest = ? AND cache_digest = ?",
                (query_digest, cache_digest),
            )
            if cached is not None:
                data = json.loads(str(cached[0]))
                return self._deserialize_output(data, cache_hit=True)
            # Rule/epoch updates change the digest; remove rows that can never be current.
            self._db.run_dml(
                "DELETE FROM search_cache WHERE cache_digest != ?",
                (cache_digest,),
            )

        segments = self._ring.load_segments(epoch_id)
        seg = segments.get(query.corridor.upper())
        primary_hits, substitute_hits = partition_and_score(
            query=query,
            segment=seg,
            policy=self._policy,
            historical_positions=historical_positions,
        )
        substitution_active = (
            query.urgent
            and query.allow_substitution
            and not primary_hits
            and bool(substitute_hits)
        )
        if primary_hits:
            status = "OK"
        elif substitution_active:
            status = "SUBSTITUTE_ONLY"
        else:
            status = "EMPTY_HIT_SET"
        output = BatchSearchOutput(
            query_id=query.query_id,
            epoch_id=epoch_id,
            cache_digest=cache_digest,
            cache_hit=False,
            status_code=status,
            hits=primary_hits,
            substitute_hits=substitute_hits,
            substitution_applied=substitution_active,
        )
        if use_cache:
            self._db.run_dml(
                "INSERT OR REPLACE INTO search_cache (query_digest, epoch_id, cache_digest, response_json, stored_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    query_digest,
                    epoch_id,
                    cache_digest,
                    json.dumps(output.to_dict(), ensure_ascii=False),
                    utc_stamp_now(),
                ),
            )
        return output

    @staticmethod
    def _deserialize_output(data: dict, cache_hit: bool) -> BatchSearchOutput:
        """Rebuild a BatchSearchOutput, tolerating pre-substitution cache payload shapes."""
        return BatchSearchOutput(
            query_id=data["query_id"],
            epoch_id=int(data["epoch_id"]),
            cache_digest=data["cache_digest"],
            cache_hit=cache_hit,
            status_code=data["status_code"],
            hits=tuple(RankedBayHit(**h) for h in data["hits"]),
            substitute_hits=tuple(
                SubstituteBayHit(**h) for h in data.get("substitute_hits", [])
            ),
            substitution_applied=bool(data.get("substitution_applied", False)),
        )

    def score_padded_batch(
        self,
        logit_matrix: Sequence[Sequence[float]],
        valid_masks: Sequence[Sequence[int]],
        temperature: float | None = None,
    ) -> list[tuple[float, ...]]:
        """Expose batch-invariant masked softmax evaluation."""
        temp = temperature if temperature is not None else self._policy.softmax_temperature
        return score_batch_with_masks(logit_matrix, valid_masks, temperature=temp)

    def evaluate_hits(
        self,
        query_id: str,
        retrieved_ids: Sequence[str],
        relevant_ids: Sequence[str],
        k: int = 5,
    ) -> IRMetricReport:
        """Compute empty-set safe IR evaluation metrics."""
        return evaluate_ir_metrics(query_id, retrieved_ids, relevant_ids, k=k)

    def fuse_ranks_ips(
        self,
        lexical_scores: dict[str, float],
        thermal_scores: dict[str, float],
        historical_positions: dict[str, int] | None = None,
    ) -> dict[str, float]:
        """Run RRF + IPS debiasing directly over score maps."""
        return fuse_rrf_with_ips(
            lexical_scores=lexical_scores,
            thermal_scores=thermal_scores,
            historical_positions=historical_positions,
            rrf_k=self._policy.rrf_k,
            ips_power=self._policy.ips_power,
        )
