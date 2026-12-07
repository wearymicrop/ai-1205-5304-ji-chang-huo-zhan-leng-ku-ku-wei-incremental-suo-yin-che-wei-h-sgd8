"""Service facade for searching published cold bay segments with cache invalidation."""

from __future__ import annotations

import json
from typing import Sequence

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.core.epoch_db import ApronPolicy, EpochDatabase, hash_canonical_json, utc_stamp_now

from .contracts import BatchSearchOutput, IRMetricReport, RankedBayHit, SlotQuerySpec
from .rank_calibrator import (
    evaluate_ir_metrics,
    fuse_rrf_with_ips,
    score_batch_with_masks,
    score_single_query,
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
        """Search the currently PUBLISHED epoch segments with digest-keyed query caching."""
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
                return BatchSearchOutput(
                    query_id=data["query_id"],
                    epoch_id=int(data["epoch_id"]),
                    cache_digest=data["cache_digest"],
                    cache_hit=True,
                    status_code=data["status_code"],
                    hits=tuple(RankedBayHit(**h) for h in data["hits"]),
                )

        segments = self._ring.load_segments(epoch_id)
        seg = segments.get(query.corridor.upper())
        hits = score_single_query(
            query=query,
            segment=seg,
            historical_positions=historical_positions,
            rrf_k=self._policy.rrf_k,
            ips_power=self._policy.ips_power,
            softmax_temp=self._policy.softmax_temperature,
            bm25_k1=self._policy.bm25_k1,
            bm25_b=self._policy.bm25_b,
        )
        status = "OK" if hits else "EMPTY_HIT_SET"
        output = BatchSearchOutput(
            query_id=query.query_id,
            epoch_id=epoch_id,
            cache_digest=cache_digest,
            cache_hit=False,
            status_code=status,
            hits=hits,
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
