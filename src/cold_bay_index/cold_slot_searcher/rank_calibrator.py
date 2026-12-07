"""RRF+IPS rank fusion, max-shifted softmax, batch-invariant masked scoring, and IR metrics."""

from __future__ import annotations

import math
from typing import Sequence

from cold_bay_index.core.epoch_db import normalize_utc_ts
from cold_bay_index.thermal_inverted_seg.contracts import CorridorSegment, PostingTuple

from .contracts import IRMetricReport, RankedBayHit, SlotQuerySpec


def shifted_logsumexp(logits: Sequence[float]) -> float:
    """Compute log(sum(exp(z))) via max-shifting to prevent overflow/underflow."""
    if not logits:
        raise ValueError("logits must not be empty")
    m = max(logits)
    if math.isinf(m):
        return m
    total = 0.0
    for z in logits:
        total += math.exp(z - m)
    return m + math.log(total)


def shifted_softmax(logits: Sequence[float], temperature: float = 1.0) -> tuple[float, ...]:
    """Compute numerically stable temperature-scaled softmax distribution."""
    if not logits:
        return ()
    if temperature <= 0.0:
        raise ValueError("temperature must be > 0")
    scaled = [z / temperature for z in logits]
    lse = shifted_logsumexp(scaled)
    raw = tuple(math.exp(z - lse) for z in scaled)
    denom = sum(raw)
    if denom <= 0.0 or math.isnan(denom):
        uni = 1.0 / len(logits)
        return tuple(uni for _ in logits)
    return tuple(p / denom for p in raw)


def compute_bm25_term_score(
    tf: int,
    doc_len: int,
    avg_doc_len: float,
    doc_count: int,
    df: int,
    k1: float = 1.4,
    b: float = 0.72,
) -> float:
    """Compute standard Okapi BM25 term contribution."""
    if doc_count <= 0 or df <= 0 or tf <= 0:
        return 0.0
    idf = math.log((doc_count - df + 0.5) / (df + 0.5) + 1.0)
    norm_len = doc_len / max(avg_doc_len, 1e-6)
    denom = tf + k1 * (1.0 - b + b * norm_len)
    return idf * ((tf * (k1 + 1.0)) / max(denom, 1e-9))


def fuse_rrf_with_ips(
    lexical_scores: dict[str, float],
    thermal_scores: dict[str, float],
    historical_positions: dict[str, int] | None = None,
    rrf_k: int = 60,
    ips_power: float = 0.45,
) -> dict[str, float]:
    """Fuse heterogeneous channels via Reciprocal Rank Fusion weighted by IPS debiasing.

    Because RRF operates strictly on per-channel ordinal ranks rather than raw magnitudes,
    multiplying an entire channel's scores by any positive constant preserves rank order.
    Historical display position bias is corrected via propensity p(pos) = 1 / pos^ips_power,
    giving inverse-propensity weight (1 / p(pos)) = pos^ips_power (capped for stability).
    """
    all_ids = sorted(set(lexical_scores.keys()) | set(thermal_scores.keys()))
    if not all_ids:
        return {}
    lex_order = sorted(lexical_scores.keys(), key=lambda bid: (-lexical_scores[bid], bid))
    thm_order = sorted(thermal_scores.keys(), key=lambda bid: (-thermal_scores[bid], bid))
    lex_rank = {bid: idx + 1 for idx, bid in enumerate(lex_order)}
    thm_rank = {bid: idx + 1 for idx, bid in enumerate(thm_order)}
    pos_map = historical_positions or {}

    fused: dict[str, float] = {}
    for bid in all_ids:
        r_lex = 1.0 / (rrf_k + lex_rank[bid]) if bid in lex_rank else 0.0
        r_thm = 1.0 / (rrf_k + thm_rank[bid]) if bid in thm_rank else 0.0
        pos = max(1, int(pos_map.get(bid, 1)))
        inv_propensity = min(4.0, float(pos) ** ips_power)
        fused[bid] = (r_lex + r_thm) * (1.0 + 0.25 * (inv_propensity - 1.0))
    return fused


def _filter_posting_active(posting: PostingTuple, query: SlotQuerySpec) -> bool:
    if posting.capacity_kg < query.min_capacity_kg:
        return False
    probe_dt = normalize_utc_ts(query.probe_utc)
    v_from = normalize_utc_ts(posting.valid_from)
    v_until = normalize_utc_ts(posting.valid_until)
    return v_from <= probe_dt < v_until


def score_single_query(
    query: SlotQuerySpec,
    segment: CorridorSegment | None,
    historical_positions: dict[str, int] | None = None,
    rrf_k: int = 60,
    ips_power: float = 0.45,
    softmax_temp: float = 1.15,
    bm25_k1: float = 1.4,
    bm25_b: float = 0.72,
) -> tuple[RankedBayHit, ...]:
    """Score and rank matching cold bays for a single SlotQuerySpec."""
    if segment is None or segment.doc_count == 0:
        return ()

    query_terms = [
        f"corridor:{query.corridor.lower()}",
        f"zone:{query.thermal_zone.lower()}",
    ] + [f"cap:{c.lower()}" for c in query.required_capabilities]

    bm25_raw: dict[str, float] = {}
    posting_by_id: dict[str, PostingTuple] = {}
    for term in query_terms:
        plist = segment.lookup_term(term, include_tombstoned=False)
        df = len(plist)
        for p in plist:
            if not _filter_posting_active(p, query):
                continue
            posting_by_id[p.bay_id] = p
            bm25_raw[p.bay_id] = bm25_raw.get(p.bay_id, 0.0) + compute_bm25_term_score(
                tf=p.term_freq,
                doc_len=p.bay_doc_len,
                avg_doc_len=segment.avg_doc_len,
                doc_count=segment.doc_count,
                df=df,
                k1=bm25_k1,
                b=bm25_b,
            )

    if not posting_by_id:
        return ()

    ordered_ids = sorted(posting_by_id.keys())
    thermal_logits = [
        -abs(posting_by_id[bid].measured_temp_c - query.target_temp_c) + 0.05 * math.log1p(posting_by_id[bid].capacity_kg)
        for bid in ordered_ids
    ]
    thermal_probs = shifted_softmax(thermal_logits, temperature=softmax_temp)
    thermal_map = dict(zip(ordered_ids, thermal_probs))
    fused = fuse_rrf_with_ips(
        lexical_scores=bm25_raw,
        thermal_scores=thermal_map,
        historical_positions=historical_positions,
        rrf_k=rrf_k,
        ips_power=ips_power,
    )

    hits = [
        RankedBayHit(
            bay_id=bid,
            corridor=segment.corridor,
            bm25_score=round(bm25_raw[bid], 6),
            thermal_prob=round(thermal_map[bid], 6),
            rrf_ips_score=round(fused[bid], 8),
            measured_temp_c=posting_by_id[bid].measured_temp_c,
            capacity_kg=posting_by_id[bid].capacity_kg,
        )
        for bid in ordered_ids
    ]
    hits.sort(key=lambda h: (-h.rrf_ips_score, -h.thermal_prob, h.bay_id))
    return tuple(hits)


def score_batch_with_masks(
    logit_matrix: Sequence[Sequence[float]],
    valid_masks: Sequence[Sequence[int]],
    temperature: float = 1.0,
) -> list[tuple[float, ...]]:
    """Compute masked per-row softmax guaranteeing batch=1 vs padded batch=N invariance.

    Masked positions (mask == 0) are isolated to exact 0.0 probability without leaking
    padding values into max-shift or denominator sums; all-masked rows return 0.0 safely.
    """
    if len(logit_matrix) != len(valid_masks):
        raise ValueError("logit_matrix and valid_masks must have matching batch length")
    outputs: list[tuple[float, ...]] = []
    for row_logits, row_mask in zip(logit_matrix, valid_masks):
        if len(row_logits) != len(row_mask):
            raise ValueError("row_logits and row_mask width mismatch")
        active_indices = [idx for idx, flag in enumerate(row_mask) if flag == 1]
        if not active_indices:
            outputs.append(tuple(0.0 for _ in row_logits))
            continue
        active_vals = [row_logits[idx] for idx in active_indices]
        active_probs = shifted_softmax(active_vals, temperature=temperature)
        full_row = [0.0] * len(row_logits)
        for pos, prob in zip(active_indices, active_probs):
            full_row[pos] = prob
        outputs.append(tuple(full_row))
    return outputs


def evaluate_ir_metrics(
    query_id: str,
    retrieved_ids: Sequence[str],
    relevant_ids: Sequence[str],
    k: int = 5,
) -> IRMetricReport:
    """Compute Precision@k, Recall@k, NDCG@k, and F1@k with zero-division protection."""
    rel_set = set(relevant_ids)
    top_k = list(retrieved_ids[: max(1, k)])
    if not rel_set and not top_k:
        return IRMetricReport(query_id, "EMPTY_BOTH", 0.0, 0.0, 0.0, 0.0, 0, 0)
    if not rel_set:
        return IRMetricReport(query_id, "EMPTY_RELEVANT_SET", 0.0, 0.0, 0.0, 0.0, 0, len(top_k))
    if not top_k:
        return IRMetricReport(query_id, "EMPTY_HIT_SET", 0.0, 0.0, 0.0, 0.0, len(rel_set), 0)

    hits = sum(1 for item in top_k if item in rel_set)
    precision = hits / len(top_k)
    recall = hits / len(rel_set)
    f1 = (2.0 * precision * recall / (precision + recall)) if (precision + recall) > 0.0 else 0.0

    dcg = 0.0
    for rank_idx, item in enumerate(top_k, start=1):
        if item in rel_set:
            dcg += 1.0 / math.log2(rank_idx + 1)
    ideal_hits = min(len(rel_set), len(top_k))
    idcg = sum(1.0 / math.log2(r + 1) for r in range(1, ideal_hits + 1))
    ndcg = (dcg / idcg) if idcg > 0.0 else 0.0

    return IRMetricReport(
        query_id=query_id,
        status_code="OK",
        precision_at_k=round(precision, 6),
        recall_at_k=round(recall, 6),
        ndcg_at_k=round(ndcg, 6),
        f1_at_k=round(f1, 6),
        relevant_count=len(rel_set),
        retrieved_count=len(top_k),
    )
