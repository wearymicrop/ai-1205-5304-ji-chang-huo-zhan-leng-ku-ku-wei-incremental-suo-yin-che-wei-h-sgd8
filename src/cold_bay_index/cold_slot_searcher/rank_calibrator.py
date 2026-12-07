"""RRF+IPS rank fusion, max-shifted softmax, batch-invariant masked scoring, and IR metrics."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from typing import Sequence

from cold_bay_index.core.epoch_db import ApronPolicy, normalize_utc_ts
from cold_bay_index.thermal_inverted_seg.contracts import CorridorSegment, PostingTuple

from .contracts import IRMetricReport, RankedBayHit, SlotQuerySpec, SubstituteBayHit


@dataclass
class _BayMembership:
    """Thermal zone and capability terms reconstructed from a segment's index vocabulary."""

    zone: str | None = None
    caps: set[str] = field(default_factory=set)


def _posting_active_with_capacity(posting: PostingTuple, query: SlotQuerySpec) -> bool:
    """Half-open [valid_from, valid_until) probe check plus minimum capacity gate."""
    if posting.capacity_kg < query.min_capacity_kg:
        return False
    probe_dt = normalize_utc_ts(query.probe_utc)
    v_from = normalize_utc_ts(posting.valid_from)
    v_until = normalize_utc_ts(posting.valid_until)
    return v_from <= probe_dt < v_until


def _scan_segment_membership(segment: CorridorSegment) -> dict[str, _BayMembership]:
    """Index every live bay id to its thermal zone and capability set via its index terms."""
    membership: dict[str, _BayMembership] = {}
    for term, postings in segment.postings_by_term:
        live = tuple(p for p in postings if p.bay_id not in segment.tombstones)
        if term.startswith("zone:"):
            zone = term.split(":", 1)[1].upper()
            for p in live:
                membership.setdefault(p.bay_id, _BayMembership()).zone = zone
        elif term.startswith("cap:"):
            cap = term.split(":", 1)[1]
            for p in live:
                membership.setdefault(p.bay_id, _BayMembership()).caps.add(cap)
    return membership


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


def _collect_live_postings(segment: CorridorSegment) -> dict[str, PostingTuple]:
    """Collect one representative live posting per bay from any term posting list."""
    by_id: dict[str, PostingTuple] = {}
    for _term, postings in segment.postings_by_term:
        for p in postings:
            if p.bay_id not in segment.tombstones:
                by_id.setdefault(p.bay_id, p)
    return by_id


def _score_population(
    query: SlotQuerySpec,
    segment: CorridorSegment,
    candidate_ids: Sequence[str],
    posting_by_id: dict[str, PostingTuple],
    rrf_k: int,
    ips_power: float,
    softmax_temp: float,
    bm25_k1: float,
    bm25_b: float,
    historical_positions: dict[str, int] | None = None,
) -> tuple[dict[str, float], dict[str, float], dict[str, float]]:
    """Run BM25, temperature softmax, and RRF+IPS fusion over one isolated candidate population."""
    query_terms = [
        f"corridor:{query.corridor.lower()}",
        f"zone:{query.thermal_zone.lower()}",
    ] + [f"cap:{c.lower()}" for c in query.required_capabilities]
    candidate_set = set(candidate_ids)
    bm25_raw: dict[str, float] = {bid: 0.0 for bid in candidate_ids}
    for term in query_terms:
        plist = segment.lookup_term(term, include_tombstoned=False)
        df = len(plist)
        for p in plist:
            if p.bay_id not in candidate_set or not _posting_active_with_capacity(p, query):
                continue
            bm25_raw[p.bay_id] += compute_bm25_term_score(
                tf=p.term_freq,
                doc_len=p.bay_doc_len,
                avg_doc_len=segment.avg_doc_len,
                doc_count=segment.doc_count,
                df=df,
                k1=bm25_k1,
                b=bm25_b,
            )

    ordered_ids = sorted(candidate_ids)
    thermal_logits = [
        -abs(posting_by_id[bid].measured_temp_c - query.target_temp_c)
        + 0.05 * math.log1p(posting_by_id[bid].capacity_kg)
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
    return bm25_raw, thermal_map, fused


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
    """Score and rank exact target-zone bays carrying every required capability."""
    primary, _subs = partition_and_score(
        query=query,
        segment=segment,
        policy=ApronPolicy(
            rrf_k=rrf_k,
            ips_power=ips_power,
            softmax_temperature=softmax_temp,
            bm25_k1=bm25_k1,
            bm25_b=bm25_b,
        ),
        historical_positions=historical_positions,
    )
    return primary


def partition_and_score(
    query: SlotQuerySpec,
    segment: CorridorSegment | None,
    policy: ApronPolicy,
    historical_positions: dict[str, int] | None = None,
) -> tuple[tuple[RankedBayHit, ...], tuple[SubstituteBayHit, ...]]:
    """Partition live bays into strict primary hits and independently ranked substitute hits.

    Primary population: target thermal zone AND all required capabilities AND capacity/window.
    Substitute population (only when urgent + explicit allow): zone must appear in the policy's
    direction-aware substitution graph, measured temperature must stay within the configured
    tolerance, and every required capability must still be present. The two populations are
    ranked separately so a substitute bay can never outrank an exact-zone bay.
    """
    if segment is None or segment.doc_count == 0:
        return (), ()

    membership = _scan_segment_membership(segment)
    live_postings = _collect_live_postings(segment)
    required_caps = {c.lower() for c in query.required_capabilities}
    target_zone = query.thermal_zone.upper()

    primary_ids: list[str] = []
    substitute_ids: list[str] = []
    for bid, posting in sorted(live_postings.items()):
        if not _posting_active_with_capacity(posting, query):
            continue
        info = membership.get(bid, _BayMembership())
        if not required_caps.issubset(info.caps):
            continue
        if info.zone == target_zone:
            primary_ids.append(bid)
        elif query.urgent and query.allow_substitution:
            compatible_zones = {z.upper() for z in policy.allowed_substitute_zones(target_zone)}
            deviation = abs(posting.measured_temp_c - query.target_temp_c)
            if info.zone in compatible_zones and deviation <= policy.substitute_temp_tolerance_c:
                substitute_ids.append(bid)

    if not primary_ids and not substitute_ids:
        return (), ()

    bm25_p, thermal_p, fused_p = _score_population(
        query, segment, primary_ids, live_postings,
        policy.rrf_k, policy.ips_power, policy.softmax_temperature, policy.bm25_k1, policy.bm25_b,
        historical_positions=historical_positions,
    )
    primary_hits = [
        RankedBayHit(
            bay_id=bid,
            corridor=segment.corridor,
            bm25_score=round(bm25_p[bid], 6),
            thermal_prob=round(thermal_p[bid], 6),
            rrf_ips_score=round(fused_p[bid], 8),
            measured_temp_c=live_postings[bid].measured_temp_c,
            capacity_kg=live_postings[bid].capacity_kg,
        )
        for bid in primary_ids
    ]
    primary_hits.sort(key=lambda h: (-h.rrf_ips_score, -h.thermal_prob, h.bay_id))

    substitute_hits: list[SubstituteBayHit] = []
    if substitute_ids:
        bm25_s, thermal_s, fused_s = _score_population(
            query, segment, substitute_ids, live_postings,
            policy.rrf_k, policy.ips_power, policy.softmax_temperature,
            policy.bm25_k1, policy.bm25_b,
            historical_positions=historical_positions,
        )
        for bid in substitute_ids:
            posting = live_postings[bid]
            bay_zone = str(membership[bid].zone)
            deviation = abs(posting.measured_temp_c - query.target_temp_c)
            deviation_penalty = min(
                policy.substitute_max_penalty - policy.substitute_base_penalty,
                policy.substitute_deviation_penalty_per_c * deviation,
            )
            penalty_factor = round(
                min(
                    policy.substitute_max_penalty,
                    policy.substitute_base_penalty + deviation_penalty,
                ),
                6,
            )
            adjusted = round(fused_s[bid] * (1.0 - penalty_factor), 8)
            reason = (
                f"SUBSTITUTE_ZONE_DOWNGRADE: bay zone {bay_zone} replaces target {target_zone}; "
                f"temp deviation {deviation:.2f}C within tolerance "
                f"{policy.substitute_temp_tolerance_c:.2f}C; penalty_factor={penalty_factor:.3f}"
            )
            substitute_hits.append(
                SubstituteBayHit(
                    bay_id=bid,
                    corridor=segment.corridor,
                    target_zone=target_zone,
                    substitute_zone=bay_zone,
                    measured_temp_c=posting.measured_temp_c,
                    capacity_kg=posting.capacity_kg,
                    temp_deviation_c=round(deviation, 6),
                    bm25_score=round(bm25_s[bid], 6),
                    thermal_prob=round(thermal_s[bid], 6),
                    rrf_ips_score=round(fused_s[bid], 8),
                    adjusted_score=adjusted,
                    penalty_factor=penalty_factor,
                    downweight_reason=reason,
                    rule_id="SUB-ZONE-COMPAT",
                )
            )
        substitute_hits.sort(key=lambda h: (-h.adjusted_score, h.temp_deviation_c, h.bay_id))

    return tuple(primary_hits), tuple(substitute_hits)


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
