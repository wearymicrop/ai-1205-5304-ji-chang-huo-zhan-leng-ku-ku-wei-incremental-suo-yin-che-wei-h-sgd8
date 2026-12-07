"""Immutable tuple-based inverted index segment builder, delta merger, and tombstoning."""

from __future__ import annotations

import json
from collections import defaultdict
from typing import Iterable, Sequence

from cold_bay_index.cargo_bay_stream.contracts import BayChangeEvent, BayOpKind
from cold_bay_index.core.epoch_db import hash_canonical_json

from .contracts import BayDocument, CorridorSegment, PostingTuple


def events_to_documents(
    events: Sequence[BayChangeEvent],
) -> tuple[dict[str, BayDocument], frozenset[str]]:
    """Fold ordered stream events into active BayDocuments and revoked tombstones."""
    docs: dict[str, BayDocument] = {}
    tombstones: set[str] = set()
    for ev in sorted(events, key=lambda x: (x.seq_no, x.bay_id)):
        if ev.op_kind in {BayOpKind.BAY_REVOKE, BayOpKind.BAY_HOLD}:
            tombstones.add(ev.bay_id)
            docs.pop(ev.bay_id, None)
            continue
        tombstones.discard(ev.bay_id)
        docs[ev.bay_id] = BayDocument(
            bay_id=ev.bay_id,
            corridor=ev.corridor,
            thermal_zone=ev.thermal_zone,
            measured_temp_c=ev.measured_temp_c,
            capacity_kg=ev.capacity_kg,
            valid_from=ev.valid_from,
            valid_until=ev.valid_until,
            capabilities=ev.capabilities,
        )
    return docs, frozenset(tombstones)


def build_corridor_segment(
    epoch_id: int,
    corridor: str,
    documents: Sequence[BayDocument],
    tombstones: frozenset[str] = frozenset(),
) -> CorridorSegment:
    """Build an immutable tuple-based inverted index segment for one air route corridor."""
    term_map: dict[str, list[PostingTuple]] = defaultdict(list)
    total_len = 0
    live_docs = [d for d in documents if d.corridor == corridor and d.bay_id not in tombstones]
    live_docs.sort(key=lambda d: d.bay_id)

    for doc in live_docs:
        doc_terms = doc.terms()
        doc_len = len(doc_terms)
        total_len += doc_len
        counts: dict[str, int] = defaultdict(int)
        for term in doc_terms:
            counts[term] += 1
        for term, tf in sorted(counts.items()):
            term_map[term].append(
                PostingTuple(
                    bay_id=doc.bay_id,
                    term_freq=tf,
                    bay_doc_len=doc_len,
                    measured_temp_c=doc.measured_temp_c,
                    capacity_kg=doc.capacity_kg,
                    valid_from=doc.valid_from,
                    valid_until=doc.valid_until,
                )
            )

    frozen_postings = tuple(
        (term, tuple(sorted(plist, key=lambda p: p.bay_id)))
        for term, plist in sorted(term_map.items())
    )
    avg_len = (total_len / len(live_docs)) if live_docs else 0.0
    seg_hash = compute_segment_hash(epoch_id, corridor, frozen_postings, tombstones)
    return CorridorSegment(
        epoch_id=epoch_id,
        corridor=corridor,
        postings_by_term=frozen_postings,
        tombstones=tombstones,
        doc_count=len(live_docs),
        avg_doc_len=avg_len,
        segment_hash=seg_hash,
    )


def apply_tombstones_to_segment(
    segment: CorridorSegment,
    new_epoch_id: int,
    revoked_bays: Iterable[str],
) -> CorridorSegment:
    """Return a new immutable CorridorSegment stripping newly revoked bays and adding tombstones."""
    merged_tombstones = segment.tombstones | frozenset(revoked_bays)
    filtered_postings: list[tuple[str, tuple[PostingTuple, ...]]] = []
    live_ids: set[str] = set()
    total_len = 0
    seen_doc_len: dict[str, int] = {}

    for term, postings in segment.postings_by_term:
        kept = tuple(p for p in postings if p.bay_id not in merged_tombstones)
        if kept:
            filtered_postings.append((term, kept))
            for p in kept:
                live_ids.add(p.bay_id)
                seen_doc_len[p.bay_id] = p.bay_doc_len

    total_len = sum(seen_doc_len.values())
    doc_cnt = len(live_ids)
    avg_len = (total_len / doc_cnt) if doc_cnt else 0.0
    frozen = tuple(filtered_postings)
    seg_hash = compute_segment_hash(new_epoch_id, segment.corridor, frozen, merged_tombstones)
    return CorridorSegment(
        epoch_id=new_epoch_id,
        corridor=segment.corridor,
        postings_by_term=frozen,
        tombstones=merged_tombstones,
        doc_count=doc_cnt,
        avg_doc_len=avg_len,
        segment_hash=seg_hash,
    )


def compute_segment_hash(
    epoch_id: int,
    corridor: str,
    postings_by_term: tuple[tuple[str, tuple[PostingTuple, ...]], ...],
    tombstones: frozenset[str],
) -> str:
    """Compute SHA-256 digest over immutable postings and tombstone set."""
    return hash_canonical_json(
        {
            "epoch_id": epoch_id,
            "corridor": corridor,
            "postings": [
                [term, [list(p) for p in plist]] for term, plist in postings_by_term
            ],
            "tombstones": sorted(tombstones),
        }
    )


def serialize_segment_json(segment: CorridorSegment) -> tuple[str, str]:
    """Serialize postings_by_term and tombstones into canonical JSON strings for SQLite."""
    postings_payload = {
        term: [list(p) for p in plist] for term, plist in segment.postings_by_term
    }
    return (
        json.dumps(postings_payload, sort_keys=True, ensure_ascii=False),
        json.dumps(sorted(segment.tombstones), ensure_ascii=False),
    )


def deserialize_segment_json(
    epoch_id: int,
    corridor: str,
    postings_json: str,
    tombstones_json: str,
) -> CorridorSegment:
    """Rehydrate an immutable CorridorSegment from stored SQLite JSON payloads."""
    raw_postings = json.loads(postings_json)
    tombstones = frozenset(json.loads(tombstones_json))
    entries: list[tuple[str, tuple[PostingTuple, ...]]] = []
    seen_lens: dict[str, int] = {}
    for term in sorted(raw_postings.keys()):
        plist = tuple(
            PostingTuple(
                bay_id=str(row[0]),
                term_freq=int(row[1]),
                bay_doc_len=int(row[2]),
                measured_temp_c=float(row[3]),
                capacity_kg=float(row[4]),
                valid_from=str(row[5]),
                valid_until=str(row[6]),
            )
            for row in raw_postings[term]
        )
        entries.append((term, plist))
        for p in plist:
            if p.bay_id not in tombstones:
                seen_lens[p.bay_id] = p.bay_doc_len
    doc_cnt = len(seen_lens)
    avg_len = (sum(seen_lens.values()) / doc_cnt) if doc_cnt else 0.0
    frozen = tuple(entries)
    return CorridorSegment(
        epoch_id=epoch_id,
        corridor=corridor,
        postings_by_term=frozen,
        tombstones=tombstones,
        doc_count=doc_cnt,
        avg_doc_len=avg_len,
        segment_hash=compute_segment_hash(epoch_id, corridor, frozen, tombstones),
    )
