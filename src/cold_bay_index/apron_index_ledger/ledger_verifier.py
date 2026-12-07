"""SQLite ledger persistence and cross-module invariant verification."""

from __future__ import annotations

import json
import uuid

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.cold_slot_searcher.service import ColdSlotSearcherService
from cold_bay_index.core.epoch_db import EpochDatabase, utc_stamp_now
from cold_bay_index.ghost_bay_sweeper.service import GhostBaySweeperService

from .contracts import InvariantAuditReport, LedgerRecord


class ApronLedgerVerifier:
    """Persists publish/rollback ledger entries and runs batch + ghost invariants."""

    def __init__(
        self,
        db: EpochDatabase,
        epoch_ring: ApronEpochRingService,
        searcher: ColdSlotSearcherService,
        sweeper: GhostBaySweeperService,
    ) -> None:
        self.db = db
        self.epoch_ring = epoch_ring
        self.searcher = searcher
        self.sweeper = sweeper

    def write_ledger(
        self,
        event_kind: str,
        epoch_id: int,
        ghost_count: int,
        parity_max_diff: float,
        summary: dict[str, object],
        ledger_id: str | None = None,
    ) -> LedgerRecord:
        """Insert a ledger verification record into index_ledger."""
        lid = ledger_id or f"ldg-{uuid.uuid4().hex[:12]}"
        stamp = utc_stamp_now()
        self.db.run_dml(
            "INSERT INTO index_ledger "
            "(ledger_id, event_kind, epoch_id, ghost_count, parity_max_diff, summary_json, recorded_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                lid,
                event_kind,
                epoch_id,
                ghost_count,
                parity_max_diff,
                json.dumps(summary, ensure_ascii=False),
                stamp,
            ),
        )
        return LedgerRecord(
            ledger_id=lid,
            event_kind=event_kind,
            epoch_id=epoch_id,
            ghost_count=ghost_count,
            parity_max_diff=parity_max_diff,
            summary=dict(summary),
            recorded_at=stamp,
        )

    def check_batch_parity(self) -> float:
        """Compare batch=1 unpadded scoring against dynamically padded batch=3 scoring."""
        probe_logits = [
            [4.2, 1.8, -0.5],
            [2.1, 3.9],
            [-500.0, 500.0, 498.5],
        ]
        single_outputs = [
            self.searcher.score_padded_batch([row], [[1] * len(row)])[0]
            for row in probe_logits
        ]
        width = max(len(r) for r in probe_logits)
        padded_logits = [r + [-9999.0] * (width - len(r)) for r in probe_logits]
        masks = [[1] * len(r) + [0] * (width - len(r)) for r in probe_logits]
        batched = self.searcher.score_padded_batch(padded_logits, masks)

        max_diff = 0.0
        for s_row, b_row in zip(single_outputs, batched):
            for idx, s_val in enumerate(s_row):
                max_diff = max(max_diff, abs(s_val - b_row[idx]))
            for pad_val in b_row[len(s_row):]:
                max_diff = max(max_diff, abs(pad_val))
        return max_diff

    def run_invariant_audit(self, as_of_utc: str | None = None) -> InvariantAuditReport:
        """Execute ghost bay check, batch=1 vs batch=N parity check, and cache digest check."""
        head = self.epoch_ring.get_head()
        sweep = self.sweeper.inspect_ghosts(as_of_utc=as_of_utc)
        max_diff = self.check_batch_parity()
        stale_row = self.db.query_one_tuple(
            "SELECT COUNT(*) FROM search_cache WHERE cache_digest != ?",
            (head.combined_digest,),
        )
        stale_count = int(stale_row[0]) if stale_row else 0

        zero_ghosts_ok = sweep.ghost_count == 0
        batch_ok = max_diff < 1e-6
        cache_ok = stale_count == 0
        overall = zero_ghosts_ok and batch_ok and cache_ok

        return InvariantAuditReport(
            epoch_id=head.head_epoch.epoch_id,
            ghost_count=sweep.ghost_count,
            zero_ghosts_ok=zero_ghosts_ok,
            batch_parity_max_diff=max_diff,
            batch_invariance_ok=batch_ok,
            stale_cache_rows=stale_count,
            cache_invalidation_ok=cache_ok,
            overall_passed=overall,
        )

    def fetch_recent_records(self, limit: int = 20) -> list[LedgerRecord]:
        """Return newest ledger entries from SQLite."""
        rows = self.db.query_tuples(
            "SELECT ledger_id, event_kind, epoch_id, ghost_count, parity_max_diff, summary_json, recorded_at "
            "FROM index_ledger ORDER BY rowid DESC LIMIT ?",
            (max(1, limit),),
        )
        return [
            LedgerRecord(
                ledger_id=str(r[0]),
                event_kind=str(r[1]),
                epoch_id=int(r[2]),
                ghost_count=int(r[3]),
                parity_max_diff=float(r[4]),
                summary=json.loads(str(r[5])),
                recorded_at=str(r[6]),
            )
            for r in rows
        ]
