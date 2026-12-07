"""Service facade for apron index ledger persistence and invariant verification."""

from __future__ import annotations

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.cold_slot_searcher.service import ColdSlotSearcherService
from cold_bay_index.core.epoch_db import EpochDatabase
from cold_bay_index.ghost_bay_sweeper.service import GhostBaySweeperService

from .contracts import InvariantAuditReport, LedgerRecord
from .ledger_verifier import ApronLedgerVerifier


class ApronIndexLedgerService:
    """Service recording epoch snapshots, rollbacks, and running parity/ghost audits."""

    def __init__(
        self,
        db: EpochDatabase,
        epoch_ring: ApronEpochRingService,
        searcher: ColdSlotSearcherService,
        sweeper: GhostBaySweeperService,
    ) -> None:
        self._verifier = ApronLedgerVerifier(db, epoch_ring, searcher, sweeper)

    def record_event(
        self,
        event_kind: str,
        epoch_id: int,
        ghost_count: int,
        parity_max_diff: float,
        summary: dict[str, object],
        ledger_id: str | None = None,
    ) -> LedgerRecord:
        """Persist an apron index lifecycle record to SQLite."""
        return self._verifier.write_ledger(
            event_kind=event_kind,
            epoch_id=epoch_id,
            ghost_count=ghost_count,
            parity_max_diff=parity_max_diff,
            summary=summary,
            ledger_id=ledger_id,
        )

    def verify_and_record(
        self,
        event_kind: str = "INVARIANT_AUDIT",
        as_of_utc: str | None = None,
    ) -> tuple[InvariantAuditReport, LedgerRecord]:
        """Run full invariant verification and archive the audit outcome in SQLite."""
        report = self._verifier.run_invariant_audit(as_of_utc=as_of_utc)
        rec = self._verifier.write_ledger(
            event_kind=event_kind,
            epoch_id=report.epoch_id,
            ghost_count=report.ghost_count,
            parity_max_diff=report.batch_parity_max_diff,
            summary=report.to_dict(),
        )
        return report, rec

    def recent_records(self, limit: int = 20) -> list[LedgerRecord]:
        """List recent ledger verification records."""
        return self._verifier.fetch_recent_records(limit=limit)
