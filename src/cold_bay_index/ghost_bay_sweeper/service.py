"""Service facade for ghost-bay inspection, dual-epoch diffing, and reconciliation."""

from __future__ import annotations

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.chiller_fault_revoke.service import ChillerFaultRevokeService
from cold_bay_index.core.epoch_db import EpochDatabase

from .contracts import EpochDeltaDiff, GhostSweepReport
from .sweeper_reconcile import GhostBaySweeperEngine


class GhostBaySweeperService:
    """Service scanning and reconciling ghost bays across published apron index segments."""

    def __init__(
        self,
        db: EpochDatabase,
        epoch_ring: ApronEpochRingService,
        revoker: ChillerFaultRevokeService,
    ) -> None:
        self._engine = GhostBaySweeperEngine(db, epoch_ring, revoker)

    def inspect_ghosts(self, as_of_utc: str | None = None) -> GhostSweepReport:
        """Audit published segments for any revoked or expired ghost bays."""
        return self._engine.inspect_head(as_of_utc=as_of_utc)

    def sweep_ghosts(self, as_of_utc: str | None = None) -> GhostSweepReport:
        """Sweep detected ghost bays via tombstoned cutover and verify zero ghosts remain."""
        return self._engine.sweep_and_reconcile(as_of_utc=as_of_utc)

    def compare_epochs(self, base_epoch_id: int, target_epoch_id: int) -> EpochDeltaDiff:
        """Compare live bays and tombstones across two epochs."""
        return self._engine.diff_epochs(base_epoch_id, target_epoch_id)

    def assert_zero_ghosts(self, as_of_utc: str | None = None) -> bool:
        """Return True iff the published head contains zero revoked or expired ghost bays."""
        report = self._engine.inspect_head(as_of_utc=as_of_utc)
        return report.ghost_count == 0
