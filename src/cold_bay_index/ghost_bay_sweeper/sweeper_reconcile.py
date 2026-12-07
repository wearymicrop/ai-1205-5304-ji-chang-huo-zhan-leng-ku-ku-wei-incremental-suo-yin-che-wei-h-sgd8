"""Ghost-bay detector, dual-epoch delta verifier, and automated segment reconciliation."""

from __future__ import annotations

from collections import defaultdict

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.chiller_fault_revoke.service import ChillerFaultRevokeService
from cold_bay_index.core.epoch_db import EpochDatabase, normalize_utc_ts, utc_stamp_now

from .contracts import CorridorGhostBreakdown, EpochDeltaDiff, GhostSweepReport


class GhostBaySweeperEngine:
    """Scans published corridor segments for revoked, expired, or unindexed bays."""

    def __init__(
        self,
        db: EpochDatabase,
        epoch_ring: ApronEpochRingService,
        revoker: ChillerFaultRevokeService,
    ) -> None:
        self.db = db
        self.epoch_ring = epoch_ring
        self.revoker = revoker

    def inspect_head(self, as_of_utc: str | None = None) -> GhostSweepReport:
        """Compare live postings in published head against bay_registry status & valid_until."""
        head = self.epoch_ring.get_head()
        epoch_id = head.head_epoch.epoch_id
        segments = self.epoch_ring.load_segments(epoch_id)

        indexed_by_corridor: dict[str, set[str]] = defaultdict(set)
        indexed_live: set[str] = set()
        for corr, seg in sorted(segments.items()):
            live_set = set(seg.live_bay_ids())
            indexed_by_corridor[corr].update(live_set)
            indexed_live.update(live_set)

        registry_rows = self.db.query_tuples(
            "SELECT bay_id, corridor, bay_status, valid_until FROM bay_registry ORDER BY bay_id"
        )
        probe_dt = normalize_utc_ts(as_of_utc or utc_stamp_now())
        registry_live: set[str] = set()
        registry_revoked: set[str] = set()
        registry_expired: set[str] = set()
        reg_live_by_corr: dict[str, set[str]] = defaultdict(set)
        reg_rev_by_corr: dict[str, set[str]] = defaultdict(set)
        reg_exp_by_corr: dict[str, set[str]] = defaultdict(set)

        for bay_id, corridor, status, valid_until in registry_rows:
            bid = str(bay_id)
            corr = str(corridor)
            if str(status) != "LIVE":
                registry_revoked.add(bid)
                reg_rev_by_corr[corr].add(bid)
                continue
            if normalize_utc_ts(str(valid_until)) <= probe_dt:
                registry_expired.add(bid)
                reg_exp_by_corr[corr].add(bid)
                continue
            registry_live.add(bid)
            reg_live_by_corr[corr].add(bid)

        all_corridors = sorted(
            set(indexed_by_corridor.keys())
            | set(reg_live_by_corr.keys())
            | set(reg_rev_by_corr.keys())
            | set(reg_exp_by_corr.keys())
        )
        breakdowns: list[CorridorGhostBreakdown] = []
        for corr in all_corridors:
            idx_set = indexed_by_corridor.get(corr, set())
            live_reg = reg_live_by_corr.get(corr, set())
            rev_ghosts = tuple(sorted(idx_set & reg_rev_by_corr.get(corr, set())))
            exp_ghosts = tuple(sorted(idx_set & reg_exp_by_corr.get(corr, set())))
            unindexed = tuple(sorted(live_reg - idx_set))
            breakdowns.append(
                CorridorGhostBreakdown(
                    corridor=corr,
                    indexed_live_count=len(idx_set),
                    registry_live_count=len(live_reg),
                    revoked_ghosts=rev_ghosts,
                    expired_ghosts=exp_ghosts,
                    unindexed_live_bays=unindexed,
                )
            )

        revoked_ghosts = sorted(indexed_live & registry_revoked)
        expired_ghosts = sorted(indexed_live & registry_expired)
        unindexed_live = sorted(registry_live - indexed_live)
        ghost_count = len(revoked_ghosts) + len(expired_ghosts)
        status = "CLEAN_ZERO_GHOSTS" if ghost_count == 0 else "GHOSTS_DETECTED"
        return GhostSweepReport(
            epoch_id=epoch_id,
            live_indexed_bays=tuple(sorted(indexed_live)),
            registry_live_bays=tuple(sorted(registry_live)),
            revoked_ghost_bays=tuple(revoked_ghosts),
            expired_ghost_bays=tuple(expired_ghosts),
            unindexed_live_bays=tuple(unindexed_live),
            corridor_breakdowns=tuple(breakdowns),
            ghost_count=ghost_count,
            repaired_epoch_id=None,
            status_code=status,
        )

    def sweep_and_reconcile(self, as_of_utc: str | None = None) -> GhostSweepReport:
        """Scan head epoch and emit a tombstoned repair epoch if any ghost bays exist."""
        initial = self.inspect_head(as_of_utc=as_of_utc)
        if initial.ghost_count == 0:
            return initial
        all_ghosts = sorted(set(initial.revoked_ghost_bays) | set(initial.expired_ghost_bays))
        voucher = self.revoker.revoke_bays(
            chiller_unit="SWEEPER-GC",
            fault_code="GHOST_BAY_SWEEP",
            revoked_bays=all_ghosts,
        )
        verified = self.inspect_head(as_of_utc=as_of_utc)
        return GhostSweepReport(
            epoch_id=verified.epoch_id,
            live_indexed_bays=verified.live_indexed_bays,
            registry_live_bays=verified.registry_live_bays,
            revoked_ghost_bays=verified.revoked_ghost_bays,
            expired_ghost_bays=verified.expired_ghost_bays,
            unindexed_live_bays=verified.unindexed_live_bays,
            corridor_breakdowns=verified.corridor_breakdowns,
            ghost_count=verified.ghost_count,
            repaired_epoch_id=voucher.target_epoch_id,
            status_code="REPAIRED_ZERO_GHOSTS" if verified.ghost_count == 0 else "REPAIR_INCOMPLETE",
        )

    def diff_epochs(self, base_epoch_id: int, target_epoch_id: int) -> EpochDeltaDiff:
        """Compute exact set difference of live bays and tombstones across two epochs."""
        base_segs = self.epoch_ring.load_segments(base_epoch_id)
        target_segs = self.epoch_ring.load_segments(target_epoch_id)
        base_live: set[str] = set()
        base_tombs: set[str] = set()
        for seg in base_segs.values():
            base_live.update(seg.live_bay_ids())
            base_tombs.update(seg.tombstones)
        target_live: set[str] = set()
        target_tombs: set[str] = set()
        for seg in target_segs.values():
            target_live.update(seg.live_bay_ids())
            target_tombs.update(seg.tombstones)
        return EpochDeltaDiff(
            base_epoch_id=base_epoch_id,
            target_epoch_id=target_epoch_id,
            added_bays=tuple(sorted(target_live - base_live)),
            removed_bays=tuple(sorted(base_live - target_live)),
            newly_tombstoned=tuple(sorted(target_tombs - base_tombs)),
        )
