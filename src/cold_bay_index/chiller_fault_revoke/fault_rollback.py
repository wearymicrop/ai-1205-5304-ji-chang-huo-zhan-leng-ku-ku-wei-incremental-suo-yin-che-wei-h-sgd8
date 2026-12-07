"""Thermal excursion detector, tombstoning rollback workflow, and digest cache purger."""

from __future__ import annotations

import json
import uuid
from collections import defaultdict
from typing import Sequence

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.core.epoch_db import (
    ApronFault,
    ApronPolicy,
    EpochDatabase,
    hash_canonical_json,
    utc_stamp_now,
)
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService

from .contracts import ChillerTelemetryReading, RevocationVoucher


def detect_faulty_bays(
    readings: Sequence[ChillerTelemetryReading],
    policy: ApronPolicy,
) -> tuple[dict[str, list[str]], str]:
    """Identify bays with critical compressor alarms or sustained thermal excursions."""
    by_bay: dict[str, list[ChillerTelemetryReading]] = defaultdict(list)
    for item in sorted(readings, key=lambda r: (r.bay_id, r.sampled_utc)):
        by_bay[item.bay_id].append(item)

    faults_by_chiller: dict[str, list[str]] = defaultdict(list)
    primary_fault_code = "NONE"

    for bay_id, samples in sorted(by_bay.items()):
        consecutive_excursions = 0
        tripped = False
        chiller_name = samples[-1].chiller_unit if samples else "CHILLER-0"
        for sample in samples:
            if sample.alarm_code and sample.alarm_code != "OK":
                tripped = True
                primary_fault_code = sample.alarm_code
                break
            bounds = policy.bounds_for_zone(sample.thermal_zone)
            if bounds is not None:
                low_c, high_c = bounds
                if sample.temp_c < low_c or sample.temp_c > high_c:
                    consecutive_excursions += 1
                    if consecutive_excursions >= policy.excursion_limit_consecutive:
                        tripped = True
                        primary_fault_code = f"THERMAL_EXCURSION_{sample.thermal_zone}"
                        break
                else:
                    consecutive_excursions = 0
        if tripped:
            faults_by_chiller[chiller_name].append(bay_id)

    return dict(faults_by_chiller), primary_fault_code


class FaultRollbackExecutor:
    """Executes atomic bay revocation + tombstoned epoch cutover or full epoch rollback."""

    def __init__(
        self,
        db: EpochDatabase,
        epoch_ring: ApronEpochRingService,
        seg_service: ThermalInvertedSegService,
        policy: ApronPolicy | None = None,
    ) -> None:
        self.db = db
        self.epoch_ring = epoch_ring
        self.seg_service = seg_service
        self.policy = policy or ApronPolicy()

    def purge_stale_search_cache(self, active_cache_digest: str) -> int:
        """Invalidate cached query responses whose cache_digest does not match active head."""
        return self.db.run_dml(
            "DELETE FROM search_cache WHERE cache_digest != ?",
            (active_cache_digest,),
        )

    def revoke_bays_delta_epoch(
        self,
        chiller_unit: str,
        fault_code: str,
        revoked_bays: Sequence[str],
    ) -> RevocationVoucher:
        """Publish a tombstoned delta epoch stripping faulted bays and update bay_registry."""
        if not revoked_bays:
            raise ApronFault("NO_FAULTY_BAYS", "Cannot issue revocation voucher for empty bay list")

        head = self.epoch_ring.get_head()
        from_slot = head.head_epoch
        current_segs = self.epoch_ring.load_segments(from_slot.epoch_id)
        next_id = from_slot.epoch_id + 1
        while self.db.query_one_tuple("SELECT 1 FROM epoch_ring WHERE epoch_id = ?", (next_id,)) is not None:
            next_id += 1

        revoked_set = frozenset(revoked_bays)
        updated_segs = {
            corr: self.seg_service.tombstone_segment(seg, next_id, revoked_set)
            for corr, seg in sorted(current_segs.items())
        }
        merged_tombs: set[str] = set(revoked_set)
        for seg in updated_segs.values():
            merged_tombs.update(seg.tombstones)

        staged = self.epoch_ring.stage_epoch(
            active_from=from_slot.active_from,
            active_to=from_slot.active_to,
            segments=updated_segs,
            documents=(),
            tombstones=frozenset(merged_tombs),
            epoch_id=next_id,
            parent_epoch_id=from_slot.epoch_id,
        )
        # Transition old head to ROLLED_BACK and publish tombstoned delta epoch
        self.epoch_ring.rollback_to_epoch(
            target_epoch_id=staged.epoch_id,
            expected_lock_version=staged.lock_version,
            faulty_epoch_id=from_slot.epoch_id,
        )
        new_head = self.epoch_ring.get_head()
        purged = self.purge_stale_search_cache(new_head.combined_digest)
        voucher = self._persist_voucher(
            fault_code=fault_code,
            chiller_unit=chiller_unit,
            from_epoch_id=from_slot.epoch_id,
            target_epoch_id=new_head.head_epoch.epoch_id,
            rollback_mode="TOMBSTONE_DELTA_CUTOVER",
            revoked_bays=tuple(sorted(revoked_set)),
            tombstone_digest=hash_canonical_json(sorted(merged_tombs)),
            purged_cache_rows=purged,
        )
        return voucher

    def rollback_to_prior_healthy_epoch(
        self,
        chiller_unit: str,
        fault_code: str,
        target_epoch_id: int,
        revoked_bays: Sequence[str] = (),
    ) -> RevocationVoucher:
        """Roll back published head directly to an earlier healthy epoch and invalidate cache."""
        head = self.epoch_ring.get_head()
        from_slot = head.head_epoch
        target_slot = self.epoch_ring.load_epoch(target_epoch_id)
        if target_slot.epoch_id == from_slot.epoch_id:
            raise ApronFault("INVALID_ROLLBACK_TARGET", "Cannot roll back an epoch onto itself")

        self.epoch_ring.rollback_to_epoch(
            target_epoch_id=target_slot.epoch_id,
            expected_lock_version=target_slot.lock_version,
            faulty_epoch_id=from_slot.epoch_id,
        )
        for bay_id in revoked_bays:
            self.db.run_dml(
                "UPDATE bay_registry SET bay_status = 'REVOKED', last_epoch_id = ? WHERE bay_id = ?",
                (target_slot.epoch_id, bay_id),
            )
        new_head = self.epoch_ring.get_head()
        purged = self.purge_stale_search_cache(new_head.combined_digest)
        return self._persist_voucher(
            fault_code=fault_code,
            chiller_unit=chiller_unit,
            from_epoch_id=from_slot.epoch_id,
            target_epoch_id=target_slot.epoch_id,
            rollback_mode="EPOCH_POINTER_REVERT",
            revoked_bays=tuple(sorted(revoked_bays)),
            tombstone_digest=new_head.head_epoch.tombstone_digest,
            purged_cache_rows=purged,
        )

    def _persist_voucher(
        self,
        fault_code: str,
        chiller_unit: str,
        from_epoch_id: int,
        target_epoch_id: int,
        rollback_mode: str,
        revoked_bays: tuple[str, ...],
        tombstone_digest: str,
        purged_cache_rows: int,
    ) -> RevocationVoucher:
        voucher_id = f"rv-{uuid.uuid4().hex[:12]}"
        issued_at = utc_stamp_now()
        self.db.run_dml(
            "INSERT INTO revocation_vouchers "
            "(voucher_id, fault_code, chiller_unit, from_epoch_id, target_epoch_id, "
            "revoked_bays_json, tombstone_digest, issued_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                voucher_id,
                fault_code,
                chiller_unit,
                from_epoch_id,
                target_epoch_id,
                json.dumps(list(revoked_bays), ensure_ascii=False),
                tombstone_digest,
                issued_at,
            ),
        )
        return RevocationVoucher(
            voucher_id=voucher_id,
            fault_code=fault_code,
            chiller_unit=chiller_unit,
            from_epoch_id=from_epoch_id,
            target_epoch_id=target_epoch_id,
            rollback_mode=rollback_mode,
            revoked_bays=revoked_bays,
            tombstone_digest=tombstone_digest,
            purged_cache_rows=purged_cache_rows,
            issued_at=issued_at,
        )
