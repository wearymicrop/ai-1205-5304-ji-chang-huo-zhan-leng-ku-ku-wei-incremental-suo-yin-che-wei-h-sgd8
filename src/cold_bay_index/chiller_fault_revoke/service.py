"""Service facade for chiller fault detection, revocation, and epoch rollback."""

from __future__ import annotations

from typing import Sequence

from cold_bay_index.apron_epoch_ring.service import ApronEpochRingService
from cold_bay_index.core.epoch_db import ApronPolicy, EpochDatabase
from cold_bay_index.thermal_inverted_seg.service import ThermalInvertedSegService

from .contracts import ChillerTelemetryReading, RevocationVoucher
from .fault_rollback import FaultRollbackExecutor, detect_faulty_bays


class ChillerFaultRevokeService:
    """Service monitoring chiller alarms and triggering tombstoned cutover or rollback."""

    def __init__(
        self,
        db: EpochDatabase,
        epoch_ring: ApronEpochRingService,
        seg_service: ThermalInvertedSegService,
        policy: ApronPolicy | None = None,
    ) -> None:
        self._db = db
        self._policy = policy or ApronPolicy()
        self._executor = FaultRollbackExecutor(db, epoch_ring, seg_service, self._policy)

    def evaluate_and_revoke(self, readings: Sequence[ChillerTelemetryReading]) -> list[RevocationVoucher]:
        """Evaluate chiller telemetry samples and emit revocation vouchers for faulted bays."""
        faults_by_chiller, fault_code = detect_faulty_bays(readings, self._policy)
        vouchers: list[RevocationVoucher] = []
        for chiller_unit, bays in sorted(faults_by_chiller.items()):
            voucher = self._executor.revoke_bays_delta_epoch(
                chiller_unit=chiller_unit,
                fault_code=fault_code,
                revoked_bays=bays,
            )
            vouchers.append(voucher)
        return vouchers

    def revoke_bays(
        self,
        chiller_unit: str,
        fault_code: str,
        revoked_bays: Sequence[str],
    ) -> RevocationVoucher:
        """Directly revoke specific faulted bays by cutting a tombstoned delta epoch."""
        return self._executor.revoke_bays_delta_epoch(chiller_unit, fault_code, revoked_bays)

    def rollback_epoch(
        self,
        chiller_unit: str,
        fault_code: str,
        target_epoch_id: int,
        revoked_bays: Sequence[str] = (),
    ) -> RevocationVoucher:
        """Roll back published head pointer to target_epoch_id and invalidate search cache."""
        return self._executor.rollback_to_prior_healthy_epoch(
            chiller_unit=chiller_unit,
            fault_code=fault_code,
            target_epoch_id=target_epoch_id,
            revoked_bays=revoked_bays,
        )

    def list_vouchers(self) -> list[dict[str, object]]:
        """List recorded revocation vouchers from SQLite."""
        rows = self._db.query_tuples(
            "SELECT voucher_id, fault_code, chiller_unit, from_epoch_id, target_epoch_id, "
            "revoked_bays_json, tombstone_digest, issued_at FROM revocation_vouchers ORDER BY rowid DESC"
        )
        return [
            {
                "voucher_id": str(r[0]),
                "fault_code": str(r[1]),
                "chiller_unit": str(r[2]),
                "from_epoch_id": int(r[3]),
                "target_epoch_id": int(r[4]),
                "revoked_bays_json": str(r[5]),
                "tombstone_digest": str(r[6]),
                "issued_at": str(r[7]),
            }
            for r in rows
        ]
