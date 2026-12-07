"""Contracts for chiller thermal excursion alarms and revocation rollback vouchers."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any


@dataclass(frozen=True)
class ChillerTelemetryReading:
    """Single chiller telemetry sample tied to a cold-storage bay and thermal zone."""

    chiller_unit: str
    bay_id: str
    thermal_zone: str
    temp_c: float
    alarm_code: str
    sampled_utc: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize telemetry sample."""
        return asdict(self)


@dataclass(frozen=True)
class RevocationVoucher:
    """Signed voucher emitted when chiller faults trigger bay tombstoning or epoch rollback."""

    voucher_id: str
    fault_code: str
    chiller_unit: str
    from_epoch_id: int
    target_epoch_id: int
    rollback_mode: str
    revoked_bays: tuple[str, ...]
    tombstone_digest: str
    purged_cache_rows: int
    issued_at: str

    def to_dict(self) -> dict[str, Any]:
        """Serialize revocation voucher."""
        data = asdict(self)
        data["revoked_bays"] = list(self.revoked_bays)
        return data
