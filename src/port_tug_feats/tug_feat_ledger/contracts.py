"""Data contracts for feature ledger archival, audit queries, and atomic JSON exports."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class LedgerArchiveRecord:
    """Single archived berthing feature frame bound to an active config_hash."""

    ledger_id: int
    request_id: str
    vessel_imo: str
    sector_id: str
    schema_version: str
    config_hash: str
    fallback_tier: str
    ood_rejected: bool
    valid_mask: bool
    frame_payload: dict[str, Any]
    created_at_utc: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "ledger_id": self.ledger_id,
            "request_id": self.request_id,
            "vessel_imo": self.vessel_imo,
            "sector_id": self.sector_id,
            "schema_version": self.schema_version,
            "config_hash": self.config_hash,
            "fallback_tier": self.fallback_tier,
            "ood_rejected": self.ood_rejected,
            "valid_mask": self.valid_mask,
            "frame": self.frame_payload,
            "created_at_utc": self.created_at_utc,
        }


@dataclass(frozen=True)
class LedgerQueryFilter:
    """Filter parameters for querying archived feature ledger records."""

    config_hash: str | None = None
    only_active_epoch: bool = False
    fallback_tier: str | None = None
    limit: int = 100


@dataclass(frozen=True)
class LedgerSummaryReport:
    """Aggregated audit report across persisted berthing feature frames."""

    active_config_hash: str
    total_records: int
    valid_records: int
    ood_rejected_records: int
    tier_distribution: dict[str, int]
    cache_hit: bool
    records: tuple[LedgerArchiveRecord, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_config_hash": self.active_config_hash,
            "total_records": self.total_records,
            "valid_records": self.valid_records,
            "ood_rejected_records": self.ood_rejected_records,
            "tier_distribution": dict(self.tier_distribution),
            "cache_hit": self.cache_hit,
            "records": [rec.to_dict() for rec in self.records],
        }


@dataclass(frozen=True)
class LedgerExportResult:
    """Metadata returned after atomic JSON export of the audit ledger."""

    export_path: str
    exported_count: int
    active_config_hash: str
    storage_mode: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "export_path": self.export_path,
            "exported_count": self.exported_count,
            "active_config_hash": self.active_config_hash,
            "storage_mode": self.storage_mode,
        }
