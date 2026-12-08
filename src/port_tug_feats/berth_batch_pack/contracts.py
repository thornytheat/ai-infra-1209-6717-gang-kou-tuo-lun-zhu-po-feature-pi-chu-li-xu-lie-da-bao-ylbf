"""Data contracts for batch-invariant berthing feature frame packing."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable


@dataclass(frozen=True)
class BerthingRequestSlot:
    """Single pilotage slot inside a batch (valid request or padded dummy slot)."""

    request_id: str
    vessel_imo: str
    sector_id: str
    request_ts: str
    source_schema: str = "v1"
    target_schema: str | None = None
    valid_mask: bool = True
    padding_values: tuple[float, ...] = ()


@dataclass(frozen=True)
class BerthingBatchRequest:
    """Batch envelope pairing pilotage slots with raw AIS telemetry stream."""

    slots: tuple[BerthingRequestSlot, ...]
    telemetry_frames: list[dict[str, Any]]
    lineage_edges: dict[str, list[str]] | None = None
    on_slot_built: Callable[[int, BerthingRequestSlot, "PackedFeatureFrame"], None] | None = None


@dataclass(frozen=True)
class PackedFeatureFrame:
    """Single packed feature frame ready for recommendation scoring and ledger archival."""

    request_id: str
    vessel_imo: str
    sector_id: str
    request_ts_iso: str
    valid_mask: bool
    schema_version: str
    config_hash: str
    fallback_tier: str
    feature_names: tuple[str, ...]
    feature_vector: tuple[float, ...]
    weighted_readiness_score: float
    ood_rejected: bool
    ood_reasons: tuple[str, ...]
    future_truncated_count: int
    stripped_label_count: int
    helmholtz_energy: float
    calibrated_probs: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "vessel_imo": self.vessel_imo,
            "sector_id": self.sector_id,
            "request_ts": self.request_ts_iso,
            "valid_mask": self.valid_mask,
            "schema_version": self.schema_version,
            "config_hash": self.config_hash,
            "fallback_tier": self.fallback_tier,
            "feature_names": list(self.feature_names),
            "feature_vector": list(self.feature_vector),
            "weighted_readiness_score": self.weighted_readiness_score,
            "ood_rejected": self.ood_rejected,
            "ood_reasons": list(self.ood_reasons),
            "future_truncated_count": self.future_truncated_count,
            "stripped_label_count": self.stripped_label_count,
            "helmholtz_energy": self.helmholtz_energy,
            "calibrated_probs": list(self.calibrated_probs),
        }


@dataclass(frozen=True)
class PackedBatchResult:
    """Packed batch output containing aligned masks, tiers, schema version, and diagnostics."""

    batch_status: str
    schema_version: str
    config_hash: str
    total_slots: int
    valid_count: int
    padded_count: int
    frames: tuple[PackedFeatureFrame, ...]
    valid_mask_vector: tuple[bool, ...]
    fallback_tiers: tuple[str, ...]
    tier_counts: dict[str, int] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_status": self.batch_status,
            "schema_version": self.schema_version,
            "config_hash": self.config_hash,
            "total_slots": self.total_slots,
            "valid_count": self.valid_count,
            "padded_count": self.padded_count,
            "valid_mask": list(self.valid_mask_vector),
            "fallback_tier": list(self.fallback_tiers),
            "tier_counts": dict(self.tier_counts),
            "frames": [frame.to_dict() for frame in self.frames],
        }
