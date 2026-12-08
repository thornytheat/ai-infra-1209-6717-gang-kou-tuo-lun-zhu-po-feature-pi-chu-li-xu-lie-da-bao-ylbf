"""Data contracts for multi-generation tug feature schema adaptation."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


SUPPORTED_SCHEMAS: tuple[str, ...] = ("v1", "v2", "v3")


@dataclass(frozen=True)
class RawTugObservation:
    """Canonical physical + normalized inputs used for cross-generation feature bridging."""

    observation_id: str
    bollard_pull_kn: float
    vessel_draft_m: float
    tidal_velocity_kn: float
    draft_clearance_norm: float
    wind_drift_norm: float
    tug_power_utilization: float = 0.65
    sector_congestion_ratio: float = 0.50
    source_schema: str = "v1"


@dataclass(frozen=True)
class SchemaBridgeAudit:
    """Metadata recording schema compatibility path and exact weight conservation."""

    source_schema: str
    target_schema: str
    direction: str
    config_hash: str
    weight_sum_decimal: str
    cache_hit: bool


@dataclass(frozen=True)
class AdaptedFeatureVector:
    """Output vector conforming to target schema generation (v1, v2, or v3)."""

    observation_id: str
    schema_version: str
    feature_names: tuple[str, ...]
    values: tuple[float, ...]
    weighted_readiness_score: float
    audit: SchemaBridgeAudit
    diagnostics: dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "observation_id": self.observation_id,
            "schema_version": self.schema_version,
            "feature_names": list(self.feature_names),
            "values": list(self.values),
            "weighted_readiness_score": self.weighted_readiness_score,
            "config_hash": self.audit.config_hash,
            "direction": self.audit.direction,
            "weight_sum_decimal": self.audit.weight_sum_decimal,
            "cache_hit": self.audit.cache_hit,
        }
