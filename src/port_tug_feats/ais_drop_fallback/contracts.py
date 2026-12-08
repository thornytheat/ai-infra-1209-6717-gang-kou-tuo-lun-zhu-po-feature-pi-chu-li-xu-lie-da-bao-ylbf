"""Data contracts for AIS dropout fallback routing and Helmholtz free-energy OOD checks."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


FALLBACK_TIERS: tuple[str, ...] = (
    "realtime_ais",
    "terminal_rolling_window",
    "harbor_sector_baseline",
)


@dataclass(frozen=True)
class AisFrameCandidate:
    """Sanitized AIS candidate evaluated for recency tier and OOD safety."""

    frame_id: str
    sector_id: str
    event_ts_utc: float
    lat: float
    lon: float
    sog_kn: float
    bollard_pull_kn: float
    vessel_draft_m: float
    tidal_velocity_kn: float
    draft_clearance_m: float
    wind_drift_kn: float
    tug_power_utilization: float
    sector_congestion_ratio: float
    class_logits: tuple[float, ...]


@dataclass(frozen=True)
class OodAssessment:
    """Result of temperature-calibrated Softmax and Helmholtz free-energy OOD check."""

    accepted: bool
    helmholtz_energy: float
    max_calibrated_prob: float
    calibrated_probs: tuple[str, ...]
    max_sector_zscore: float
    reasons: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "accepted": self.accepted,
            "helmholtz_energy": self.helmholtz_energy,
            "max_calibrated_prob": self.max_calibrated_prob,
            "calibrated_probs": list(self.calibrated_probs),
            "max_sector_zscore": self.max_sector_zscore,
            "reasons": list(self.reasons),
        }


@dataclass(frozen=True)
class FallbackResolution:
    """Resolved telemetry values with explicit fallback tier, OOD status, and diagnostics."""

    request_id: str
    sector_id: str
    fallback_tier: str
    config_hash: str
    bollard_pull_kn: float
    vessel_draft_m: float
    tidal_velocity_kn: float
    draft_clearance_m: float
    wind_drift_kn: float
    tug_power_utilization: float
    sector_congestion_ratio: float
    ood_rejected: bool
    ood_rejected_count: int
    ood_reasons: tuple[str, ...]
    helmholtz_energy: float
    calibrated_probs: tuple[str, ...]
    empty_pool_flag: bool
    cache_hit: bool = False
    source_frame_ids: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "sector_id": self.sector_id,
            "fallback_tier": self.fallback_tier,
            "config_hash": self.config_hash,
            "bollard_pull_kn": self.bollard_pull_kn,
            "vessel_draft_m": self.vessel_draft_m,
            "tidal_velocity_kn": self.tidal_velocity_kn,
            "draft_clearance_m": self.draft_clearance_m,
            "wind_drift_kn": self.wind_drift_kn,
            "tug_power_utilization": self.tug_power_utilization,
            "sector_congestion_ratio": self.sector_congestion_ratio,
            "ood_rejected": self.ood_rejected,
            "ood_rejected_count": self.ood_rejected_count,
            "ood_reasons": list(self.ood_reasons),
            "helmholtz_energy": self.helmholtz_energy,
            "calibrated_probs": list(self.calibrated_probs),
            "empty_pool_flag": self.empty_pool_flag,
            "cache_hit": self.cache_hit,
            "source_frame_ids": list(self.source_frame_ids),
        }
