"""Data contracts for Welford online hydro-meteorological normalization."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any


DEFAULT_WELFORD_EPS: float = 1e-8


@dataclass(frozen=True)
class HydroSample:
    """Single hydro-meteorological observation for tug berthing."""

    tidal_velocity_kn: float
    draft_clearance_m: float
    wind_drift_kn: float


@dataclass(frozen=True)
class WelfordAccumulatorSnapshot:
    """Immutable snapshot of single-pass Welford mean/M2/variance state."""

    metric_name: str
    count: int
    mean: float
    m2: float
    variance: float
    std: float
    eps: float
    status_code: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "metric_name": self.metric_name,
            "count": self.count,
            "mean": self.mean,
            "m2": self.m2,
            "variance": self.variance,
            "std": self.std,
            "eps": self.eps,
            "status_code": self.status_code,
        }


@dataclass(frozen=True)
class HydroMomentSummary:
    """Locked or fitted moments across all three hydro channels."""

    tidal_velocity_kn: WelfordAccumulatorSnapshot
    draft_clearance_m: WelfordAccumulatorSnapshot
    wind_drift_kn: WelfordAccumulatorSnapshot
    status_code: str
    sample_count: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "status_code": self.status_code,
            "sample_count": self.sample_count,
            "tidal_velocity_kn": self.tidal_velocity_kn.to_dict(),
            "draft_clearance_m": self.draft_clearance_m.to_dict(),
            "wind_drift_kn": self.wind_drift_kn.to_dict(),
        }


@dataclass(frozen=True)
class NormalizedHydroVector:
    """Normalized hydro channels paired with explicit pool diagnostics."""

    tidal_velocity_norm: float
    draft_clearance_norm: float
    wind_drift_norm: float
    moments_source: str
    status_code: str
    moments: HydroMomentSummary

    def to_dict(self) -> dict[str, Any]:
        return {
            "tidal_velocity_norm": self.tidal_velocity_norm,
            "draft_clearance_norm": self.draft_clearance_norm,
            "wind_drift_norm": self.wind_drift_norm,
            "moments_source": self.moments_source,
            "status_code": self.status_code,
            "moments": self.moments.to_dict(),
        }
