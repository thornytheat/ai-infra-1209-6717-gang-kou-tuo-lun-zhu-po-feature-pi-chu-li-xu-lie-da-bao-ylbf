"""Public service facade for Welford tidal and draft clearance statistics."""

from __future__ import annotations

from typing import Iterable

from port_tug_feats.tide_welford_stat.contracts import (
    DEFAULT_WELFORD_EPS,
    HydroMomentSummary,
    HydroSample,
    NormalizedHydroVector,
    WelfordAccumulatorSnapshot,
)
from port_tug_feats.tide_welford_stat.welford_engine import (
    WelfordChannelAccumulator,
    fit_hydro_moments,
    normalize_with_moments,
    summary_from_reference,
)


class TideWelfordService:
    """Service providing offset-safe single-pass Welford statistics and normalization."""

    def __init__(
        self,
        reference_moments: dict[str, dict[str, float]] | None = None,
        *,
        eps: float = DEFAULT_WELFORD_EPS,
    ) -> None:
        self._eps = float(eps)
        self._reference_moments = reference_moments or {
            "tidal_velocity_kn": {"mean": 1.85, "variance": 0.92, "count": 480},
            "draft_clearance_m": {"mean": 2.40, "variance": 0.64, "count": 480},
            "wind_drift_kn": {"mean": 0.72, "variance": 0.36, "count": 480},
        }
        # Locked harbor reference moments are immutable configuration; build the
        # normalized summary once instead of reconstructing snapshots per frame.
        self._locked_summary: HydroMomentSummary | None = None

    def summarize_scalar_stream(self, metric_name: str, values: Iterable[float]) -> WelfordAccumulatorSnapshot:
        acc = WelfordChannelAccumulator(metric_name, eps=self._eps)
        acc.update_many(values)
        return acc.snapshot()

    def fit_moments(self, samples: Iterable[HydroSample]) -> HydroMomentSummary:
        return fit_hydro_moments(samples, eps=self._eps)

    def locked_reference_summary(self) -> HydroMomentSummary:
        if self._locked_summary is None:
            self._locked_summary = summary_from_reference(self._reference_moments, eps=self._eps)
        return self._locked_summary

    def normalize_sample(
        self,
        sample: HydroSample,
        *,
        stream_samples: Iterable[HydroSample] | None = None,
        use_locked_reference: bool = True,
    ) -> NormalizedHydroVector:
        if use_locked_reference or stream_samples is None:
            moments = self.locked_reference_summary()
            return normalize_with_moments(sample, moments, moments_source="locked_harbor_reference")

        fitted = self.fit_moments(stream_samples)
        if fitted.status_code == "EMPTY_TELEMETRY_POOL":
            fallback = self.locked_reference_summary()
            return normalize_with_moments(sample, fallback, moments_source="empty_pool_reference_fallback")
        return normalize_with_moments(sample, fitted, moments_source="stream_welford")
