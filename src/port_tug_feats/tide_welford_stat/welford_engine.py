"""Numerical single-pass Welford variance accumulator with zero-variance & offset safety."""

from __future__ import annotations

import math
from typing import Iterable

from port_tug_feats.core.tug_wal_store import InvalidPayloadError
from port_tug_feats.tide_welford_stat.contracts import (
    DEFAULT_WELFORD_EPS,
    HydroMomentSummary,
    HydroSample,
    NormalizedHydroVector,
    WelfordAccumulatorSnapshot,
)


class WelfordChannelAccumulator:
    """Single-pass Welford online estimator resistant to catastrophic cancellation."""

    def __init__(self, metric_name: str, *, eps: float = DEFAULT_WELFORD_EPS) -> None:
        if eps <= 0.0 or not math.isfinite(eps):
            raise InvalidPayloadError("Welford eps must be strictly positive and finite.", details={"eps": eps})
        self.metric_name = metric_name
        self.eps = float(eps)
        self.count = 0
        self.mean = 0.0
        self.m2 = 0.0

    def update(self, value: float) -> None:
        num = float(value)
        if not math.isfinite(num):
            raise InvalidPayloadError(
                f"Non-finite value for Welford channel '{self.metric_name}'.",
                details={"metric_name": self.metric_name, "value": str(value)},
            )
        self.count += 1
        delta = num - self.mean
        self.mean += delta / self.count
        delta2 = num - self.mean
        self.m2 += delta * delta2

    def update_many(self, values: Iterable[float]) -> None:
        for val in values:
            self.update(val)

    def merge(self, other: "WelfordChannelAccumulator") -> "WelfordChannelAccumulator":
        merged = WelfordChannelAccumulator(self.metric_name, eps=self.eps)
        if self.count == 0 and other.count == 0:
            return merged
        if self.count == 0:
            merged.count, merged.mean, merged.m2 = other.count, other.mean, other.m2
            return merged
        if other.count == 0:
            merged.count, merged.mean, merged.m2 = self.count, self.mean, self.m2
            return merged
        total = self.count + other.count
        delta = other.mean - self.mean
        merged.count = total
        merged.mean = self.mean + delta * (other.count / total)
        merged.m2 = self.m2 + other.m2 + (delta * delta) * (self.count * other.count / total)
        return merged

    def snapshot(self) -> WelfordAccumulatorSnapshot:
        if self.count == 0:
            return WelfordAccumulatorSnapshot(
                metric_name=self.metric_name,
                count=0,
                mean=0.0,
                m2=0.0,
                variance=0.0,
                std=math.sqrt(self.eps),
                eps=self.eps,
                status_code="EMPTY_TELEMETRY_POOL",
            )
        variance = max(0.0, self.m2 / self.count)
        std = math.sqrt(variance + self.eps)
        if self.count == 1:
            status = "SINGLETON_POOL"
        elif variance == 0.0:
            status = "ZERO_VARIANCE_CLAMPED"
        else:
            status = "OK"
        return WelfordAccumulatorSnapshot(
            metric_name=self.metric_name,
            count=self.count,
            mean=self.mean,
            m2=self.m2,
            variance=variance,
            std=std,
            eps=self.eps,
            status_code=status,
        )

    def normalize_scalar(self, value: float) -> float:
        snap = self.snapshot()
        return (float(value) - snap.mean) / snap.std


def summary_from_reference(
    reference_moments: dict[str, dict[str, float]],
    *,
    eps: float = DEFAULT_WELFORD_EPS,
) -> HydroMomentSummary:
    """Build immutable HydroMomentSummary from locked baseline reference moments."""
    snaps: dict[str, WelfordAccumulatorSnapshot] = {}
    for key in ("tidal_velocity_kn", "draft_clearance_m", "wind_drift_kn"):
        entry = reference_moments.get(key) or {}
        mean = float(entry.get("mean", 0.0))
        variance = max(0.0, float(entry.get("variance", 0.0)))
        count = int(entry.get("count", 0))
        if not math.isfinite(mean) or not math.isfinite(variance):
            raise InvalidPayloadError(f"Non-finite reference moment for '{key}'.")
        std = math.sqrt(variance + eps)
        status = "EMPTY_TELEMETRY_POOL" if count <= 0 else ("ZERO_VARIANCE_CLAMPED" if variance == 0.0 else "OK")
        snaps[key] = WelfordAccumulatorSnapshot(
            metric_name=key,
            count=count,
            mean=mean,
            m2=variance * max(count, 0),
            variance=variance,
            std=std,
            eps=eps,
            status_code=status,
        )
    min_count = min(s.count for s in snaps.values())
    overall_status = "EMPTY_TELEMETRY_POOL" if min_count <= 0 else "OK"
    return HydroMomentSummary(
        tidal_velocity_kn=snaps["tidal_velocity_kn"],
        draft_clearance_m=snaps["draft_clearance_m"],
        wind_drift_kn=snaps["wind_drift_kn"],
        status_code=overall_status,
        sample_count=min_count,
    )


def fit_hydro_moments(
    samples: Iterable[HydroSample],
    *,
    eps: float = DEFAULT_WELFORD_EPS,
) -> HydroMomentSummary:
    """Fit single-pass Welford moments across tidal velocity, draft clearance, and wind drift."""
    tide_acc = WelfordChannelAccumulator("tidal_velocity_kn", eps=eps)
    draft_acc = WelfordChannelAccumulator("draft_clearance_m", eps=eps)
    wind_acc = WelfordChannelAccumulator("wind_drift_kn", eps=eps)

    count = 0
    for sample in samples:
        tide_acc.update(sample.tidal_velocity_kn)
        draft_acc.update(sample.draft_clearance_m)
        wind_acc.update(sample.wind_drift_kn)
        count += 1

    tide_snap = tide_acc.snapshot()
    draft_snap = draft_acc.snapshot()
    wind_snap = wind_acc.snapshot()

    if count == 0:
        overall_status = "EMPTY_TELEMETRY_POOL"
    elif count == 1:
        overall_status = "SINGLETON_POOL"
    elif any(s.status_code == "ZERO_VARIANCE_CLAMPED" for s in (tide_snap, draft_snap, wind_snap)):
        overall_status = "ZERO_VARIANCE_CLAMPED"
    else:
        overall_status = "OK"

    return HydroMomentSummary(
        tidal_velocity_kn=tide_snap,
        draft_clearance_m=draft_snap,
        wind_drift_kn=wind_snap,
        status_code=overall_status,
        sample_count=count,
    )


def normalize_with_moments(
    target: HydroSample,
    moments: HydroMomentSummary,
    *,
    moments_source: str,
) -> NormalizedHydroVector:
    """Normalize a single HydroSample strictly using provided Welford moments."""
    tide_norm = (float(target.tidal_velocity_kn) - moments.tidal_velocity_kn.mean) / moments.tidal_velocity_kn.std
    draft_norm = (float(target.draft_clearance_m) - moments.draft_clearance_m.mean) / moments.draft_clearance_m.std
    wind_norm = (float(target.wind_drift_kn) - moments.wind_drift_kn.mean) / moments.wind_drift_kn.std
    return NormalizedHydroVector(
        tidal_velocity_norm=round(tide_norm, 12),
        draft_clearance_norm=round(draft_norm, 12),
        wind_drift_norm=round(wind_norm, 12),
        moments_source=moments_source,
        status_code=moments.status_code,
        moments=moments,
    )
