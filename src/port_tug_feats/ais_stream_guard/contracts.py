"""Data contracts for point-in-time AIS telemetry filtering and lineage acyclicity."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


FUTURE_LABEL_FIELDS: tuple[str, ...] = (
    "berth_actual_duration_min",
    "actual_tug_hours",
    "post_berth_outcome",
    "pilot_completion_ts",
)


@dataclass(frozen=True)
class SanitizedAisFrame:
    """Validated and leakage-free AIS telemetry frame at or before request_ts."""

    frame_id: str
    vessel_imo: str
    tug_id: str
    sector_id: str
    event_ts_utc: float
    event_ts_iso: str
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
    stripped_labels: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "frame_id": self.frame_id,
            "vessel_imo": self.vessel_imo,
            "tug_id": self.tug_id,
            "sector_id": self.sector_id,
            "event_ts_utc": self.event_ts_utc,
            "event_ts": self.event_ts_iso,
            "lat": self.lat,
            "lon": self.lon,
            "sog_kn": self.sog_kn,
            "bollard_pull_kn": self.bollard_pull_kn,
            "vessel_draft_m": self.vessel_draft_m,
            "tidal_velocity_kn": self.tidal_velocity_kn,
            "draft_clearance_m": self.draft_clearance_m,
            "wind_drift_kn": self.wind_drift_kn,
            "tug_power_utilization": self.tug_power_utilization,
            "sector_congestion_ratio": self.sector_congestion_ratio,
            "class_logits": list(self.class_logits),
            "stripped_labels": list(self.stripped_labels),
        }


@dataclass(frozen=True)
class TelemetryGuardRequest:
    """Input envelope for filtering raw AIS telemetry frames at request_ts."""

    request_id: str
    vessel_imo: str
    sector_id: str
    request_ts: str
    raw_frames: list[dict[str, Any]]
    lineage_edges: dict[str, list[str]] | None = None


@dataclass(frozen=True)
class GuardAuditReport:
    """Result of point-in-time truncation and label stripping."""

    request_id: str
    request_ts_utc: float
    request_ts_iso: str
    accepted_frames: tuple[SanitizedAisFrame, ...]
    future_truncated_count: int
    future_truncated_ids: tuple[str, ...]
    stripped_label_count: int
    malformed_dropped_count: int
    malformed_reasons: tuple[str, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "request_ts_utc": self.request_ts_utc,
            "request_ts_iso": self.request_ts_iso,
            "accepted_count": len(self.accepted_frames),
            "future_truncated_count": self.future_truncated_count,
            "future_truncated_ids": list(self.future_truncated_ids),
            "stripped_label_count": self.stripped_label_count,
            "malformed_dropped_count": self.malformed_dropped_count,
            "malformed_reasons": list(self.malformed_reasons),
        }


@dataclass(frozen=True)
class LineageValidationResult:
    """Output of iterative Tarjan SCC lineage DAG verification."""

    acyclic: bool
    topological_order: tuple[str, ...] = field(default_factory=tuple)
    scc_count: int = 0
    cycle_path: tuple[str, ...] = field(default_factory=tuple)

    def to_dict(self) -> dict[str, Any]:
        return {
            "acyclic": self.acyclic,
            "topological_order": list(self.topological_order),
            "scc_count": self.scc_count,
            "cycle_path": list(self.cycle_path),
        }
