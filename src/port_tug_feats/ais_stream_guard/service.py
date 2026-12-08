"""Public service facade for AIS stream temporal leakage guard and DAG validation."""

from __future__ import annotations

from typing import Any, Iterable

from port_tug_feats.ais_stream_guard.contracts import (
    GuardAuditReport,
    LineageValidationResult,
    TelemetryGuardRequest,
)
from port_tug_feats.ais_stream_guard.leakage_guard import (
    TelemetryFrameIndex,
    build_telemetry_index,
    guard_report_from_index,
    in_half_open_window,
    parse_utc_epoch,
    sanitize_telemetry_stream,
    validate_lineage_dag_iterative,
)


class AisStreamGuardService:
    """Service orchestrating point-in-time AIS truncation and lineage DAG checks."""

    def __init__(self, default_lineage_edges: dict[str, list[str]] | None = None) -> None:
        self._default_lineage_edges = default_lineage_edges or {}

    @property
    def default_lineage_edges(self) -> dict[str, list[str]]:
        return self._default_lineage_edges

    def lineage_edges_for_batch(self, lineage_edges: dict[str, list[str]] | None) -> dict[str, list[str]]:
        """Return the lineage graph that every slot of a batch must validate against."""
        return lineage_edges if lineage_edges is not None else self._default_lineage_edges

    def validate_batch_lineage(self, lineage_edges: dict[str, list[str]] | None) -> LineageValidationResult | None:
        """Validate a batch lineage graph exactly once; return None when no rules apply."""
        edges = self.lineage_edges_for_batch(lineage_edges)
        if edges:
            return self.validate_lineage(edges)
        return None

    def build_telemetry_index(self, raw_frames: list[dict[str, Any]]) -> TelemetryFrameIndex:
        """Parse a shared raw stream once for an entire batch."""
        return build_telemetry_index(raw_frames)

    def filter_telemetry_with_index(
        self,
        request: TelemetryGuardRequest,
        index: TelemetryFrameIndex,
        *,
        filter_by_vessel: bool = True,
    ) -> GuardAuditReport:
        """Produce the per-slot guard report from a batch-shared parsed index."""
        vessel_filter = request.vessel_imo if filter_by_vessel else None
        return guard_report_from_index(
            index,
            request_id=request.request_id,
            request_ts=request.request_ts,
            vessel_imo_filter=vessel_filter,
        )

    def filter_telemetry(
        self,
        request: TelemetryGuardRequest,
        *,
        filter_by_vessel: bool = True,
    ) -> GuardAuditReport:
        if request.lineage_edges is not None:
            self.validate_lineage(request.lineage_edges)
        elif self._default_lineage_edges:
            self.validate_lineage(self._default_lineage_edges)
        vessel_filter = request.vessel_imo if filter_by_vessel else None
        return sanitize_telemetry_stream(
            request_id=request.request_id,
            request_ts=request.request_ts,
            raw_frames=request.raw_frames,
            vessel_imo_filter=vessel_filter,
        )

    def validate_lineage(self, edges: dict[str, list[str]]) -> LineageValidationResult:
        return validate_lineage_dag_iterative(edges)

    def normalize_timestamp(self, ts_value: str | int | float) -> tuple[float, str]:
        return parse_utc_epoch(ts_value)

    def count_in_half_open_windows(
        self,
        timestamps: Iterable[str | int | float],
        windows: list[tuple[str | int | float, str | int | float]],
    ) -> list[dict[str, Any]]:
        """Partition timestamps across adjacent half-open intervals [start, end) without double count."""
        parsed_ts = [parse_utc_epoch(t)[0] for t in timestamps]
        results: list[dict[str, Any]] = []
        for idx, (raw_start, raw_end) in enumerate(windows):
            start_utc, start_iso = parse_utc_epoch(raw_start)
            end_utc, end_iso = parse_utc_epoch(raw_end)
            count = sum(1 for ts in parsed_ts if in_half_open_window(ts, start_utc, end_utc))
            results.append(
                {
                    "window_index": idx,
                    "start_iso": start_iso,
                    "end_iso": end_iso,
                    "count": count,
                }
            )
        return results
