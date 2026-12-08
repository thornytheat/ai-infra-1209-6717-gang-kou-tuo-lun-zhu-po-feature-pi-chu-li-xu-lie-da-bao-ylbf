"""Point-in-time temporal truncation, half-open window checks, and iterative Tarjan SCC."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import math
from typing import Any, Iterable

from port_tug_feats.ais_stream_guard.contracts import (
    FUTURE_LABEL_FIELDS,
    GuardAuditReport,
    LineageValidationResult,
    SanitizedAisFrame,
)
from port_tug_feats.core.tug_wal_store import InvalidPayloadError, LineageCycleError


def parse_utc_epoch(ts_value: str | int | float) -> tuple[float, str]:
    """Normalize ISO-8601 timestamp (Z or explicit offset) or epoch seconds to UTC."""
    if isinstance(ts_value, (int, float)) and not isinstance(ts_value, bool):
        if not math.isfinite(float(ts_value)):
            raise InvalidPayloadError("Timestamp epoch must be finite.", details={"value": str(ts_value)})
        dt = datetime.fromtimestamp(float(ts_value), tz=timezone.utc)
        return dt.timestamp(), dt.strftime("%Y-%m-%dT%H:%M:%SZ")

    if not isinstance(ts_value, str) or not ts_value.strip():
        raise InvalidPayloadError("Timestamp string cannot be empty.", details={"value": ts_value})

    raw = ts_value.strip()
    if raw.endswith("Z"):
        raw = raw[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(raw)
    except ValueError as exc:
        raise InvalidPayloadError(f"Malformed ISO-8601 timestamp: '{ts_value}'", details={"value": ts_value}) from exc

    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    else:
        dt = dt.astimezone(timezone.utc)
    return dt.timestamp(), dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def in_half_open_window(ts_utc: float, start_utc: float, end_utc: float) -> bool:
    """Return True if ts_utc lies strictly within half-open interval [start_utc, end_utc)."""
    if end_utc < start_utc:
        raise InvalidPayloadError(
            "Half-open window end cannot precede start.",
            details={"start_utc": start_utc, "end_utc": end_utc},
        )
    return start_utc <= ts_utc < end_utc


def _finite_float(raw: dict[str, Any], key: str, default: float | None = None) -> float:
    val = raw.get(key, default)
    if val is None or isinstance(val, bool):
        raise ValueError(f"Missing or invalid numeric field '{key}'")
    num = float(val)
    if not math.isfinite(num):
        raise ValueError(f"Non-finite numeric field '{key}'")
    return num


def _parse_logits(raw_logits: Any) -> tuple[float, ...]:
    if raw_logits is None:
        return (1.5, 0.8, 0.1, -0.4)
    if not isinstance(raw_logits, (list, tuple)) or not raw_logits:
        raise ValueError("class_logits must be a non-empty list")
    parsed: list[float] = []
    for item in raw_logits:
        if isinstance(item, bool):
            raise ValueError("class_logits cannot contain booleans")
        num = float(item)
        if not math.isfinite(num):
            raise ValueError("class_logits contains non-finite value")
        parsed.append(num)
    return tuple(parsed)


def sanitize_telemetry_stream(
    request_id: str,
    request_ts: str | int | float,
    raw_frames: Iterable[dict[str, Any]],
    *,
    vessel_imo_filter: str | None = None,
) -> GuardAuditReport:
    """Strictly truncate AIS frames with event_ts > request_ts and strip future labels."""
    req_utc, req_iso = parse_utc_epoch(request_ts)
    accepted: list[SanitizedAisFrame] = []
    future_ids: list[str] = []
    malformed_reasons: list[str] = []
    stripped_label_count = 0

    for idx, frame in enumerate(raw_frames):
        if not isinstance(frame, dict):
            malformed_reasons.append(f"row[{idx}]:not_dict")
            continue
        frame_id = str(frame.get("frame_id") or f"UNNAMED-{idx}")
        vessel_imo = str(frame.get("vessel_imo") or "").strip()
        if vessel_imo_filter and vessel_imo and vessel_imo != vessel_imo_filter:
            continue
        try:
            ev_utc, ev_iso = parse_utc_epoch(frame.get("event_ts", ""))
        except InvalidPayloadError:
            malformed_reasons.append(f"{frame_id}:bad_event_ts")
            continue

        if ev_utc > req_utc:
            future_ids.append(frame_id)
            continue

        stripped: list[str] = []
        for label_key in FUTURE_LABEL_FIELDS:
            if label_key in frame and frame[label_key] is not None:
                stripped.append(label_key)
                stripped_label_count += 1

        try:
            sanitized = SanitizedAisFrame(
                frame_id=frame_id,
                vessel_imo=vessel_imo or (vessel_imo_filter or "UNKNOWN_IMO"),
                tug_id=str(frame.get("tug_id") or "UNASSIGNED_TUG"),
                sector_id=str(frame.get("sector_id") or "DEFAULT_HARBOR_SECTOR"),
                event_ts_utc=ev_utc,
                event_ts_iso=ev_iso,
                lat=_finite_float(frame, "lat"),
                lon=_finite_float(frame, "lon"),
                sog_kn=_finite_float(frame, "sog_kn", 0.0),
                bollard_pull_kn=_finite_float(frame, "bollard_pull_kn"),
                vessel_draft_m=_finite_float(frame, "vessel_draft_m"),
                tidal_velocity_kn=_finite_float(frame, "tidal_velocity_kn"),
                draft_clearance_m=_finite_float(frame, "draft_clearance_m"),
                wind_drift_kn=_finite_float(frame, "wind_drift_kn"),
                tug_power_utilization=_finite_float(frame, "tug_power_utilization", 0.65),
                sector_congestion_ratio=_finite_float(frame, "sector_congestion_ratio", 0.50),
                class_logits=_parse_logits(frame.get("class_logits")),
                stripped_labels=tuple(stripped),
            )
            accepted.append(sanitized)
        except (TypeError, ValueError) as exc:
            malformed_reasons.append(f"{frame_id}:{exc}")

    accepted.sort(key=lambda item: (item.event_ts_utc, item.frame_id))
    return GuardAuditReport(
        request_id=request_id,
        request_ts_utc=req_utc,
        request_ts_iso=req_iso,
        accepted_frames=tuple(accepted),
        future_truncated_count=len(future_ids),
        future_truncated_ids=tuple(future_ids),
        stripped_label_count=stripped_label_count,
        malformed_dropped_count=len(malformed_reasons),
        malformed_reasons=tuple(malformed_reasons),
    )


def _extract_cycle_path(scc_nodes: set[str], edges: dict[str, list[str]]) -> tuple[str, ...]:
    start = sorted(scc_nodes)[0]
    stack: list[tuple[str, list[str]]] = [(start, [start])]
    visited_states: set[tuple[str, int]] = set()
    while stack:
        node, path = stack.pop()
        for nxt in sorted(edges.get(node, [])):
            if nxt not in scc_nodes:
                continue
            if nxt == start:
                return tuple(path + [start])
            if nxt not in path and (nxt, len(path)) not in visited_states:
                visited_states.add((nxt, len(path)))
                stack.append((nxt, path + [nxt]))
    ordered = sorted(scc_nodes)
    return tuple(ordered + [ordered[0]])


def validate_lineage_dag_iterative(edges: dict[str, list[str]]) -> LineageValidationResult:
    """Verify feature lineage graph acyclicity using non-recursive Tarjan SCC."""
    nodes: set[str] = set(edges.keys())
    for deps in edges.values():
        for dep in deps:
            nodes.add(dep)

    for node in sorted(nodes):
        if node in edges.get(node, ()):
            raise LineageCycleError(
                f"Self-referential cycle detected on lineage node '{node}'.",
                details={"cycle_path": [node, node]},
            )

    index_counter = 0
    indices: dict[str, int] = {}
    lowlink: dict[str, int] = {}
    on_stack: set[str] = set()
    tarjan_stack: list[str] = []
    sccs: list[list[str]] = []

    for start_node in sorted(nodes):
        if start_node in indices:
            continue
        call_stack: list[tuple[str, list[str], int]] = [
            (start_node, sorted(edges.get(start_node, ())), 0)
        ]
        indices[start_node] = lowlink[start_node] = index_counter
        index_counter += 1
        tarjan_stack.append(start_node)
        on_stack.add(start_node)

        while call_stack:
            curr, neighbors, ptr = call_stack[-1]
            if ptr < len(neighbors):
                nxt = neighbors[ptr]
                call_stack[-1] = (curr, neighbors, ptr + 1)
                if nxt not in indices:
                    indices[nxt] = lowlink[nxt] = index_counter
                    index_counter += 1
                    tarjan_stack.append(nxt)
                    on_stack.add(nxt)
                    call_stack.append((nxt, sorted(edges.get(nxt, ())), 0))
                elif nxt in on_stack:
                    lowlink[curr] = min(lowlink[curr], indices[nxt])
            else:
                call_stack.pop()
                if call_stack:
                    parent = call_stack[-1][0]
                    lowlink[parent] = min(lowlink[parent], lowlink[curr])
                if lowlink[curr] == indices[curr]:
                    component: list[str] = []
                    while True:
                        member = tarjan_stack.pop()
                        on_stack.remove(member)
                        component.append(member)
                        if member == curr:
                            break
                    sccs.append(component)

    for comp in sccs:
        if len(comp) > 1:
            cycle = _extract_cycle_path(set(comp), edges)
            raise LineageCycleError(
                f"Cyclic feature lineage detected: {' -> '.join(cycle)}",
                details={"cycle_path": list(cycle)},
            )

    topo_order = tuple(comp[0] for comp in sccs)
    return LineageValidationResult(
        acyclic=True,
        topological_order=topo_order,
        scc_count=len(sccs),
        cycle_path=(),
    )



@dataclass
class TelemetryFrameIndex:
    """Batch-level once-only vessel bucket index over the RAW stream.

    The same raw stream is shared by every slot in a batch.  A single cheap
    pass groups raw row references by vessel IMO (empty-IMO and non-dict rows
    are shared-visible), so each slot scans only its own bucket instead of the
    whole stream.  Frames are still parsed per slot exactly as in the direct
    guard path, which keeps the transient peak memory identical to a single
    batch=1 run (no parallel parsed-frame cache is retained).
    """

    raw_count: int
    by_vessel: dict[str, list[tuple[int, dict[str, Any]]]] = field(default_factory=dict)
    shared_rows: list[tuple[int, dict[str, Any]]] = field(default_factory=list)
    non_dict_rows: list[tuple[int, Any]] = field(default_factory=list)

    def visible_rows(self, vessel_imo_filter: str | None) -> list[tuple[int, Any]]:
        """Return visible ``(raw_index, row)`` pairs in raw stream order."""
        if not vessel_imo_filter:
            rows: list[tuple[int, Any]] = []
            for bucket in self.by_vessel.values():
                rows.extend(bucket)
            rows.extend(self.shared_rows)
            rows.extend(self.non_dict_rows)
            return sorted(rows, key=lambda item: item[0])
        merged: list[tuple[int, Any]] = list(self.by_vessel.get(vessel_imo_filter, []))
        merged.extend(self.shared_rows)
        merged.extend(self.non_dict_rows)
        return sorted(merged, key=lambda item: item[0])


def _count_present_labels(frame: dict[str, Any]) -> tuple[int, tuple[str, ...]]:
    stripped: list[str] = []
    for label_key in FUTURE_LABEL_FIELDS:
        if label_key in frame and frame[label_key] is not None:
            stripped.append(label_key)
    return len(stripped), tuple(stripped)


def build_telemetry_index(raw_frames: Iterable[dict[str, Any]]) -> TelemetryFrameIndex:
    """Group raw stream rows by vessel with one O(frames) pass (no full parsing)."""
    by_vessel: dict[str, list[tuple[int, dict[str, Any]]]] = {}
    shared_rows: list[tuple[int, dict[str, Any]]] = []
    non_dict_rows: list[tuple[int, Any]] = []
    raw_count = 0

    for idx, frame in enumerate(raw_frames):
        raw_count += 1
        if not isinstance(frame, dict):
            non_dict_rows.append((idx, frame))
            continue
        vessel_imo = str(frame.get("vessel_imo") or "").strip()
        if vessel_imo:
            by_vessel.setdefault(vessel_imo, []).append((idx, frame))
        else:
            shared_rows.append((idx, frame))

    return TelemetryFrameIndex(
        raw_count=raw_count,
        by_vessel=by_vessel,
        shared_rows=shared_rows,
        non_dict_rows=non_dict_rows,
    )


def _sanitize_indexed_row(
    idx: int,
    frame: dict[str, Any],
    *,
    vessel_imo: str,
    vessel_imo_filter: str | None,
) -> tuple[SanitizedAisFrame | None, str | None, float | None, int]:
    """Parse one visible raw row with the same rules as sanitize_telemetry_stream.

    Returns ``(sanitized, malformed_reason, event_ts_utc, label_count)``.
    """
    frame_id = str(frame.get("frame_id") or f"UNNAMED-{idx}")
    label_count, stripped_labels = _count_present_labels(frame)
    try:
        ev_utc, ev_iso = parse_utc_epoch(frame.get("event_ts", ""))
    except InvalidPayloadError:
        return None, f"{frame_id}:bad_event_ts", None, label_count

    try:
        sanitized = SanitizedAisFrame(
            frame_id=frame_id,
            vessel_imo=vessel_imo or (vessel_imo_filter or "UNKNOWN_IMO"),
            tug_id=str(frame.get("tug_id") or "UNASSIGNED_TUG"),
            sector_id=str(frame.get("sector_id") or "DEFAULT_HARBOR_SECTOR"),
            event_ts_utc=ev_utc,
            event_ts_iso=ev_iso,
            lat=_finite_float(frame, "lat"),
            lon=_finite_float(frame, "lon"),
            sog_kn=_finite_float(frame, "sog_kn", 0.0),
            bollard_pull_kn=_finite_float(frame, "bollard_pull_kn"),
            vessel_draft_m=_finite_float(frame, "vessel_draft_m"),
            tidal_velocity_kn=_finite_float(frame, "tidal_velocity_kn"),
            draft_clearance_m=_finite_float(frame, "draft_clearance_m"),
            wind_drift_kn=_finite_float(frame, "wind_drift_kn"),
            tug_power_utilization=_finite_float(frame, "tug_power_utilization", 0.65),
            sector_congestion_ratio=_finite_float(frame, "sector_congestion_ratio", 0.50),
            class_logits=_parse_logits(frame.get("class_logits")),
            stripped_labels=stripped_labels,
        )
    except (TypeError, ValueError) as exc:
        return None, f"{frame_id}:{exc}", ev_utc, label_count
    return sanitized, None, ev_utc, label_count


def guard_report_from_index(
    index: TelemetryFrameIndex,
    *,
    request_id: str,
    request_ts: str | int | float,
    vessel_imo_filter: str | None = None,
) -> GuardAuditReport:
    """Build the same GuardAuditReport as sanitize_telemetry_stream from raw buckets."""
    req_utc, req_iso = parse_utc_epoch(request_ts)
    accepted: list[SanitizedAisFrame] = []
    future_ids: list[str] = []
    malformed_reasons: list[str] = []
    stripped_label_count = 0

    for idx, row in index.visible_rows(vessel_imo_filter):
        if not isinstance(row, dict):
            malformed_reasons.append(f"row[{idx}]:not_dict")
            continue
        vessel_imo = str(row.get("vessel_imo") or "").strip()
        sanitized, reason, ev_utc, label_count = _sanitize_indexed_row(
            idx,
            row,
            vessel_imo=vessel_imo,
            vessel_imo_filter=vessel_imo_filter,
        )
        if reason is not None and sanitized is None:
            if reason.endswith(":bad_event_ts"):
                malformed_reasons.append(reason)
                continue
            if ev_utc is not None and ev_utc > req_utc:
                future_ids.append(str(row.get("frame_id") or f"UNNAMED-{idx}"))
                continue
            malformed_reasons.append(reason)
            stripped_label_count += label_count
            continue

        assert sanitized is not None
        if sanitized.event_ts_utc > req_utc:
            future_ids.append(sanitized.frame_id)
            continue
        stripped_label_count += len(sanitized.stripped_labels)
        accepted.append(sanitized)

    accepted.sort(key=lambda item: (item.event_ts_utc, item.frame_id))
    return GuardAuditReport(
        request_id=request_id,
        request_ts_utc=req_utc,
        request_ts_iso=req_iso,
        accepted_frames=tuple(accepted),
        future_truncated_count=len(future_ids),
        future_truncated_ids=tuple(future_ids),
        stripped_label_count=stripped_label_count,
        malformed_dropped_count=len(malformed_reasons),
        malformed_reasons=tuple(malformed_reasons),
    )
