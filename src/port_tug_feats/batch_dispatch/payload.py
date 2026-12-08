"""Parse and validate raw batch-submission payloads into domain slots."""

from __future__ import annotations

from typing import Any

from port_tug_feats.berth_batch_pack.contracts import BerthingRequestSlot
from port_tug_feats.batch_dispatch.contracts import ParsedBatchPayload
from port_tug_feats.core.tug_wal_store import InvalidPayloadError


def parse_assemble_payload(payload: dict[str, Any]) -> ParsedBatchPayload:
    """Validate a ``/api/tug/features``-style payload and build immutable slots.

    Mirrors the historical server parsing rules so the legacy endpoint and the
    durable batch dispatch path share exactly one validation implementation.
    """
    if not isinstance(payload, dict):
        raise InvalidPayloadError("Request payload must be a JSON object.")
    raw_slots = payload.get("slots")
    if raw_slots is None and "requests" in payload:
        raw_slots = payload.get("requests")
    if raw_slots is None and "pilotage_requests" in payload:
        raw_slots = payload.get("pilotage_requests")
    if not isinstance(raw_slots, list):
        raise InvalidPayloadError("Field 'slots' must be a list of berthing request slots.")

    telemetry_frames = payload.get("telemetry_frames")
    if telemetry_frames is None:
        telemetry_frames = []
    if not isinstance(telemetry_frames, list):
        raise InvalidPayloadError("Field 'telemetry_frames' must be a list.")

    lineage_edges = payload.get("lineage_edges")
    if lineage_edges is not None and not isinstance(lineage_edges, dict):
        raise InvalidPayloadError("Field 'lineage_edges' must be a mapping of node -> dependencies.")

    slots: list[BerthingRequestSlot] = []
    for idx, item in enumerate(raw_slots):
        if not isinstance(item, dict):
            raise InvalidPayloadError(f"Slot at index {idx} must be a JSON object.")
        req_id = str(item.get("request_id") or "").strip()
        vessel_imo = str(item.get("vessel_imo") or "").strip()
        sector_id = str(item.get("sector_id") or "DEFAULT_HARBOR_SECTOR").strip()
        request_ts = item.get("request_ts")
        valid_mask = bool(item.get("valid_mask", True))
        if valid_mask and (not req_id or not vessel_imo or not request_ts):
            raise InvalidPayloadError(
                f"Valid slot at index {idx} requires 'request_id', 'vessel_imo', and 'request_ts'."
            )
        slots.append(
            BerthingRequestSlot(
                request_id=req_id or f"PAD-SLOT-{idx}",
                vessel_imo=vessel_imo or "PAD_IMO",
                sector_id=sector_id,
                request_ts=str(request_ts or "1970-01-01T00:00:00Z"),
                source_schema=str(item.get("source_schema") or "v1"),
                target_schema=(str(item["target_schema"]) if item.get("target_schema") else None),
                valid_mask=valid_mask,
            )
        )

    return ParsedBatchPayload(
        slots=tuple(slots),
        telemetry_frames=telemetry_frames,
        lineage_edges=lineage_edges,
        include_masked=bool(payload.get("include_masked", False)),
        raw=payload,
    )
