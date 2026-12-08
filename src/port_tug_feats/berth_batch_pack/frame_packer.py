"""Batch-invariant per-slot feature assembly and mask propagation kernel."""

from __future__ import annotations

from port_tug_feats.ais_drop_fallback.contracts import AisFrameCandidate
from port_tug_feats.ais_drop_fallback.service import AisDropFallbackService
from port_tug_feats.ais_stream_guard.contracts import TelemetryGuardRequest
from port_tug_feats.ais_stream_guard.leakage_guard import TelemetryFrameIndex
from port_tug_feats.ais_stream_guard.service import AisStreamGuardService
from port_tug_feats.berth_batch_pack.contracts import (
    BerthingBatchRequest,
    BerthingRequestSlot,
    PackedBatchResult,
    PackedFeatureFrame,
)
from port_tug_feats.core.tug_wal_store import EpochSnapshot
from port_tug_feats.tide_welford_stat.contracts import HydroSample
from port_tug_feats.tide_welford_stat.service import TideWelfordService
from port_tug_feats.tug_schema_adapt.contracts import RawTugObservation
from port_tug_feats.tug_schema_adapt.service import TugSchemaAdaptService


def _pack_masked_padding_slot(
    slot: BerthingRequestSlot,
    *,
    target_schema: str,
    config_hash: str,
    feature_names: tuple[str, ...],
) -> PackedFeatureFrame:
    """Emit zeroed feature vector for padded dummy slot without touching valid batch stats."""
    zeros = tuple(0.0 for _ in feature_names)
    return PackedFeatureFrame(
        request_id=slot.request_id,
        vessel_imo=slot.vessel_imo,
        sector_id=slot.sector_id,
        request_ts_iso=slot.request_ts,
        valid_mask=False,
        schema_version=target_schema,
        config_hash=config_hash,
        fallback_tier="padded_masked",
        feature_names=feature_names,
        feature_vector=zeros,
        weighted_readiness_score=0.0,
        ood_rejected=False,
        ood_reasons=(),
        future_truncated_count=0,
        stripped_label_count=0,
        helmholtz_energy=0.0,
        calibrated_probs=(),
    )


def _assemble_single_valid_slot(
    slot: BerthingRequestSlot,
    *,
    index: TelemetryFrameIndex,
    lineage_edges: dict[str, list[str]] | None,
    guard_service: AisStreamGuardService,
    welford_service: TideWelfordService,
    fallback_service: AisDropFallbackService,
    schema_service: TugSchemaAdaptService,
    default_target_schema: str,
    caliber: EpochSnapshot | None,
) -> PackedFeatureFrame:
    """Assemble one valid slot strictly isolated from sibling slots in the batch."""
    guard_report = guard_service.filter_telemetry_with_index(
        TelemetryGuardRequest(
            request_id=slot.request_id,
            vessel_imo=slot.vessel_imo,
            sector_id=slot.sector_id,
            request_ts=slot.request_ts,
            raw_frames=(),
            lineage_edges=lineage_edges,
        ),
        index,
        filter_by_vessel=True,
    )

    candidates = [
        AisFrameCandidate(
            frame_id=f.frame_id,
            sector_id=f.sector_id,
            event_ts_utc=f.event_ts_utc,
            lat=f.lat,
            lon=f.lon,
            sog_kn=f.sog_kn,
            bollard_pull_kn=f.bollard_pull_kn,
            vessel_draft_m=f.vessel_draft_m,
            tidal_velocity_kn=f.tidal_velocity_kn,
            draft_clearance_m=f.draft_clearance_m,
            wind_drift_kn=f.wind_drift_kn,
            tug_power_utilization=f.tug_power_utilization,
            sector_congestion_ratio=f.sector_congestion_ratio,
            class_logits=f.class_logits,
        )
        for f in guard_report.accepted_frames
    ]

    resolved = fallback_service.resolve_stream(
        request_id=slot.request_id,
        sector_id=slot.sector_id,
        request_ts_utc=guard_report.request_ts_utc,
        candidates=candidates,
    )

    norm_hydro = welford_service.normalize_sample(
        HydroSample(
            tidal_velocity_kn=resolved.tidal_velocity_kn,
            draft_clearance_m=resolved.draft_clearance_m,
            wind_drift_kn=resolved.wind_drift_kn,
        ),
        use_locked_reference=True,
    )

    target_schema = slot.target_schema or default_target_schema
    obs = RawTugObservation(
        observation_id=f"{slot.request_id}:{resolved.fallback_tier}",
        bollard_pull_kn=resolved.bollard_pull_kn,
        vessel_draft_m=resolved.vessel_draft_m,
        tidal_velocity_kn=resolved.tidal_velocity_kn,
        draft_clearance_norm=norm_hydro.draft_clearance_norm,
        wind_drift_norm=norm_hydro.wind_drift_norm,
        tug_power_utilization=resolved.tug_power_utilization,
        sector_congestion_ratio=resolved.sector_congestion_ratio,
        source_schema=slot.source_schema,
    )
    adapted = schema_service.transform(obs, target_schema=target_schema, caliber=caliber)

    return PackedFeatureFrame(
        request_id=slot.request_id,
        vessel_imo=slot.vessel_imo,
        sector_id=resolved.sector_id,
        request_ts_iso=guard_report.request_ts_iso,
        valid_mask=True,
        schema_version=adapted.schema_version,
        config_hash=adapted.audit.config_hash,
        fallback_tier=resolved.fallback_tier,
        feature_names=adapted.feature_names,
        feature_vector=adapted.values,
        weighted_readiness_score=adapted.weighted_readiness_score,
        ood_rejected=resolved.ood_rejected,
        ood_reasons=resolved.ood_reasons,
        future_truncated_count=guard_report.future_truncated_count,
        stripped_label_count=guard_report.stripped_label_count,
        helmholtz_energy=resolved.helmholtz_energy,
        calibrated_probs=resolved.calibrated_probs,
    )


def pack_berthing_batch(
    batch_request: BerthingBatchRequest,
    *,
    guard_service: AisStreamGuardService,
    welford_service: TideWelfordService,
    fallback_service: AisDropFallbackService,
    schema_service: TugSchemaAdaptService,
    default_target_schema: str,
    feature_dimensions: dict[str, list[str]],
    caliber: EpochSnapshot | None = None,
) -> PackedBatchResult:
    """Pack batch slots while preserving strict single-item vs padded-batch invariance."""
    cfg_hash = caliber.config_hash if caliber is not None else schema_service.active_config_hash()
    if not batch_request.slots:
        return PackedBatchResult(
            batch_status="EMPTY_BATCH",
            schema_version=(caliber.schema_version if caliber is not None else default_target_schema),
            config_hash=cfg_hash,
            total_slots=0,
            valid_count=0,
            padded_count=0,
            frames=(),
            valid_mask_vector=(),
            fallback_tiers=(),
            tier_counts={},
        )

    # Contract graph validation is request-level, not slot-level: validate once
    # per batch instead of re-running the non-recursive Tarjan SCC for every slot.
    guard_service.validate_batch_lineage(batch_request.lineage_edges)
    # Parse the shared raw stream exactly once; every slot filters its own vessel
    # bucket against its own request_ts without re-parsing the whole stream.
    index = guard_service.build_telemetry_index(batch_request.telemetry_frames)

    packed_frames: list[PackedFeatureFrame] = []
    tier_counts: dict[str, int] = {}
    valid_count = 0
    padded_count = 0

    for slot_index, slot in enumerate(batch_request.slots):
        slot_schema = slot.target_schema or default_target_schema
        dim_names = tuple(feature_dimensions.get(slot_schema, feature_dimensions[default_target_schema]))
        if not slot.valid_mask:
            padded_count += 1
            frame = _pack_masked_padding_slot(
                slot,
                target_schema=slot_schema,
                config_hash=cfg_hash,
                feature_names=dim_names,
            )
        else:
            valid_count += 1
            frame = _assemble_single_valid_slot(
                slot,
                index=index,
                lineage_edges=batch_request.lineage_edges,
                guard_service=guard_service,
                welford_service=welford_service,
                fallback_service=fallback_service,
                schema_service=schema_service,
                default_target_schema=default_target_schema,
                caliber=caliber,
            )
            if batch_request.on_slot_built is not None:
                batch_request.on_slot_built(slot_index, slot, frame)
        packed_frames.append(frame)
        tier_counts[frame.fallback_tier] = tier_counts.get(frame.fallback_tier, 0) + 1

    batch_status = "ALL_MASKED_BATCH" if valid_count == 0 else "OK"
    primary_schema = packed_frames[0].schema_version if packed_frames else default_target_schema
    return PackedBatchResult(
        batch_status=batch_status,
        schema_version=primary_schema,
        config_hash=cfg_hash,
        total_slots=len(packed_frames),
        valid_count=valid_count,
        padded_count=padded_count,
        frames=tuple(packed_frames),
        valid_mask_vector=tuple(f.valid_mask for f in packed_frames),
        fallback_tiers=tuple(f.fallback_tier for f in packed_frames),
        tier_counts=tier_counts,
    )


def max_batch_invariance_deviation(
    single_frame: PackedFeatureFrame,
    batched_frame: PackedFeatureFrame,
) -> float:
    """Measure max element-wise absolute deviation between single and padded-batch frames."""
    if len(single_frame.feature_vector) != len(batched_frame.feature_vector):
        return float("inf")
    if not single_frame.feature_vector:
        return 0.0
    return max(abs(a - b) for a, b in zip(single_frame.feature_vector, batched_frame.feature_vector))
