"""Public service facade for batch-invariant berthing feature frame packing."""

from __future__ import annotations

from typing import Any

from port_tug_feats.ais_drop_fallback.service import AisDropFallbackService
from port_tug_feats.ais_stream_guard.service import AisStreamGuardService
from port_tug_feats.berth_batch_pack.contracts import (
    BerthingBatchRequest,
    BerthingRequestSlot,
    PackedBatchResult,
    PackedFeatureFrame,
)
from port_tug_feats.berth_batch_pack.frame_packer import (
    max_batch_invariance_deviation,
    pack_berthing_batch,
)
from port_tug_feats.core.tug_wal_store import EpochSnapshot, TugWalStore, load_schema_specs
from port_tug_feats.tide_welford_stat.service import TideWelfordService
from port_tug_feats.tug_schema_adapt.service import TugSchemaAdaptService


class BerthBatchPackService:
    """Service coordinating temporal guard, dropout fallback, Welford norm, schema adapt, and packing."""

    def __init__(
        self,
        store: TugWalStore | None = None,
        *,
        guard_service: AisStreamGuardService | None = None,
        welford_service: TideWelfordService | None = None,
        fallback_service: AisDropFallbackService | None = None,
        schema_service: TugSchemaAdaptService | None = None,
        default_target_schema: str | None = None,
    ) -> None:
        self._store = store
        specs = store.specs if store is not None else load_schema_specs()
        self._feature_dimensions: dict[str, list[str]] = specs["feature_dimensions"]
        self._default_lineage = specs.get("compatibility_rules", {}).get("lineage_dag_edges", {})
        self._guard = guard_service or AisStreamGuardService(default_lineage_edges=self._default_lineage)
        self._welford = welford_service or TideWelfordService(
            reference_moments=(store.baselines.get("reference_moments") if store is not None else None)
        )
        self._fallback = fallback_service or AisDropFallbackService(store=store, welford_service=self._welford)
        self._schema = schema_service or TugSchemaAdaptService(store=store)
        self._explicit_default_schema = default_target_schema

    def _active_default_schema(self) -> str:
        if self._explicit_default_schema is not None:
            return self._explicit_default_schema
        if self._store is not None:
            return self._store.epoch_bus.current().schema_version
        return "v2"

    def pack_batch(
        self,
        request: BerthingBatchRequest,
        *,
        caliber: EpochSnapshot | None = None,
    ) -> PackedBatchResult:
        return pack_berthing_batch(
            request,
            guard_service=self._guard,
            welford_service=self._welford,
            fallback_service=self._fallback,
            schema_service=self._schema,
            default_target_schema=self._active_default_schema(),
            feature_dimensions=self._feature_dimensions,
            caliber=caliber,
        )

    def pack_single(
        self,
        slot: BerthingRequestSlot,
        telemetry_frames: list[dict[str, Any]],
        *,
        lineage_edges: dict[str, list[str]] | None = None,
        caliber: EpochSnapshot | None = None,
    ) -> PackedFeatureFrame:
        result = self.pack_batch(
            BerthingBatchRequest(
                slots=(slot,),
                telemetry_frames=telemetry_frames,
                lineage_edges=lineage_edges,
            ),
            caliber=caliber,
        )
        return result.frames[0]

    def verify_batch_invariance(
        self,
        slot: BerthingRequestSlot,
        telemetry_frames: list[dict[str, Any]],
        padded_slots: tuple[BerthingRequestSlot, ...],
        *,
        tolerance: float = 1e-9,
    ) -> dict[str, Any]:
        single = self.pack_single(slot, telemetry_frames)
        batched = self.pack_batch(
            BerthingBatchRequest(
                slots=(slot,) + padded_slots,
                telemetry_frames=telemetry_frames,
            )
        )
        deviation = max_batch_invariance_deviation(single, batched.frames[0])
        return {
            "batch_invariant": deviation < tolerance,
            "max_abs_deviation": deviation,
            "tolerance": tolerance,
        }
