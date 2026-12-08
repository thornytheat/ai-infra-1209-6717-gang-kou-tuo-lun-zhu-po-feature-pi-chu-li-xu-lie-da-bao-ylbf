"""Public service facade for multi-generation feature schema bridging and epoch caching."""

from __future__ import annotations

import os
import threading
from typing import Any

from port_tug_feats.core.bounded_cache import BoundedLRUCache
from port_tug_feats.core.tug_wal_store import EpochSnapshot, FeatureEpochBus, TugWalStore
from port_tug_feats.tug_schema_adapt.contracts import AdaptedFeatureVector, RawTugObservation
from port_tug_feats.tug_schema_adapt.schema_bridge import (
    bridge_observation,
    project_v2_to_v1_fallback,
    validate_schema_version,
)


def _cache_maxsize() -> int | None:
    raw = os.environ.get("PTF_CACHE_MAX_ENTRIES", "4096").strip()
    if raw.lower() in ("0", "unbounded", "none", "-1"):
        return None
    try:
        value = int(raw)
    except ValueError:
        return 4096
    return value if value > 0 else None


class TugSchemaAdaptService:
    """Service converting tug feature vectors across v1/v2/v3 with config_hash cache invalidation."""

    def __init__(
        self,
        store: TugWalStore | None = None,
        *,
        specs: dict[str, Any] | None = None,
        config_hash: str = "standalone-v2",
    ) -> None:
        self._lock = threading.RLock()
        self._store = store
        self._bus: FeatureEpochBus | None = store.epoch_bus if store is not None else None
        self._specs: dict[str, Any] = (
            self._bus.current().specs if self._bus is not None else (specs or self._default_specs())
        )
        self._config_hash: str = self._bus.current_hash() if self._bus is not None else config_hash
        self._cache: BoundedLRUCache = BoundedLRUCache(_cache_maxsize())
        self.invalidation_count: int = 0

        if self._bus is not None:
            self._bus.register_listener("tug_schema_adapt", self._on_epoch_change)

    @staticmethod
    def _default_specs() -> dict[str, Any]:
        return {
            "feature_dimensions": {
                "v1": ["bollard_pull_kn", "vessel_draft_m", "tidal_velocity_kn"],
                "v2": ["thrust_bin_idx", "current_resistance_bin", "draft_clearance_norm", "wind_drift_norm"],
                "v3": [
                    "thrust_bin_idx",
                    "current_resistance_bin",
                    "draft_clearance_norm",
                    "wind_drift_norm",
                    "tug_power_utilization",
                    "sector_congestion_ratio",
                ],
            },
            "schemas": {
                "v1": {"version_id": "v1"},
                "v2": {
                    "version_id": "v2",
                    "thrust_kn_edges": [0.0, 280.0, 420.0, 580.0, 740.0, 1100.0],
                    "current_resistance_edges": [0.0, 0.35, 0.75, 1.25, 1.85, 3.0],
                    "bin_weight_profile": ["0.30", "0.25", "0.25", "0.20"],
                },
                "v3": {
                    "version_id": "v3",
                    "thrust_kn_edges": [0.0, 260.0, 400.0, 560.0, 720.0, 1100.0],
                    "current_resistance_edges": [0.0, 0.30, 0.70, 1.20, 1.80, 3.0],
                    "bin_weight_profile": ["0.22", "0.20", "0.18", "0.15", "0.15", "0.10"],
                    "composite_utilization_cap": 1.25,
                },
            },
        }

    def _on_epoch_change(self, snapshot: EpochSnapshot) -> None:
        with self._lock:
            self._specs = snapshot.specs
            self._config_hash = snapshot.config_hash
            self._cache.clear()
            self.invalidation_count += 1

    def active_config_hash(self) -> str:
        with self._lock:
            if self._bus is not None:
                latest = self._bus.current()
                if latest.config_hash != self._config_hash:
                    self._on_epoch_change(latest)
            return self._config_hash

    def cache_size(self) -> int:
        with self._lock:
            return len(self._cache)

    def transform(
        self,
        obs: RawTugObservation,
        *,
        target_schema: str | None = None,
        caliber: EpochSnapshot | None = None,
    ) -> AdaptedFeatureVector:
        with self._lock:
            if caliber is not None:
                cfg_hash = caliber.config_hash
                specs = caliber.specs
                active_schema = caliber.schema_version
                cache_scope = "pin"
            else:
                cfg_hash = self.active_config_hash()
                specs = self._specs
                active_schema = self._bus.current().schema_version if self._bus is not None else "v2"
                cache_scope = "live"
            dst = validate_schema_version(target_schema or active_schema)
            # Content-addressed key: the observation id only carries the request
            # and fallback tier, so a backfill/re-report that changes the physical
            # values (possibly across a bin edge) must not reuse a stale vector.
            cache_key = (
                cache_scope,
                cfg_hash,
                obs.observation_id,
                obs.source_schema,
                dst,
                obs.bollard_pull_kn,
                obs.vessel_draft_m,
                obs.tidal_velocity_kn,
                obs.draft_clearance_norm,
                obs.wind_drift_norm,
                obs.tug_power_utilization,
                obs.sector_congestion_ratio,
            )
            cached = self._cache.get(cache_key)
            if cached is not None:
                return AdaptedFeatureVector(
                    observation_id=cached.observation_id,
                    schema_version=cached.schema_version,
                    feature_names=cached.feature_names,
                    values=cached.values,
                    weighted_readiness_score=cached.weighted_readiness_score,
                    audit=type(cached.audit)(
                        source_schema=cached.audit.source_schema,
                        target_schema=cached.audit.target_schema,
                        direction=cached.audit.direction,
                        config_hash=cached.audit.config_hash,
                        weight_sum_decimal=cached.audit.weight_sum_decimal,
                        cache_hit=True,
                    ),
                    diagnostics=cached.diagnostics,
                )

            result = bridge_observation(
                obs,
                target_schema=dst,
                specs=specs,
                config_hash=cfg_hash,
                cache_hit=False,
            )
            self._cache.set(cache_key, result)
            return result

    def downgrade_v2_to_v1(self, v2_values: tuple[float, float, float, float]) -> tuple[float, float, float]:
        with self._lock:
            self.active_config_hash()
            return project_v2_to_v1_fallback(v2_values, specs=self._specs)
