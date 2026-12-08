"""Public service facade for AIS dropout fallback routing and OOD rejection."""

from __future__ import annotations

import os
import threading
from typing import Any, Iterable

from port_tug_feats.ais_drop_fallback.contracts import (
    AisFrameCandidate,
    FallbackResolution,
    OodAssessment,
)
from port_tug_feats.ais_drop_fallback.dropout_mux import (
    assess_frame_ood,
    compute_calibrated_softmax_and_energy,
    compute_ece,
    resolve_three_tier_fallback,
)
from port_tug_feats.core.bounded_cache import BoundedLRUCache, canonical_fingerprint
from port_tug_feats.core.tug_wal_store import (
    EpochSnapshot,
    FeatureEpochBus,
    TugWalStore,
    load_harbor_baselines,
)
from port_tug_feats.tide_welford_stat.service import TideWelfordService


def _fallback_cache_maxsize() -> int | None:
    raw = os.environ.get("PTF_CACHE_MAX_ENTRIES", "4096").strip()
    if raw.lower() in ("0", "unbounded", "none", "-1"):
        return None
    try:
        value = int(raw)
    except ValueError:
        return 4096
    return value if value > 0 else None


def _candidate_content_key(cand_list: list[AisFrameCandidate]) -> tuple[Any, ...]:
    """Hashable content key covering every value that can change a resolution.

    Frame ids alone are insufficient: a backfill/re-report can reuse a frame id
    with corrected telemetry, and keying on ids would return a stale tier/value.
    The key is a nested tuple of primitives (C-level hashing, no JSON/sha cost)
    and references the candidate scalar objects without retaining the candidate
    dataclasses themselves in the cache key.
    """
    return tuple(
        (
            cand.frame_id,
            cand.sector_id,
            round(cand.event_ts_utc, 6),
            cand.lat,
            cand.lon,
            cand.sog_kn,
            cand.bollard_pull_kn,
            cand.vessel_draft_m,
            cand.tidal_velocity_kn,
            cand.draft_clearance_m,
            cand.wind_drift_kn,
            cand.tug_power_utilization,
            cand.sector_congestion_ratio,
            cand.class_logits,
        )
        for cand in cand_list
    )


class AisDropFallbackService:
    """Service managing 3-tier AIS dropout routing, OOD gates, and config_hash cache invalidation."""

    def __init__(
        self,
        store: TugWalStore | None = None,
        *,
        baselines: dict[str, Any] | None = None,
        welford_service: TideWelfordService | None = None,
        config_hash: str = "standalone-v2",
    ) -> None:
        self._lock = threading.RLock()
        self._store = store
        self._bus: FeatureEpochBus | None = store.epoch_bus if store is not None else None
        self._baselines: dict[str, Any] = (
            store.baselines if store is not None else (baselines or load_harbor_baselines())
        )
        self._welford = welford_service or TideWelfordService(
            reference_moments=self._baselines.get("reference_moments")
        )
        self._config_hash: str = self._bus.current_hash() if self._bus is not None else config_hash
        self._cache: BoundedLRUCache = BoundedLRUCache(_fallback_cache_maxsize())
        self.invalidation_count: int = 0

        if self._bus is not None:
            self._bus.register_listener("ais_drop_fallback", self._on_epoch_change)

    def _on_epoch_change(self, snapshot: EpochSnapshot) -> None:
        with self._lock:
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

    def assess_candidate(self, frame: AisFrameCandidate) -> OodAssessment:
        with self._lock:
            self.active_config_hash()
            return assess_frame_ood(
                frame,
                baselines=self._baselines,
                welford_service=self._welford,
            )

    def resolve_stream(
        self,
        *,
        request_id: str,
        sector_id: str,
        request_ts_utc: float,
        candidates: Iterable[AisFrameCandidate],
    ) -> FallbackResolution:
        cand_list = list(candidates)
        # Digest the primitive content signature so cache keys stay tiny (the
        # LRU never retains candidate payloads) while still detecting a
        # same-id backfill/re-report whose values changed.
        content_sig = canonical_fingerprint(_candidate_content_key(cand_list))
        with self._lock:
            cfg_hash = self.active_config_hash()
            cache_key = (cfg_hash, request_id, sector_id, round(request_ts_utc, 3), content_sig)
            cached = self._cache.get(cache_key)
            if cached is not None:
                return FallbackResolution(
                    request_id=cached.request_id,
                    sector_id=cached.sector_id,
                    fallback_tier=cached.fallback_tier,
                    config_hash=cached.config_hash,
                    bollard_pull_kn=cached.bollard_pull_kn,
                    vessel_draft_m=cached.vessel_draft_m,
                    tidal_velocity_kn=cached.tidal_velocity_kn,
                    draft_clearance_m=cached.draft_clearance_m,
                    wind_drift_kn=cached.wind_drift_kn,
                    tug_power_utilization=cached.tug_power_utilization,
                    sector_congestion_ratio=cached.sector_congestion_ratio,
                    ood_rejected=cached.ood_rejected,
                    ood_rejected_count=cached.ood_rejected_count,
                    ood_reasons=cached.ood_reasons,
                    helmholtz_energy=cached.helmholtz_energy,
                    calibrated_probs=cached.calibrated_probs,
                    empty_pool_flag=cached.empty_pool_flag,
                    cache_hit=True,
                    source_frame_ids=cached.source_frame_ids,
                )

            resolved = resolve_three_tier_fallback(
                request_id=request_id,
                sector_id=sector_id,
                request_ts_utc=request_ts_utc,
                candidates=cand_list,
                baselines=self._baselines,
                welford_service=self._welford,
                config_hash=cfg_hash,
            )
            self._cache.set(cache_key, resolved)
            return resolved

    def measure_ece(
        self,
        logits_batch: list[tuple[float, ...]],
        labels: list[int],
        *,
        temperature: float = 1.0,
    ) -> float:
        return compute_ece(logits_batch, labels, temperature=temperature)

    def calibrate_logits(self, logits: Iterable[float], *, temperature: float = 1.45) -> dict[str, Any]:
        probs, energy, max_prob = compute_calibrated_softmax_and_energy(logits, temperature=temperature)
        return {
            "calibrated_probs": list(probs),
            "helmholtz_energy": energy,
            "max_calibrated_prob": max_prob,
        }
