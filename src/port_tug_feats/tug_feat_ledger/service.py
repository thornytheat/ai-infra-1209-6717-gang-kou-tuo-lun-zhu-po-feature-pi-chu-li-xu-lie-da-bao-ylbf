"""Public service facade for config-hash-bound feature ledger archival and export."""

from __future__ import annotations

import os
from pathlib import Path
import threading

from port_tug_feats.berth_batch_pack.contracts import PackedBatchResult, PackedFeatureFrame
from port_tug_feats.core.bounded_cache import BoundedLRUCache
from port_tug_feats.core.tug_wal_store import EpochSnapshot, TugWalStore
from port_tug_feats.tug_feat_ledger.contracts import (
    LedgerExportResult,
    LedgerQueryFilter,
    LedgerSummaryReport,
)
from port_tug_feats.tug_feat_ledger.frame_archiver import (
    export_ledger_atomically,
    persist_packed_frames,
    persist_single_frame,
    query_ledger_records,
)


def _ledger_cache_maxsize() -> int | None:
    raw = os.environ.get("PTF_LEDGER_CACHE_MAX", "256").strip()
    if raw.lower() in ("0", "unbounded", "none", "-1"):
        return None
    try:
        value = int(raw)
    except ValueError:
        return 256
    return value if value > 0 else None


class TugFeatLedgerService:
    """Service archiving assembled feature frames with config_hash query cache invalidation."""

    def __init__(self, store: TugWalStore) -> None:
        self._lock = threading.RLock()
        self._store = store
        self._bus = store.epoch_bus
        self._config_hash = self._bus.current_hash()
        self._query_cache: BoundedLRUCache = BoundedLRUCache(_ledger_cache_maxsize())
        self.invalidation_count: int = 0
        self._bus.register_listener("tug_feat_ledger", self._on_epoch_change)

    def _on_epoch_change(self, snapshot: EpochSnapshot) -> None:
        with self._lock:
            self._config_hash = snapshot.config_hash
            self._query_cache.clear()
            self.invalidation_count += 1

    def active_config_hash(self) -> str:
        with self._lock:
            latest = self._bus.current()
            if latest.config_hash != self._config_hash:
                self._on_epoch_change(latest)
            return self._config_hash

    def cache_size(self) -> int:
        with self._lock:
            return len(self._query_cache)

    def clear_query_cache(self) -> None:
        """Drop cached query reports after an external (batch) ledger write."""
        with self._lock:
            self._query_cache.clear()

    def archive_batch(
        self,
        batch_result: PackedBatchResult,
        *,
        include_masked: bool = False,
    ) -> list[int]:
        with self._lock:
            ids = persist_packed_frames(self._store, batch_result, include_masked=include_masked)
            self._query_cache.clear()
            return ids

    def archive_frame(self, frame: PackedFeatureFrame) -> int:
        with self._lock:
            ledger_id = persist_single_frame(self._store, frame)
            self._query_cache.clear()
            return ledger_id

    def query(self, query_filter: LedgerQueryFilter | None = None) -> LedgerSummaryReport:
        qf = query_filter or LedgerQueryFilter()
        with self._lock:
            cfg_hash = self.active_config_hash()
            cache_key = (cfg_hash, qf.config_hash, qf.only_active_epoch, qf.fallback_tier, qf.limit)
            cached = self._query_cache.get(cache_key)
            if cached is not None:
                return LedgerSummaryReport(
                    active_config_hash=cached.active_config_hash,
                    total_records=cached.total_records,
                    valid_records=cached.valid_records,
                    ood_rejected_records=cached.ood_rejected_records,
                    tier_distribution=cached.tier_distribution,
                    cache_hit=True,
                    records=cached.records,
                )

            report = query_ledger_records(self._store, qf, active_config_hash=cfg_hash)
            self._query_cache.set(cache_key, report)
            return report

    def export_json(
        self,
        export_path: Path | str,
        query_filter: LedgerQueryFilter | None = None,
    ) -> LedgerExportResult:
        summary = self.query(query_filter)
        return export_ledger_atomically(self._store, export_path, summary)
