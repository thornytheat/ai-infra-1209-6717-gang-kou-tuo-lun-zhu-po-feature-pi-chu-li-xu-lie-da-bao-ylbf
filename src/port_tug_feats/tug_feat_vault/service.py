"""Public service facade for SQLite WAL optimistic-locked schema upgrades and rollbacks."""

from __future__ import annotations

from port_tug_feats.core.tug_wal_store import TugWalStore
from port_tug_feats.tug_feat_vault.contracts import (
    SchemaEpochRecord,
    SchemaMutationResult,
    SchemaRollbackRequest,
    SchemaUpgradeRequest,
)
from port_tug_feats.tug_feat_vault.schema_vault import (
    execute_schema_rollback,
    execute_schema_upgrade,
    fetch_active_epoch,
    list_all_epochs,
)


class TugFeatVaultService:
    """Service managing optimistic-locked schema evolution and config_hash propagation."""

    def __init__(self, store: TugWalStore) -> None:
        self._store = store

    def current_epoch(self) -> SchemaEpochRecord:
        return fetch_active_epoch(self._store)

    def epoch_history(self) -> list[SchemaEpochRecord]:
        return list_all_epochs(self._store)

    def upgrade(self, request: SchemaUpgradeRequest) -> SchemaMutationResult:
        return execute_schema_upgrade(self._store, request)

    def rollback(self, request: SchemaRollbackRequest) -> SchemaMutationResult:
        return execute_schema_rollback(self._store, request)
