"""Data contracts for optimistic-locked schema version upgrade and rollback."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class SchemaEpochRecord:
    """Persisted schema epoch metadata stored in SQLite WAL."""

    epoch_version: int
    schema_version: str
    config_hash: str
    reason: str
    created_at_utc: str
    is_active: bool

    def to_dict(self) -> dict[str, Any]:
        return {
            "epoch_version": self.epoch_version,
            "schema_version": self.schema_version,
            "config_hash": self.config_hash,
            "reason": self.reason,
            "created_at_utc": self.created_at_utc,
            "is_active": self.is_active,
        }


@dataclass(frozen=True)
class SchemaUpgradeRequest:
    """Optimistic-locked request to upgrade active feature schema generation or bin params."""

    expected_version: int
    target_schema: str
    reason: str = "manual_schema_upgrade"
    override_params: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class SchemaRollbackRequest:
    """Optimistic-locked request to roll back active schema generation to a prior epoch."""

    expected_version: int
    target_epoch_version: int | None = None
    target_schema: str | None = None
    reason: str = "manual_schema_rollback"


@dataclass(frozen=True)
class SchemaMutationResult:
    """Outcome of schema upgrade/rollback including newly bound config_hash and invalidated modules."""

    action: str
    previous_version: int
    new_version: int
    previous_schema: str
    new_schema: str
    previous_config_hash: str
    new_config_hash: str
    invalidated_modules: tuple[str, ...]
    storage_mode: str

    def to_dict(self) -> dict[str, Any]:
        return {
            "action": self.action,
            "previous_version": self.previous_version,
            "new_version": self.new_version,
            "previous_schema": self.previous_schema,
            "new_schema": self.new_schema,
            "previous_config_hash": self.previous_config_hash,
            "new_config_hash": self.new_config_hash,
            "invalidated_modules": list(self.invalidated_modules),
            "storage_mode": self.storage_mode,
        }
