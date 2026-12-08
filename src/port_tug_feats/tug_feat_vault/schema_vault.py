"""Optimistic-locked SQLite WAL schema upgrade and rollback implementation."""

from __future__ import annotations

import copy
import json
import math
from typing import Any

from port_tug_feats.core.tug_wal_store import (
    EpochSnapshot,
    InvalidPayloadError,
    StaleSchemaVersionError,
    TugWalStore,
    UnsupportedSchemaError,
    compute_config_hash,
    utc_now_iso,
)
from port_tug_feats.tug_feat_vault.contracts import (
    SchemaEpochRecord,
    SchemaMutationResult,
    SchemaRollbackRequest,
    SchemaUpgradeRequest,
)


SUPPORTED_SCHEMA_VERSIONS: tuple[str, ...] = ("v1", "v2", "v3")


def _validate_override_params(params: dict[str, Any]) -> None:
    for edge_key in ("thrust_kn_edges", "current_resistance_edges", "draft_bins_m"):
        if edge_key in params:
            edges = params[edge_key]
            if not isinstance(edges, list) or len(edges) < 2:
                raise InvalidPayloadError(
                    f"Override '{edge_key}' must be a list of at least 2 numeric boundaries."
                )
            prev = None
            for val in edges:
                if isinstance(val, bool) or not math.isfinite(float(val)):
                    raise InvalidPayloadError(f"Non-finite boundary in '{edge_key}'.")
                num = float(val)
                if prev is not None and num <= prev:
                    raise InvalidPayloadError(
                        f"Edges in '{edge_key}' must be strictly increasing.",
                        details={"edge_key": edge_key, "edges": edges},
                    )
                prev = num


def _row_to_record(row: Any) -> SchemaEpochRecord:
    return SchemaEpochRecord(
        epoch_version=int(row["epoch_version"]),
        schema_version=str(row["schema_version"]),
        config_hash=str(row["config_hash"]),
        reason=str(row["reason"]),
        created_at_utc=str(row["created_at_utc"]),
        is_active=bool(row["is_active"]),
    )


def fetch_active_epoch(store: TugWalStore) -> SchemaEpochRecord:
    row = store.connection.execute(
        "SELECT epoch_version, schema_version, config_hash, reason, created_at_utc, is_active "
        "FROM schema_epochs WHERE is_active = 1 ORDER BY epoch_version DESC LIMIT 1"
    ).fetchone()
    if row is None:
        raise InvalidPayloadError("No active schema epoch found in WAL vault.")
    return _row_to_record(row)


def list_all_epochs(store: TugWalStore) -> list[SchemaEpochRecord]:
    rows = store.connection.execute(
        "SELECT epoch_version, schema_version, config_hash, reason, created_at_utc, is_active "
        "FROM schema_epochs ORDER BY epoch_version DESC"
    ).fetchall()
    return [_row_to_record(r) for r in rows]


def execute_schema_upgrade(
    store: TugWalStore,
    request: SchemaUpgradeRequest,
) -> SchemaMutationResult:
    """Atomically upgrade active schema version under BEGIN IMMEDIATE optimistic locking."""
    target = str(request.target_schema).strip().lower()
    if target not in SUPPORTED_SCHEMA_VERSIONS:
        raise UnsupportedSchemaError(
            f"Unsupported upgrade target schema '{request.target_schema}'.",
            details={"target_schema": request.target_schema, "supported": list(SUPPORTED_SCHEMA_VERSIONS)},
        )
    if not isinstance(request.expected_version, int) or isinstance(request.expected_version, bool):
        raise InvalidPayloadError("expected_version must be an integer.")
    _validate_override_params(request.override_params)

    with store.begin_immediate() as conn:
        active_row = conn.execute(
            "SELECT epoch_version, schema_version, config_hash, specs_json "
            "FROM schema_epochs WHERE is_active = 1 ORDER BY epoch_version DESC LIMIT 1"
        ).fetchone()
        if active_row is None:
            raise InvalidPayloadError("Active schema epoch missing.")
        curr_ver = int(active_row["epoch_version"])
        curr_schema = str(active_row["schema_version"])
        curr_hash = str(active_row["config_hash"])
        if request.expected_version != curr_ver:
            raise StaleSchemaVersionError(
                f"Stale expected_version {request.expected_version}; current active version is {curr_ver}.",
                details={"expected_version": request.expected_version, "active_version": curr_ver},
            )

        specs = copy.deepcopy(json.loads(active_row["specs_json"]))
        specs["active_schema_version"] = target
        new_ver = curr_ver + 1
        specs["active_epoch_version"] = new_ver
        if request.override_params:
            specs["schemas"][target].update(copy.deepcopy(request.override_params))

        active_payload = {
            "schema_version": target,
            "schema_params": specs["schemas"][target],
            "harbor_name": store.baselines.get("harbor_name", ""),
        }
        new_hash = compute_config_hash(active_payload)

        conn.execute("UPDATE schema_epochs SET is_active = 0 WHERE is_active = 1")
        conn.execute(
            """
            INSERT INTO schema_epochs
            (epoch_version, schema_version, config_hash, specs_json, reason, created_at_utc, is_active)
            VALUES (?, ?, ?, ?, ?, ?, 1)
            """,
            (
                new_ver,
                target,
                new_hash,
                json.dumps(specs, sort_keys=True),
                request.reason,
                utc_now_iso(),
            ),
        )

    notified = store.epoch_bus.advance_epoch(
        EpochSnapshot(
            epoch_version=new_ver,
            schema_version=target,
            config_hash=new_hash,
            specs=specs,
        )
    )
    return SchemaMutationResult(
        action="upgrade",
        previous_version=curr_ver,
        new_version=new_ver,
        previous_schema=curr_schema,
        new_schema=target,
        previous_config_hash=curr_hash,
        new_config_hash=new_hash,
        invalidated_modules=tuple(notified),
        storage_mode=store.storage_mode,
    )


def execute_schema_rollback(
    store: TugWalStore,
    request: SchemaRollbackRequest,
) -> SchemaMutationResult:
    """Atomically roll back to a prior epoch or schema under BEGIN IMMEDIATE optimistic locking."""
    if not isinstance(request.expected_version, int) or isinstance(request.expected_version, bool):
        raise InvalidPayloadError("expected_version must be an integer.")

    with store.begin_immediate() as conn:
        active_row = conn.execute(
            "SELECT epoch_version, schema_version, config_hash, specs_json "
            "FROM schema_epochs WHERE is_active = 1 ORDER BY epoch_version DESC LIMIT 1"
        ).fetchone()
        if active_row is None:
            raise InvalidPayloadError("Active schema epoch missing.")
        curr_ver = int(active_row["epoch_version"])
        curr_schema = str(active_row["schema_version"])
        curr_hash = str(active_row["config_hash"])
        if request.expected_version != curr_ver:
            raise StaleSchemaVersionError(
                f"Stale expected_version {request.expected_version}; current active version is {curr_ver}.",
                details={"expected_version": request.expected_version, "active_version": curr_ver},
            )

        target_row = None
        if request.target_epoch_version is not None:
            target_row = conn.execute(
                "SELECT epoch_version, schema_version, config_hash, specs_json "
                "FROM schema_epochs WHERE epoch_version = ?",
                (int(request.target_epoch_version),),
            ).fetchone()
            if target_row is None:
                raise InvalidPayloadError(
                    f"Target rollback epoch_version {request.target_epoch_version} does not exist.",
                    details={"target_epoch_version": request.target_epoch_version},
                )
        elif request.target_schema is not None:
            target_schema = str(request.target_schema).strip().lower()
            if target_schema not in SUPPORTED_SCHEMA_VERSIONS:
                raise UnsupportedSchemaError(
                    f"Unsupported rollback target schema '{request.target_schema}'.",
                    details={"target_schema": request.target_schema},
                )
            target_row = conn.execute(
                "SELECT epoch_version, schema_version, config_hash, specs_json "
                "FROM schema_epochs WHERE schema_version = ? ORDER BY epoch_version DESC LIMIT 1",
                (target_schema,),
            ).fetchone()
            if target_row is None:
                base_specs = copy.deepcopy(store.specs)
                base_specs["active_schema_version"] = target_schema
            else:
                base_specs = copy.deepcopy(json.loads(target_row["specs_json"]))
        else:
            target_row = conn.execute(
                "SELECT epoch_version, schema_version, config_hash, specs_json "
                "FROM schema_epochs WHERE epoch_version < ? ORDER BY epoch_version DESC LIMIT 1",
                (curr_ver,),
            ).fetchone()
            if target_row is None:
                raise InvalidPayloadError("No prior schema epoch available to roll back to.")

        if target_row is not None:
            restored_schema = str(target_row["schema_version"])
            specs = copy.deepcopy(json.loads(target_row["specs_json"]))
        else:
            restored_schema = str(request.target_schema).strip().lower()
            specs = copy.deepcopy(store.specs)

        new_ver = curr_ver + 1
        specs["active_schema_version"] = restored_schema
        specs["active_epoch_version"] = new_ver
        active_payload = {
            "schema_version": restored_schema,
            "schema_params": specs["schemas"][restored_schema],
            "harbor_name": store.baselines.get("harbor_name", ""),
        }
        new_hash = compute_config_hash(active_payload)

        conn.execute("UPDATE schema_epochs SET is_active = 0 WHERE is_active = 1")
        conn.execute(
            """
            INSERT INTO schema_epochs
            (epoch_version, schema_version, config_hash, specs_json, reason, created_at_utc, is_active)
            VALUES (?, ?, ?, ?, ?, ?, 1)
            """,
            (
                new_ver,
                restored_schema,
                new_hash,
                json.dumps(specs, sort_keys=True),
                request.reason,
                utc_now_iso(),
            ),
        )

    notified = store.epoch_bus.advance_epoch(
        EpochSnapshot(
            epoch_version=new_ver,
            schema_version=restored_schema,
            config_hash=new_hash,
            specs=specs,
        )
    )
    return SchemaMutationResult(
        action="rollback",
        previous_version=curr_ver,
        new_version=new_ver,
        previous_schema=curr_schema,
        new_schema=restored_schema,
        previous_config_hash=curr_hash,
        new_config_hash=new_hash,
        invalidated_modules=tuple(notified),
        storage_mode=store.storage_mode,
    )
