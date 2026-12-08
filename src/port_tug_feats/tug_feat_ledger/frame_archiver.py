"""SQLite WAL feature ledger persistence, filtered queries, and atomic JSON export."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from port_tug_feats.berth_batch_pack.contracts import PackedBatchResult, PackedFeatureFrame
from port_tug_feats.core.tug_wal_store import (
    InvalidPayloadError,
    TugWalStore,
    atomic_write_json,
    utc_now_iso,
)
from port_tug_feats.tug_feat_ledger.contracts import (
    LedgerArchiveRecord,
    LedgerExportResult,
    LedgerQueryFilter,
    LedgerSummaryReport,
)


def persist_packed_frames(
    store: TugWalStore,
    batch_result: PackedBatchResult,
    *,
    include_masked: bool = False,
) -> list[int]:
    """Persist packed feature frames into SQLite WAL ledger bound to active config_hash."""
    inserted_ids: list[int] = []
    now_iso = utc_now_iso()
    with store.begin_immediate() as conn:
        for frame in batch_result.frames:
            if not include_masked and not frame.valid_mask:
                continue
            cursor = conn.execute(
                """
                INSERT INTO tug_feature_ledger (
                    request_id, vessel_imo, sector_id, schema_version, config_hash,
                    fallback_tier, ood_rejected, valid_mask, frame_json, created_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    frame.request_id,
                    frame.vessel_imo,
                    frame.sector_id,
                    frame.schema_version,
                    frame.config_hash,
                    frame.fallback_tier,
                    1 if frame.ood_rejected else 0,
                    1 if frame.valid_mask else 0,
                    json.dumps(frame.to_dict(), sort_keys=True),
                    now_iso,
                ),
            )
            inserted_ids.append(int(cursor.lastrowid))
    return inserted_ids


def persist_single_frame(store: TugWalStore, frame: PackedFeatureFrame) -> int:
    """Persist a single packed feature frame directly into the audit ledger."""
    now_iso = utc_now_iso()
    with store.begin_immediate() as conn:
        cursor = conn.execute(
            """
            INSERT INTO tug_feature_ledger (
                request_id, vessel_imo, sector_id, schema_version, config_hash,
                fallback_tier, ood_rejected, valid_mask, frame_json, created_at_utc
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                frame.request_id,
                frame.vessel_imo,
                frame.sector_id,
                frame.schema_version,
                frame.config_hash,
                frame.fallback_tier,
                1 if frame.ood_rejected else 0,
                1 if frame.valid_mask else 0,
                json.dumps(frame.to_dict(), sort_keys=True),
                now_iso,
            ),
        )
        return int(cursor.lastrowid)


def query_ledger_records(
    store: TugWalStore,
    query_filter: LedgerQueryFilter,
    *,
    active_config_hash: str,
) -> LedgerSummaryReport:
    """Query archived feature ledger records with deterministic ordering and tier aggregation."""
    if query_filter.limit <= 0:
        raise InvalidPayloadError("Ledger query limit must be positive.")

    clauses: list[str] = []
    params: list[Any] = []
    target_hash = active_config_hash if query_filter.only_active_epoch else query_filter.config_hash
    if target_hash:
        clauses.append("config_hash = ?")
        params.append(target_hash)
    if query_filter.fallback_tier:
        clauses.append("fallback_tier = ?")
        params.append(query_filter.fallback_tier)

    where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
    sql = (
        "SELECT ledger_id, request_id, vessel_imo, sector_id, schema_version, config_hash, "
        "fallback_tier, ood_rejected, valid_mask, frame_json, created_at_utc "
        f"FROM tug_feature_ledger {where_sql} "
        "ORDER BY ledger_id DESC LIMIT ?"
    )
    params.append(int(query_filter.limit))
    rows = store.connection.execute(sql, tuple(params)).fetchall()

    records: list[LedgerArchiveRecord] = []
    tier_dist: dict[str, int] = {}
    valid_count = 0
    ood_count = 0

    for row in rows:
        rec = LedgerArchiveRecord(
            ledger_id=int(row["ledger_id"]),
            request_id=str(row["request_id"]),
            vessel_imo=str(row["vessel_imo"]),
            sector_id=str(row["sector_id"]),
            schema_version=str(row["schema_version"]),
            config_hash=str(row["config_hash"]),
            fallback_tier=str(row["fallback_tier"]),
            ood_rejected=bool(row["ood_rejected"]),
            valid_mask=bool(row["valid_mask"]),
            frame_payload=json.loads(row["frame_json"]),
            created_at_utc=str(row["created_at_utc"]),
        )
        records.append(rec)
        tier_dist[rec.fallback_tier] = tier_dist.get(rec.fallback_tier, 0) + 1
        if rec.valid_mask:
            valid_count += 1
        if rec.ood_rejected:
            ood_count += 1

    return LedgerSummaryReport(
        active_config_hash=active_config_hash,
        total_records=len(records),
        valid_records=valid_count,
        ood_rejected_records=ood_count,
        tier_distribution=tier_dist,
        cache_hit=False,
        records=tuple(records),
    )


def export_ledger_atomically(
    store: TugWalStore,
    export_path: Path | str,
    summary: LedgerSummaryReport,
) -> LedgerExportResult:
    """Export ledger summary atomically via NamedTemporaryFile and os.replace."""
    payload = {
        "exported_at_utc": utc_now_iso(),
        "storage_mode": store.storage_mode,
        "summary": summary.to_dict(),
    }
    dest = atomic_write_json(export_path, payload)
    return LedgerExportResult(
        export_path=str(dest),
        exported_count=summary.total_records,
        active_config_hash=summary.active_config_hash,
        storage_mode=store.storage_mode,
    )
