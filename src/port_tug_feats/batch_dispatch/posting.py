"""Durable batch intent records and exactly-once ledger posting.

Tables (created by ``TugWalStore`` migration):

* ``batch_submissions`` — one row per client ``batch_id`` with payload fingerprint,
  lifecycle status, adjudication counters, and the serialized receipt.
* ``batch_postings`` — one row per ``(batch_id, request_id)`` intended vessel,
  holding the planned frame JSON and the resulting ``ledger_id`` / status.
* ``tug_feature_ledger`` gains ``batch_id`` and a partial unique index
  ``(batch_id, request_id)`` so retries can never double-post a vessel.

Every per-entry ledger write is its own ``BEGIN IMMEDIATE`` transaction with an
existence check on the unique key, so an interruption between entries leaves a
resumable PENDING trail and a retry converges to exactly one ledger row per
intended vessel.
"""

from __future__ import annotations

import json
from typing import Any, Callable

from port_tug_feats.berth_batch_pack.contracts import PackedFeatureFrame
from port_tug_feats.core.tug_wal_store import TugWalStore, utc_now_iso
from port_tug_feats.batch_dispatch.contracts import (
    ENTRY_PENDING,
    ENTRY_POSTED,
    ENTRY_SKIPPED_MASKED,
    STATUS_RECEIVED,
)


def _now() -> str:
    return utc_now_iso()


def get_submission_row(store: TugWalStore, batch_id: str) -> Any | None:
    return store.connection.execute(
        "SELECT * FROM batch_submissions WHERE batch_id = ?", (batch_id,)
    ).fetchone()


def create_submission_intent(
    store: TugWalStore,
    *,
    batch_id: str,
    payload_fingerprint: str,
    payload_json: str,
    slots: tuple[Any, ...],
) -> bool:
    """Insert the submission row and one PENDING posting row per slot.

    Returns ``True`` when a new submission was created, ``False`` when the
    ``batch_id`` already existed (idempotent retry).
    """
    now = _now()
    with store.begin_immediate() as conn:
        existing = conn.execute(
            "SELECT batch_id FROM batch_submissions WHERE batch_id = ?", (batch_id,)
        ).fetchone()
        if existing is None:
            conn.execute(
                """
                INSERT INTO batch_submissions (
                    batch_id, payload_fingerprint, payload_json, status,
                    total_slots, valid_count, posted_count, pending_count,
                    duplicate_skipped_count, reused_count, recomputed_count,
                    deferred_count, created_at_utc, updated_at_utc
                ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, 0, 0, 0, 0, ?, ?)
                """,
                (
                    batch_id,
                    payload_fingerprint,
                    payload_json,
                    STATUS_RECEIVED,
                    len(slots),
                    sum(1 for s in slots if getattr(s, "valid_mask", True)),
                    sum(1 for s in slots if getattr(s, "valid_mask", True)),
                    now,
                    now,
                ),
            )
        for slot in slots:
            req_id = slot.request_id
            conn.execute(
                """
                INSERT OR IGNORE INTO batch_postings (
                    batch_id, request_id, vessel_imo, sector_id,
                    schema_version, config_hash, fallback_tier, valid_mask,
                    status, action, attempt_count, frame_json,
                    created_at_utc, updated_at_utc
                ) VALUES (?, ?, ?, ?, '', '', '', ?, ?, 'planned', 0, '{}', ?, ?)
                """,
                (
                    batch_id,
                    req_id,
                    slot.vessel_imo,
                    slot.sector_id,
                    1 if slot.valid_mask else 0,
                    ENTRY_SKIPPED_MASKED if not slot.valid_mask else ENTRY_PENDING,
                    now,
                    now,
                ),
            )
    return existing is None


def mark_submission_status(store: TugWalStore, batch_id: str, status: str, **fields: Any) -> None:
    if not fields and status is None:
        return
    sets = ["status = ?", "updated_at_utc = ?"]
    params: list[Any] = [status, _now()]
    column_map = {
        "caliber_epoch_version": "caliber_epoch_version",
        "caliber_schema_version": "caliber_schema_version",
        "caliber_config_hash": "caliber_config_hash",
        "posted_count": "posted_count",
        "pending_count": "pending_count",
        "duplicate_skipped_count": "duplicate_skipped_count",
        "reused_count": "reused_count",
        "recomputed_count": "recomputed_count",
        "deferred_count": "deferred_count",
        "error_code": "error_code",
        "error_message": "error_message",
        "receipt_json": "receipt_json",
    }
    for key, column in column_map.items():
        if key in fields:
            sets.append(f"{column} = ?")
            params.append(fields[key])
    params.append(batch_id)
    with store.begin_immediate() as conn:
        conn.execute(f"UPDATE batch_submissions SET {', '.join(sets)} WHERE batch_id = ?", tuple(params))


def plan_entry_from_frame(
    store: TugWalStore,
    batch_id: str,
    frame: PackedFeatureFrame,
    *,
    action: str,
    status: str = ENTRY_PENDING,
) -> None:
    """Record the adjudicated frame payload/caliber on its posting row."""
    now = _now()
    with store.begin_immediate() as conn:
        conn.execute(
            """
            UPDATE batch_postings SET
                vessel_imo = ?, sector_id = ?, schema_version = ?, config_hash = ?,
                fallback_tier = ?, valid_mask = ?, action = ?, status = ?,
                frame_json = ?, updated_at_utc = ?
            WHERE batch_id = ? AND request_id = ?
            """,
            (
                frame.vessel_imo,
                frame.sector_id,
                frame.schema_version,
                frame.config_hash,
                frame.fallback_tier,
                1 if frame.valid_mask else 0,
                action,
                status,
                json.dumps(frame.to_dict(), sort_keys=True),
                now,
                batch_id,
                frame.request_id,
            ),
        )


def list_posting_rows(store: TugWalStore, batch_id: str) -> list[Any]:
    return list(
        store.connection.execute(
            "SELECT * FROM batch_postings WHERE batch_id = ? ORDER BY rowid", (batch_id,)
        ).fetchall()
    )


def ledger_rows_for_batch(store: TugWalStore, batch_id: str) -> list[Any]:
    return list(
        store.connection.execute(
            "SELECT ledger_id, request_id, vessel_imo, schema_version, config_hash, "
            "fallback_tier, valid_mask FROM tug_feature_ledger WHERE batch_id = ? "
            "ORDER BY ledger_id",
            (batch_id,),
        ).fetchall()
    )


def post_entry(
    store: TugWalStore,
    batch_id: str,
    row: Any,
) -> tuple[int, bool]:
    """Post one PENDING posting row to the ledger idempotently.

    Returns ``(ledger_id, duplicate)`` where ``duplicate=True`` means the ledger
    row already existed (retry path) and no new row was inserted.
    """
    request_id = str(row["request_id"])
    frame_payload = json.loads(row["frame_json"] or "{}")
    now = _now()
    with store.begin_immediate() as conn:
        existing = conn.execute(
            "SELECT ledger_id FROM tug_feature_ledger WHERE batch_id = ? AND request_id = ?",
            (batch_id, request_id),
        ).fetchone()
        if existing is not None:
            ledger_id = int(existing["ledger_id"])
            conn.execute(
                """
                UPDATE batch_postings
                SET ledger_id = ?, status = ?, attempt_count = attempt_count + 1,
                    last_error = NULL, updated_at_utc = ?
                WHERE batch_id = ? AND request_id = ?
                """,
                (ledger_id, ENTRY_POSTED, now, batch_id, request_id),
            )
            return ledger_id, True

        cursor = conn.execute(
            """
            INSERT INTO tug_feature_ledger (
                request_id, vessel_imo, sector_id, schema_version, config_hash,
                fallback_tier, ood_rejected, valid_mask, frame_json,
                created_at_utc, batch_id
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                request_id,
                str(row["vessel_imo"]),
                str(row["sector_id"]),
                str(row["schema_version"]),
                str(row["config_hash"]),
                str(row["fallback_tier"]),
                1 if bool(frame_payload.get("ood_rejected", False)) else 0,
                int(row["valid_mask"]),
                row["frame_json"],
                now,
                batch_id,
            ),
        )
        ledger_id = int(cursor.lastrowid)
        conn.execute(
            """
            UPDATE batch_postings
            SET ledger_id = ?, status = ?, attempt_count = attempt_count + 1,
                last_error = NULL, updated_at_utc = ?
            WHERE batch_id = ? AND request_id = ?
            """,
            (ledger_id, ENTRY_POSTED, now, batch_id, request_id),
        )
        return ledger_id, False


def mark_entry_failed(store: TugWalStore, batch_id: str, request_id: str, message: str) -> None:
    with store.begin_immediate() as conn:
        conn.execute(
            "UPDATE batch_postings SET status = ?, last_error = ?, updated_at_utc = ? "
            "WHERE batch_id = ? AND request_id = ?",
            ("FAILED", message[:500], _now(), batch_id, request_id),
        )


def build_reconciliation(
    store: TugWalStore,
    batch_id: str,
    intended_request_ids: list[str],
    *,
    target_config_hash: str | None,
) -> dict[str, Any]:
    """Compare intended vessels against durable ledger rows for the batch."""
    ledger_rows = ledger_rows_for_batch(store, batch_id)
    by_request: dict[str, list[int]] = {}
    hashes: set[str] = set()
    for row in ledger_rows:
        by_request.setdefault(str(row["request_id"]), []).append(int(row["ledger_id"]))
        hashes.add(str(row["config_hash"]))

    intended = list(intended_request_ids)
    posted_ids = sorted(by_request)
    missing = [rid for rid in intended if rid not in by_request]
    extra = [rid for rid in posted_ids if rid not in set(intended)]
    duplicates = {rid: ids for rid, ids in by_request.items() if len(ids) > 1}
    uniform_caliber = bool(target_config_hash) and hashes == {target_config_hash}
    matched = not missing and not extra and not duplicates and uniform_caliber and bool(intended)
    return {
        "batch_id": batch_id,
        "intended_count": len(intended),
        "ledger_row_count": len(ledger_rows),
        "posted_request_count": len(by_request),
        "missing_request_ids": missing,
        "extra_request_ids": extra,
        "duplicate_requests": duplicates,
        "ledger_config_hashes": sorted(hashes),
        "uniform_config_hash": uniform_caliber,
        "target_config_hash": target_config_hash,
        "matched": matched,
    }


PostHook = Callable[[str, str, int], None]
