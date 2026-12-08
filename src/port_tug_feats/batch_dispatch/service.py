"""Batch dispatch orchestration: submit -> build -> adjudicate -> idempotent post -> receipt.

This is the durability and consistency layer for "拖轮助泊批量构帧".  It gives
every submission a client-stable ``batch_id``, records the intended vessel set
before any work, posts each vessel exactly once through a unique
``(batch_id, request_id)`` constraint, adjudicates already-computed frames
against a concurrent contract rollback, and returns a reconciled receipt that
can be read back from the ledger.
"""

from __future__ import annotations

import itertools
import json
import threading
import uuid
from typing import Any, Callable

from port_tug_feats.berth_batch_pack.contracts import (
    BerthingBatchRequest,
    PackedBatchResult,
    PackedFeatureFrame,
)
from port_tug_feats.batch_dispatch.adjudicator import adjudicate_round
from port_tug_feats.batch_dispatch.contracts import (
    ACTION_DEFERRED,
    ACTION_REUSED,
    BatchDispatchOutcome,
    BatchReceipt,
    BatchSubmitRequest,
    FaultPolicy,
    SlotDecision,
    STATUS_COMPLETED,
    STATUS_FAILED,
    STATUS_INTERRUPTED,
    STATUS_PARTIAL,
    STATUS_POSTING,
    STATUS_BUILDING,
    ENTRY_PENDING,
    ENTRY_POSTED,
    ENTRY_SKIPPED_MASKED,
    ENTRY_DEFERRED,
)
from port_tug_feats.batch_dispatch.payload import parse_assemble_payload
from port_tug_feats.batch_dispatch import posting as pg
from port_tug_feats.core.bounded_cache import canonical_fingerprint
from port_tug_feats.core.tug_wal_store import (
    BatchConflictError,
    BatchNotFoundError,
    BatchPostingInterrupted,
    EpochSnapshot,
    PortTugError,
    TugWalStore,
    utc_now_iso,
)
from port_tug_feats.berth_batch_pack.service import BerthBatchPackService
from port_tug_feats.tug_feat_ledger.service import TugFeatLedgerService


class BatchDispatchService:
    """Thread-safe batch submission, caliber adjudication, retry, and receipt query."""

    def __init__(
        self,
        store: TugWalStore,
        batch_pack: BerthBatchPackService,
        ledger_service: TugFeatLedgerService | None = None,
    ) -> None:
        self._store = store
        self._pack = batch_pack
        self._ledger = ledger_service
        self._lock = threading.RLock()
        self._id_seq = itertools.count(1)

    # ------------------------------------------------------------------ public

    def submit(
        self,
        request: BatchSubmitRequest,
    ) -> BatchDispatchOutcome:
        return self.submit_payload(
            request.payload,
            batch_id=request.batch_id,
            fault=request.fault,
            on_slot_built=request.on_slot_built,
        )

    def submit_payload(
        self,
        payload: dict[str, Any],
        *,
        batch_id: str | None = None,
        fault: FaultPolicy | dict[str, Any] | None = None,
        on_slot_built: Callable[[int, Any, PackedFeatureFrame], None] | None = None,
    ) -> BatchDispatchOutcome:
        policy = fault if isinstance(fault, FaultPolicy) else FaultPolicy.from_dict(fault)
        with self._lock:
            parsed = parse_assemble_payload(payload)
            bid = self._resolve_batch_id(batch_id, payload)
            fingerprint = canonical_fingerprint(payload)
            existing = pg.get_submission_row(self._store, bid)
            if existing is not None:
                if str(existing["payload_fingerprint"]) != fingerprint:
                    raise BatchConflictError(
                        f"batch_id '{bid}' was already submitted with a different payload.",
                        details={"batch_id": bid},
                    )
                # Idempotent retry of the same batch: resume durable posting when
                # plans exist, otherwise re-run build/adjudication (e.g. a prior
                # build failure such as a lineage cycle).
                return self.retry_batch(bid, fault=policy)

            payload_json = json.dumps(payload, sort_keys=True, ensure_ascii=False, default=str)
            pg.create_submission_intent(
                self._store,
                batch_id=bid,
                payload_fingerprint=fingerprint,
                payload_json=payload_json,
                slots=parsed.slots,
            )
            return self._run_pipeline(bid, parsed, policy, on_slot_built)

    def retry_batch(
        self,
        batch_id: str,
        *,
        fault: FaultPolicy | dict[str, Any] | None = None,
    ) -> BatchDispatchOutcome:
        policy = fault if isinstance(fault, FaultPolicy) else FaultPolicy.from_dict(fault)
        with self._lock:
            row = pg.get_submission_row(self._store, batch_id)
            if row is None:
                raise BatchNotFoundError(f"Unknown batch_id '{batch_id}'.", details={"batch_id": batch_id})
            payload = json.loads(str(row["payload_json"]))
            parsed = parse_assemble_payload(payload)
            postings = pg.list_posting_rows(self._store, batch_id)
            needs_rebuild = str(row["status"]) in (STATUS_BUILDING, STATUS_FAILED, "RECEIVED") or any(
                (r["frame_json"] in ("", "{}")) and int(r["valid_mask"]) == 1
                and str(r["status"]) not in (ENTRY_POSTED, ENTRY_SKIPPED_MASKED)
                for r in postings
            )
            if needs_rebuild:
                on_slot_built = None
                return self._run_pipeline(batch_id, parsed, policy, on_slot_built)
            return self._resume(batch_id, parsed, policy)

    def get_receipt(self, batch_id: str) -> BatchReceipt:
        with self._lock:
            row = pg.get_submission_row(self._store, batch_id)
            if row is None:
                raise BatchNotFoundError(f"Unknown batch_id '{batch_id}'.", details={"batch_id": batch_id})
            return self._build_receipt_from_rows(row)

    def reconcile(self, batch_id: str) -> dict[str, Any]:
        receipt = self.get_receipt(batch_id)
        return receipt.reconciliation

    # --------------------------------------------------------------- internals

    def _resolve_batch_id(self, batch_id: str | None, payload: dict[str, Any]) -> str:
        candidate = batch_id or payload.get("batch_id")
        if candidate:
            bid = str(candidate).strip()
            if bid:
                return bid
        return f"BATCH-{utc_now_iso().replace(':', '').replace('-', '')}-{uuid.uuid4().hex[:10]}"

    def _active_caliber(self) -> EpochSnapshot:
        return self._store.epoch_bus.current()

    def _rebuild_slot_under_caliber(
        self,
        parsed: Any,
        request_id: str,
        caliber: EpochSnapshot,
    ) -> PackedFeatureFrame:
        slot = next((s for s in parsed.slots if s.request_id == request_id), None)
        if slot is None:
            raise KeyError(f"slot {request_id} not found in batch")
        return self._pack.pack_single(
            slot,
            parsed.telemetry_frames,
            lineage_edges=parsed.lineage_edges,
            caliber=caliber,
        )

    def _run_pipeline(
        self,
        bid: str,
        parsed: Any,
        fault: FaultPolicy | None,
        on_slot_built: Callable[[int, Any, PackedFeatureFrame], None] | None,
    ) -> BatchDispatchOutcome:
        pg.mark_submission_status(self._store, bid, STATUS_BUILDING)
        batch_request = BerthingBatchRequest(
            slots=parsed.slots,
            telemetry_frames=parsed.telemetry_frames,
            lineage_edges=parsed.lineage_edges,
            on_slot_built=on_slot_built,
        )
        try:
            packed = self._pack.pack_batch(batch_request)
        except PortTugError as exc:
            pg.mark_submission_status(
                self._store,
                bid,
                STATUS_FAILED,
                error_code=exc.code,
                error_message=str(exc),
            )
            raise

        # Adjudicate against the active caliber, converging across at most a few
        # concurrent epoch advances.  Only mismatched slots are rebuilt.
        round_result = None
        for _round in range(3):
            caliber = self._active_caliber()
            round_result = adjudicate_round(
                packed,
                caliber,
                rebuild_slot=lambda rid, cal=caliber: self._rebuild_slot_under_caliber(parsed, rid, cal),
            )
            packed = round_result.packed
            if not round_result.mismatch_remaining and not round_result.deferred_ids:
                break
            if not round_result.mismatch_remaining:
                # Deferred frames failed rebuild; no point re-rounding for them.
                break

        assert round_result is not None
        caliber = round_result.target
        decisions_by_id = {d.request_id: d for d in round_result.decisions}

        pg.mark_submission_status(
            self._store,
            bid,
            STATUS_POSTING,
            caliber_epoch_version=caliber.epoch_version,
            caliber_schema_version=caliber.schema_version,
            caliber_config_hash=caliber.config_hash,
            reused_count=round_result.reused_count,
            recomputed_count=round_result.recomputed_count,
            deferred_count=len(round_result.deferred_ids),
        )

        # Persist planned frame payloads for every publishable (non-deferred) frame.
        for frame in round_result.packed.frames:
            decision = decisions_by_id.get(frame.request_id)
            action = decision.action if decision is not None else ACTION_REUSED
            if not frame.valid_mask and not parsed.include_masked:
                pg.plan_entry_from_frame(
                    self._store, bid, frame, action=action, status=ENTRY_SKIPPED_MASKED
                )
            else:
                pg.plan_entry_from_frame(self._store, bid, frame, action=action, status=ENTRY_PENDING)

        for deferred_id in round_result.deferred_ids:
            pg.mark_entry_failed(
                self._store,
                bid,
                deferred_id,
                next((d.detail for d in round_result.decisions if d.request_id == deferred_id), "deferred"),
            )
            with self._store.begin_immediate() as conn:
                conn.execute(
                    "UPDATE batch_postings SET status = ?, updated_at_utc = ? "
                    "WHERE batch_id = ? AND request_id = ?",
                    (ENTRY_DEFERRED, utc_now_iso(), bid, deferred_id),
                )

        outcome = self._post_pending_entries(bid, parsed, fault, adjudication=round_result)
        outcome_packed = round_result.packed
        receipt = self._finalize_receipt(bid, parsed, outcome, packed=outcome_packed)
        if self._ledger is not None:
            self._ledger.clear_query_cache()
        return BatchDispatchOutcome(receipt=receipt, packed=outcome_packed)

    def _resume(
        self,
        bid: str,
        parsed: Any,
        fault: FaultPolicy | None,
    ) -> BatchDispatchOutcome:
        """Resume posting for an existing batch (retry / idempotent re-submit)."""
        outcome = self._post_pending_entries(bid, parsed, fault, adjudication=None)
        receipt = self._finalize_receipt(bid, parsed, outcome, packed=None)
        if self._ledger is not None:
            self._ledger.clear_query_cache()
        return BatchDispatchOutcome(receipt=receipt, packed=None)

    def _post_pending_entries(
        self,
        bid: str,
        parsed: Any,
        fault: FaultPolicy | None,
        *,
        adjudication: Any,
    ) -> dict[str, Any]:
        ledger_ids: list[int] = []
        duplicate_count = 0
        posted_this_run = 0
        interrupted = False
        interrupt_message: str | None = None
        entry_errors: list[str] = []

        rows = pg.list_posting_rows(self._store, bid)
        for row in rows:
            status = str(row["status"])
            if status == ENTRY_SKIPPED_MASKED:
                continue
            if status == ENTRY_POSTED and row["ledger_id"] is not None:
                # Verify the durable ledger row still exists; count as verified.
                exists = self._store.connection.execute(
                    "SELECT 1 FROM tug_feature_ledger WHERE ledger_id = ? AND batch_id = ?",
                    (int(row["ledger_id"]), bid),
                ).fetchone()
                if exists is not None:
                    ledger_ids.append(int(row["ledger_id"]))
                    continue
            try:
                ledger_id, duplicate = pg.post_entry(self._store, bid, row)
            except Exception as exc:  # noqa: BLE001 - keep posting the rest of the batch
                pg.mark_entry_failed(self._store, bid, str(row["request_id"]), f"{type(exc).__name__}: {exc}")
                entry_errors.append(f"{row['request_id']}: {exc}")
                continue
            ledger_ids.append(ledger_id)
            posted_this_run += 1
            if duplicate:
                duplicate_count += 1
            if fault is not None and fault.after_entries is not None and posted_this_run >= fault.after_entries:
                interrupted = True
                interrupt_message = fault.error_message
                break

        return {
            "ledger_ids": ledger_ids,
            "duplicate_count": duplicate_count,
            "interrupted": interrupted,
            "interrupt_message": interrupt_message,
            "entry_errors": entry_errors,
            "adjudication": adjudication,
        }

    def _finalize_receipt(
        self,
        bid: str,
        parsed: Any,
        outcome: dict[str, Any],
        *,
        packed: PackedBatchResult | None,
    ) -> BatchReceipt:
        row = pg.get_submission_row(self._store, bid)
        postings = pg.list_posting_rows(self._store, bid)
        # Everything except explicitly masked padding slots is meant to reach the
        # ledger (include_masked batches post masked rows as well).
        intended_ids = [
            str(r["request_id"]) for r in postings if str(r["status"]) != ENTRY_SKIPPED_MASKED
        ]
        target_hash = str(row["caliber_config_hash"]) if row["caliber_config_hash"] else (
            packed.config_hash if packed is not None else self._active_caliber().config_hash
        )
        reconciliation = pg.build_reconciliation(
            self._store, bid, intended_ids, target_config_hash=target_hash
        )

        posted_rows = [r for r in postings if str(r["status"]) == ENTRY_POSTED]
        skipped_rows = [r for r in postings if str(r["status"]) == ENTRY_SKIPPED_MASKED]
        pending_rows = [
            r for r in postings if str(r["status"]) in (ENTRY_PENDING, ENTRY_DEFERRED, "FAILED")
        ]
        ledger_ids = tuple(sorted({int(r["ledger_id"]) for r in posted_rows if r["ledger_id"] is not None}))

        decisions = self._build_decisions(postings, outcome.get("adjudication"))
        interrupted = bool(outcome["interrupted"])
        has_failure = bool(pending_rows) or bool(outcome["entry_errors"])
        if interrupted:
            status = STATUS_INTERRUPTED
        elif has_failure:
            status = STATUS_PARTIAL
        else:
            status = STATUS_COMPLETED

        receipt = BatchReceipt(
            batch_id=bid,
            status=status,
            payload_fingerprint=str(row["payload_fingerprint"]),
            caliber_epoch_version=row["caliber_epoch_version"],
            caliber_schema_version=str(row["caliber_schema_version"]) if row["caliber_schema_version"] else None,
            caliber_config_hash=target_hash,
            total_slots=int(row["total_slots"]),
            valid_count=int(row["valid_count"]),
            padded_count=sum(1 for s in parsed.slots if not s.valid_mask),
            posted_count=len(posted_rows),
            skipped_masked_count=len(skipped_rows),
            pending_count=len(pending_rows),
            duplicate_skipped_count=int(outcome["duplicate_count"]),
            reused_count=int(row["reused_count"] or 0),
            recomputed_count=int(row["recomputed_count"] or 0),
            deferred_count=int(row["deferred_count"] or 0) or sum(
                1 for r in pending_rows if str(r["status"]) == ENTRY_DEFERRED
            ),
            ledger_ids=ledger_ids,
            decisions=tuple(decisions),
            reconciliation=reconciliation,
            created_at_utc=str(row["created_at_utc"]),
            updated_at_utc=utc_now_iso(),
            error_code="PTF_BATCH_POSTING_INTERRUPTED" if interrupted else None,
            error_message=outcome.get("interrupt_message") or ("; ".join(outcome["entry_errors"]) or None),
            interrupted=interrupted,
        )

        pg.mark_submission_status(
            self._store,
            bid,
            status,
            posted_count=len(posted_rows),
            pending_count=len(pending_rows),
            duplicate_skipped_count=receipt.duplicate_skipped_count,
            receipt_json=json.dumps(receipt.to_dict(), sort_keys=True, ensure_ascii=False),
            error_code=receipt.error_code,
            error_message=receipt.error_message,
        )
        return receipt

    def _build_decisions(
        self,
        postings: list[Any],
        adjudication: Any,
    ) -> list[SlotDecision]:
        adj_by_id: dict[str, SlotDecision] = {}
        if adjudication is not None:
            for decision in adjudication.decisions:
                adj_by_id[decision.request_id] = decision
        decisions: list[SlotDecision] = []
        for r in postings:
            rid = str(r["request_id"])
            adj = adj_by_id.get(rid)
            status = str(r["status"])
            ledger_id = int(r["ledger_id"]) if r["ledger_id"] is not None else None
            if adj is not None:
                decisions.append(
                    SlotDecision(
                        request_id=rid,
                        vessel_imo=str(r["vessel_imo"]),
                        action=adj.action,
                        from_config_hash=adj.from_config_hash,
                        config_hash=str(r["config_hash"]) or adj.config_hash,
                        schema_version=str(r["schema_version"]) or adj.schema_version,
                        fallback_tier=str(r["fallback_tier"]) or adj.fallback_tier,
                        status=status,
                        ledger_id=ledger_id,
                        duplicate=bool(adj.duplicate),
                        detail=adj.detail,
                    )
                )
            else:
                decisions.append(
                    SlotDecision(
                        request_id=rid,
                        vessel_imo=str(r["vessel_imo"]),
                        action=str(r["action"]) if r["action"] else ACTION_REUSED,
                        from_config_hash=str(r["config_hash"]),
                        config_hash=str(r["config_hash"]),
                        schema_version=str(r["schema_version"]),
                        fallback_tier=str(r["fallback_tier"]),
                        status=status,
                        ledger_id=ledger_id,
                    )
                )
        return decisions

    def _build_receipt_from_rows(self, row: Any) -> BatchReceipt:
        bid = str(row["batch_id"])
        postings = pg.list_posting_rows(self._store, bid)
        ledger_rows = pg.ledger_rows_for_batch(self._store, bid)
        intended = [
            str(r["request_id"]) for r in postings if str(r["status"]) != ENTRY_SKIPPED_MASKED
        ]
        target_hash = str(row["caliber_config_hash"]) if row["caliber_config_hash"] else None
        reconciliation = pg.build_reconciliation(self._store, bid, intended, target_config_hash=target_hash)
        posted_rows = [r for r in postings if str(r["status"]) == ENTRY_POSTED]
        skipped_rows = [r for r in postings if str(r["status"]) == ENTRY_SKIPPED_MASKED]
        pending_rows = [r for r in postings if str(r["status"]) in (ENTRY_PENDING, ENTRY_DEFERRED, "FAILED")]
        decisions = self._build_decisions(postings, None)
        status = str(row["status"])
        return BatchReceipt(
            batch_id=bid,
            status=status,
            payload_fingerprint=str(row["payload_fingerprint"]),
            caliber_epoch_version=row["caliber_epoch_version"],
            caliber_schema_version=str(row["caliber_schema_version"]) if row["caliber_schema_version"] else None,
            caliber_config_hash=target_hash,
            total_slots=int(row["total_slots"]),
            valid_count=int(row["valid_count"]),
            padded_count=int(row["total_slots"]) - int(row["valid_count"]),
            posted_count=len(posted_rows),
            skipped_masked_count=len(skipped_rows),
            pending_count=len(pending_rows),
            duplicate_skipped_count=int(row["duplicate_skipped_count"] or 0),
            reused_count=int(row["reused_count"] or 0),
            recomputed_count=int(row["recomputed_count"] or 0),
            deferred_count=int(row["deferred_count"] or 0),
            ledger_ids=tuple(int(r["ledger_id"]) for r in posted_rows if r["ledger_id"] is not None),
            decisions=tuple(decisions),
            reconciliation=reconciliation,
            created_at_utc=str(row["created_at_utc"]),
            updated_at_utc=str(row["updated_at_utc"]),
            error_code=str(row["error_code"]) if row["error_code"] else None,
            error_message=str(row["error_message"]) if row["error_message"] else None,
            interrupted=(status == STATUS_INTERRUPTED),
        )
