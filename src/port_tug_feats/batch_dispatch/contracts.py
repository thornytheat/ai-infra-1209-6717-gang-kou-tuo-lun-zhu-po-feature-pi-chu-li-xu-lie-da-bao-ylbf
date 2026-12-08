"""Contracts for idempotent batch submission, receipts, and caliber adjudication."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Callable


# Batch lifecycle statuses persisted in ``batch_submissions.status``.
STATUS_RECEIVED = "RECEIVED"
STATUS_BUILDING = "BUILDING"
STATUS_POSTING = "POSTING"
STATUS_COMPLETED = "COMPLETED"
STATUS_PARTIAL = "PARTIAL"
STATUS_INTERRUPTED = "INTERRUPTED"
STATUS_FAILED = "FAILED"

# Per-entry posting statuses in ``batch_postings.status``.
ENTRY_PENDING = "PENDING"
ENTRY_POSTED = "POSTED"
ENTRY_SKIPPED_MASKED = "SKIPPED_MASKED"
ENTRY_DEFERRED = "DEFERRED"
ENTRY_FAILED = "FAILED"

# Adjudication actions for already-computed frames.
ACTION_REUSED = "reused"          # frame config_hash == active caliber hash
ACTION_RECOMPUTED = "recomputed"  # rebuilt under the active caliber pin
ACTION_SKIPPED_MASKED = "skipped_masked"
ACTION_DEFERRED = "deferred"      # could not be aligned to the active caliber


@dataclass(frozen=True)
class FaultPolicy:
    """Deterministic fault injection for receipt/posting interruption replay.

    ``after_entries`` commits ``N`` per-entry ledger transactions and then raises
    ``BatchPostingInterrupted`` from the posting loop (the committed entries are
    durable; the remainder stay PENDING for retry).  This models a lost receipt
    / process interruption between ledger commits without weakening the
    exactly-once ledger guarantee.
    """

    after_entries: int | None = None
    error_message: str = "injected ledger receipt interruption"

    @classmethod
    def from_dict(cls, raw: dict[str, Any] | None) -> "FaultPolicy | None":
        if not isinstance(raw, dict) or not raw:
            return None
        after = raw.get("after_entries", raw.get("after"))
        if after is None:
            return None
        if isinstance(after, bool) or not isinstance(after, int) or after < 0:
            raise ValueError("fault.after_entries must be a non-negative integer")
        return cls(after_entries=after, error_message=str(raw.get("message", cls.error_message)))


@dataclass(frozen=True)
class BatchSubmitRequest:
    """A batch submission envelope: raw JSON-ish payload plus idempotency/fault controls."""

    payload: dict[str, Any]
    batch_id: str | None = None
    fault: FaultPolicy | None = None
    on_slot_built: Callable[[int, Any, Any], None] | None = None


@dataclass(frozen=True)
class SlotDecision:
    """Adjudication and posting outcome for one submitted vessel slot."""

    request_id: str
    vessel_imo: str
    action: str
    from_config_hash: str
    config_hash: str
    schema_version: str
    fallback_tier: str
    status: str
    ledger_id: int | None = None
    duplicate: bool = False
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "request_id": self.request_id,
            "vessel_imo": self.vessel_imo,
            "action": self.action,
            "from_config_hash": self.from_config_hash,
            "config_hash": self.config_hash,
            "schema_version": self.schema_version,
            "fallback_tier": self.fallback_tier,
            "status": self.status,
            "ledger_id": self.ledger_id,
            "duplicate": self.duplicate,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class BatchReceipt:
    """Durable receipt for a batch submission and its ledger reconciliation."""

    batch_id: str
    status: str
    payload_fingerprint: str
    caliber_epoch_version: int | None
    caliber_schema_version: str | None
    caliber_config_hash: str | None
    total_slots: int
    valid_count: int
    padded_count: int
    posted_count: int
    skipped_masked_count: int
    pending_count: int
    duplicate_skipped_count: int
    reused_count: int
    recomputed_count: int
    deferred_count: int
    ledger_ids: tuple[int, ...]
    decisions: tuple[SlotDecision, ...]
    reconciliation: dict[str, Any]
    created_at_utc: str
    updated_at_utc: str
    error_code: str | None = None
    error_message: str | None = None
    interrupted: bool = False

    def to_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "status": self.status,
            "payload_fingerprint": self.payload_fingerprint,
            "caliber": {
                "epoch_version": self.caliber_epoch_version,
                "schema_version": self.caliber_schema_version,
                "config_hash": self.caliber_config_hash,
            },
            "total_slots": self.total_slots,
            "valid_count": self.valid_count,
            "padded_count": self.padded_count,
            "posted_count": self.posted_count,
            "skipped_masked_count": self.skipped_masked_count,
            "pending_count": self.pending_count,
            "duplicate_skipped_count": self.duplicate_skipped_count,
            "adjudication": {
                "reused_count": self.reused_count,
                "recomputed_count": self.recomputed_count,
                "deferred_count": self.deferred_count,
                "decisions": [d.to_dict() for d in self.decisions],
            },
            "ledger_ids": list(self.ledger_ids),
            "reconciliation": dict(self.reconciliation),
            "created_at_utc": self.created_at_utc,
            "updated_at_utc": self.updated_at_utc,
            "interrupted": self.interrupted,
            "error": (
                {"code": self.error_code, "message": self.error_message}
                if self.error_code or self.error_message
                else None
            ),
        }


@dataclass(frozen=True)
class BatchDispatchOutcome:
    """Returned by the dispatch service: receipt plus the adjudicated packed batch."""

    receipt: BatchReceipt
    packed: Any = None  # PackedBatchResult (avoid circular import at module load)

    def to_dict(self) -> dict[str, Any]:
        data = self.receipt.to_dict()
        if self.packed is not None:
            data["assembled"] = self.packed.to_dict()
        return data


@dataclass(frozen=True)
class ParsedBatchPayload:
    """Normalized payload parsed from a raw JSON-ish batch submission."""

    slots: tuple[Any, ...]
    telemetry_frames: list[dict[str, Any]]
    lineage_edges: dict[str, list[str]] | None
    include_masked: bool
    raw: dict[str, Any] = field(default_factory=dict)
