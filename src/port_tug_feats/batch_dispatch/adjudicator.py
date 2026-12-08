"""Caliber adjudication after a concurrent schema contract change.

A batch is built against the live epoch bus.  If an upgrade/rollback lands while
the batch is being assembled, frames built before the change carry the old
``config_hash`` while later frames carry the new one — the batch would otherwise
post under mixed calibers, violating the "same batch, same caliber" ledger rule.

The adjudicator does NOT recompute the whole batch.  It classifies every already
computed frame against the active caliber:

* ``reused``    — the frame's ``config_hash`` is exactly the active one (this is
                  the common rollback case: restoring a prior epoch restores the
                  same canonical config hash, so those results are still valid);
* ``recomputed``— the frame was built under a stale/transient contract and is
                  rebuilt per-slot under a pinned active snapshot;
* ``deferred``  — a mismatched frame could not be aligned (e.g. rebuild error);
                  it is excluded from this posting round and keeps a PENDING
                  audit record for retry.

Only the small set of mismatched slots is recomputed, so dispatch is not blocked
by a full-batch recalculation.
"""

from __future__ import annotations

from dataclasses import replace
from typing import Callable

from port_tug_feats.berth_batch_pack.contracts import PackedBatchResult, PackedFeatureFrame
from port_tug_feats.core.tug_wal_store import EpochSnapshot
from port_tug_feats.batch_dispatch.contracts import (
    ACTION_DEFERRED,
    ACTION_RECOMPUTED,
    ACTION_REUSED,
    ACTION_SKIPPED_MASKED,
    SlotDecision,
)


RebuildSlot = Callable[[str], PackedFeatureFrame]


class AdjudicationRound:
    """Result of one adjudication round against one active caliber snapshot."""

    def __init__(
        self,
        packed: PackedBatchResult,
        decisions: tuple[SlotDecision, ...],
        publishable: tuple[PackedFeatureFrame, ...],
        target: EpochSnapshot,
    ) -> None:
        self.packed = packed
        self.decisions = decisions
        self.publishable = publishable
        self.target = target

    @property
    def reused_count(self) -> int:
        return sum(1 for d in self.decisions if d.action == ACTION_REUSED)

    @property
    def recomputed_count(self) -> int:
        return sum(1 for d in self.decisions if d.action == ACTION_RECOMPUTED)

    @property
    def deferred_ids(self) -> tuple[str, ...]:
        return tuple(d.request_id for d in self.decisions if d.action == ACTION_DEFERRED)

    @property
    def mismatch_remaining(self) -> bool:
        """True when a publishable frame still does not bind the target hash."""
        return any(f.config_hash != self.target.config_hash for f in self.publishable if f.valid_mask)


def adjudicate_round(
    packed: PackedBatchResult,
    target: EpochSnapshot,
    rebuild_slot: RebuildSlot,
) -> AdjudicationRound:
    """Align ``packed`` to ``target`` by reusing matching frames and rebuilding the rest."""
    decisions: list[SlotDecision] = []
    publishable: list[PackedFeatureFrame] = []
    aligned_frames: list[PackedFeatureFrame] = []

    for frame in packed.frames:
        if not frame.valid_mask:
            decision = SlotDecision(
                request_id=frame.request_id,
                vessel_imo=frame.vessel_imo,
                action=ACTION_SKIPPED_MASKED,
                from_config_hash=frame.config_hash,
                config_hash=frame.config_hash,
                schema_version=frame.schema_version,
                fallback_tier=frame.fallback_tier,
                status="SKIPPED_MASKED",
                detail="masked padding slot is not posted",
            )
            decisions.append(decision)
            aligned_frames.append(frame)
            continue

        if frame.config_hash == target.config_hash:
            decisions.append(
                SlotDecision(
                    request_id=frame.request_id,
                    vessel_imo=frame.vessel_imo,
                    action=ACTION_REUSED,
                    from_config_hash=frame.config_hash,
                    config_hash=frame.config_hash,
                    schema_version=frame.schema_version,
                    fallback_tier=frame.fallback_tier,
                    status="PLANNED",
                    detail="already computed under the active caliber",
                )
            )
            publishable.append(frame)
            aligned_frames.append(frame)
            continue

        try:
            rebuilt = rebuild_slot(frame.request_id)
        except Exception as exc:  # noqa: BLE001 - adjudication must salvage the rest
            decisions.append(
                SlotDecision(
                    request_id=frame.request_id,
                    vessel_imo=frame.vessel_imo,
                    action=ACTION_DEFERRED,
                    from_config_hash=frame.config_hash,
                    config_hash=target.config_hash,
                    schema_version=target.schema_version,
                    fallback_tier=frame.fallback_tier,
                    status="DEFERRED",
                    detail=f"recompute failed: {type(exc).__name__}: {exc}",
                )
            )
            # Keep the original frame out of the publishable set; the posting
            # row stays PENDING/DEFERRED so a later retry covers this vessel.
            continue

        if rebuilt.config_hash != target.config_hash:
            decisions.append(
                SlotDecision(
                    request_id=frame.request_id,
                    vessel_imo=frame.vessel_imo,
                    action=ACTION_DEFERRED,
                    from_config_hash=frame.config_hash,
                    config_hash=rebuilt.config_hash,
                    schema_version=rebuilt.schema_version,
                    fallback_tier=rebuilt.fallback_tier,
                    status="DEFERRED",
                    detail=(
                        f"rebuilt frame hash {rebuilt.config_hash[:12]} does not match "
                        f"active caliber {target.config_hash[:12]}"
                    ),
                )
            )
            continue

        decisions.append(
            SlotDecision(
                request_id=frame.request_id,
                vessel_imo=rebuilt.vessel_imo,
                action=ACTION_RECOMPUTED,
                from_config_hash=frame.config_hash,
                config_hash=rebuilt.config_hash,
                schema_version=rebuilt.schema_version,
                fallback_tier=rebuilt.fallback_tier,
                status="PLANNED",
                detail="recomputed under pinned active caliber",
            )
        )
        publishable.append(rebuilt)
        aligned_frames.append(rebuilt)

    adjudicated = replace(
        packed,
        frames=tuple(aligned_frames),
        config_hash=target.config_hash,
        schema_version=target.schema_version,
    )
    return AdjudicationRound(
        packed=adjudicated,
        decisions=tuple(decisions),
        publishable=tuple(publishable),
        target=target,
    )
