"""Deterministic peak benchmark, shuffle/backfill equivalence fuzz, and fault replay.

This module powers the repository CLI subcommands ``bench``, ``fuzz`` and
``fault-replay`` (see ``python -m port_tug_feats.cli --help``) and can be used
directly by tests or harnesses:

* :func:`build_mixed_workload` generates long/short per-vessel AIS sequences
  and shuffled mixed batches matching the peak dispatch shape;
* :func:`run_benchmark` measures pack/submit throughput and peak RSS;
* :func:`run_fuzz` proves shuffled mixed runs plus post-outage backfill are
  value- and fallback-source identical to per-vessel single runs;
* :func:`run_fault_replay` exercises receipt-interrupt retry idempotency and
  concurrent contract-rollback caliber adjudication end to end.

Standard library only.
"""

from __future__ import annotations

import datetime as dt
import random
import resource
import time
from typing import Any

from port_tug_feats.batch_dispatch.contracts import FaultPolicy
from port_tug_feats.batch_dispatch.payload import parse_assemble_payload
from port_tug_feats.berth_batch_pack.contracts import BerthingBatchRequest
from port_tug_feats.server import PortTugRuntime
from port_tug_feats.tug_feat_vault import SchemaRollbackRequest, SchemaUpgradeRequest


SECTORS = (
    "BEILUN_ORE_TERMINAL",
    "CHUANSAN_CONTAINER",
    "MEISHAN_DEEP_BERTH",
    "DEFAULT_HARBOR_SECTOR",
)
REQUEST_TS = "2026-12-06T06:00:00Z"
# 2026-12-06T06:00:00Z as epoch seconds.
REQUEST_TS_EPOCH = 1796536800.0
NORMAL_LOGITS = [2.6, 1.0, 0.2, -0.5]
TARGET_SCHEMAS = ("v2", "v3", "v2", "v1")


def rss_mb() -> float:
    """Peak resident set size of this process in MiB (Linux ru_maxrss is KiB)."""
    return round(resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024.0, 2)


def make_frame(
    frame_id: str,
    imo: str,
    sector: str,
    age_sec: int,
    rng: random.Random,
    *,
    ood: bool = False,
) -> dict[str, Any]:
    """Build one AIS telemetry dict whose event time is ``age_sec`` before request."""
    ts = REQUEST_TS_EPOCH - max(0, age_sec)
    iso = dt.datetime.fromtimestamp(ts, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if ood:
        return {
            "frame_id": frame_id,
            "vessel_imo": imo,
            "tug_id": "UNKNOWN_TUG_X",
            "sector_id": sector,
            "event_ts": iso,
            "lat": 35.42,
            "lon": 125.91,
            "sog_kn": 31.5,
            "bollard_pull_kn": 1850.0,
            "vessel_draft_m": 29.5,
            "tidal_velocity_kn": 11.4,
            "draft_clearance_m": -1.2,
            "wind_drift_kn": 9.8,
            "tug_power_utilization": 1.65,
            "sector_congestion_ratio": 1.4,
            "class_logits": [0.15, 0.14, 0.12, 0.11],
        }
    return {
        "frame_id": frame_id,
        "vessel_imo": imo,
        "tug_id": f"TUG-{rng.randint(1, 30):02d}",
        "sector_id": sector,
        "event_ts": iso,
        "lat": round(29.9 + rng.uniform(-0.05, 0.05), 4),
        "lon": round(121.9 + rng.uniform(-0.1, 0.1), 4),
        "sog_kn": round(rng.uniform(2.0, 8.0), 2),
        "bollard_pull_kn": round(rng.uniform(480.0, 760.0), 1),
        "vessel_draft_m": round(rng.uniform(12.0, 18.0), 2),
        "tidal_velocity_kn": round(rng.uniform(1.2, 2.8), 2),
        "draft_clearance_m": round(rng.uniform(1.8, 2.8), 2),
        "wind_drift_kn": round(rng.uniform(0.4, 1.1), 2),
        "tug_power_utilization": round(rng.uniform(0.6, 0.9), 2),
        "sector_congestion_ratio": round(rng.uniform(0.45, 0.75), 2),
        "class_logits": list(NORMAL_LOGITS),
    }


def build_mixed_workload(
    vessels: int = 200,
    seed: int = 42,
    *,
    fmin: int = 6,
    fmax: int = 60,
    long_frac: float = 0.5,
    ood_frac: float = 0.0,
) -> dict[str, Any]:
    """Generate a shuffled long/short mixed workload.

    Returns ``{"slots": [...dict...], "frames": [...dict...], "by_vessel": {imo: [frames]},
    "partial": {imo: [frames]}, "slot_by_id": {...}}``.
    """
    rng = random.Random(seed)
    slots: list[dict[str, Any]] = []
    frames: list[dict[str, Any]] = []
    by_vessel: dict[str, list[dict[str, Any]]] = {}
    partial: dict[str, list[dict[str, Any]]] = {}
    slot_by_id: dict[str, dict[str, Any]] = {}

    for i in range(vessels):
        imo = f"IMO{9000000 + i}"
        sector = SECTORS[i % len(SECTORS)]
        request_id = f"PEAK-R{ i:06d}"
        target = TARGET_SCHEMAS[i % len(TARGET_SCHEMAS)]
        slot = {
            "request_id": request_id,
            "vessel_imo": imo,
            "sector_id": sector,
            "request_ts": REQUEST_TS,
            "source_schema": "v1",
            "target_schema": target,
            "valid_mask": True,
        }
        slots.append(slot)
        slot_by_id[request_id] = slot
        is_long = rng.random() < long_frac
        if is_long:
            lo = min(max(fmin, 8), fmax)
            if lo > fmax:
                lo = max(1, fmax // 2)
            nf = rng.randint(lo, max(lo, fmax))
        else:
            nf = rng.randint(1, max(1, min(6, fmax)))
        vessel_frames: list[dict[str, Any]] = []
        for j in range(nf):
            age = rng.choice([rng.randint(30, 280), rng.randint(320, 3500)])
            is_ood = ood_frac > 0 and rng.random() < ood_frac
            frame = make_frame(f"F-{i:05d}-{j:04d}", imo, sector, age, rng, ood=is_ood)
            vessel_frames.append(frame)
            frames.append(frame)
        by_vessel[request_id] = vessel_frames
        cut = max(1, len(vessel_frames) // 3)
        partial[request_id] = list(vessel_frames[:cut])

    rng.shuffle(frames)
    rng.shuffle(slots)
    return {
        "slots": slots,
        "frames": frames,
        "by_vessel": by_vessel,
        "partial": partial,
        "slot_by_id": slot_by_id,
        "seed": seed,
        "vessels": vessels,
    }


def _pack_payload(runtime: PortTugRuntime, slots: list[dict[str, Any]], frames: list[dict[str, Any]]) -> Any:
    parsed = parse_assemble_payload({"slots": slots, "telemetry_frames": frames})
    return runtime.batch_pack.pack_batch(
        BerthingBatchRequest(slots=parsed.slots, telemetry_frames=frames, lineage_edges=parsed.lineage_edges)
    )


def run_benchmark(
    vessels: int = 300,
    seed: int = 42,
    repeats: int = 5,
    *,
    fmin: int = 10,
    fmax: int = 60,
    cold: bool = False,
    mode: str = "pack",
    db_path: str = ":memory:",
) -> dict[str, Any]:
    """Measure best/median throughput for the mixed batch path and peak RSS."""
    workload = build_mixed_workload(vessels, seed, fmin=fmin, fmax=fmax)
    slots, frames = workload["slots"], workload["frames"]
    frame_count = len(frames)
    result: dict[str, Any] = {
        "command": "bench",
        "mode": mode,
        "vessels": vessels,
        "frames": frame_count,
        "frames_per_vessel": round(frame_count / max(1, vessels), 2),
        "seed": seed,
        "repeats": repeats,
        "cold": cold,
        "peak_rss_mb_start": rss_mb(),
    }

    if mode == "submit":
        return _bench_submit(result, workload, repeats, cold, db_path)

    if cold:
        timings: list[float] = []
        for _ in range(repeats):
            runtime = PortTugRuntime.build(db_path=db_path)
            t0 = time.perf_counter()
            packed = _pack_payload(runtime, slots, frames)
            timings.append(time.perf_counter() - t0)
            assert packed.valid_count == vessels
            runtime.store.close()
    else:
        runtime = PortTugRuntime.build(db_path=db_path)
        packed = _pack_payload(runtime, slots, frames)  # warm
        assert packed.valid_count == vessels
        timings = []
        for _ in range(repeats):
            t0 = time.perf_counter()
            _pack_payload(runtime, slots, frames)
            timings.append(time.perf_counter() - t0)
        result["cache_sizes"] = {
            "schema_adapt": runtime.schema_adapt.cache_size(),
            "dropout_mux": runtime.dropout_mux.cache_size(),
        }
        runtime.store.close()

    best = min(timings)
    ordered = sorted(timings)
    median = ordered[len(ordered) // 2]
    result.update(
        {
            "timings_s": [round(t, 6) for t in timings],
            "best_s": round(best, 6),
            "median_s": round(median, 6),
            "vessels_per_second_best": round(vessels / best, 1),
            "frames_per_second_best": round(frame_count / best, 1),
            "peak_rss_mb": rss_mb(),
            "ok": True,
        }
    )
    return result


def _bench_submit(
    result: dict[str, Any],
    workload: dict[str, Any],
    repeats: int,
    cold: bool,
    db_path: str,
) -> dict[str, Any]:
    runtime = PortTugRuntime.build(db_path=db_path)
    timings: list[float] = []
    for r in range(repeats):
        payload = {
            "batch_id": f"BENCH-{workload['seed']}-{r}-{int(time.time()*1000)%10**8}",
            "slots": workload["slots"],
            "telemetry_frames": workload["frames"],
        }
        if cold and r > 0:
            # Cold-ish: fresh runtime per repeat while keeping the same workload.
            runtime.store.close()
            runtime = PortTugRuntime.build(db_path=db_path)
        t0 = time.perf_counter()
        outcome = runtime.batch_dispatch.submit_payload(payload)
        timings.append(time.perf_counter() - t0)
        assert outcome.receipt.reconciliation["matched"]
    best = min(timings)
    result.update(
        {
            "timings_s": [round(t, 6) for t in timings],
            "best_s": round(best, 6),
            "vessels_per_second_best": round(workload["vessels"] / best, 1),
            "frames_per_second_best": round(len(workload["frames"]) / best, 1),
            "peak_rss_mb": rss_mb(),
            "ok": True,
        }
    )
    runtime.store.close()
    return result


def _frame_signature(frame: Any) -> tuple[Any, ...]:
    return (
        frame.fallback_tier,
        frame.schema_version,
        tuple(frame.feature_names),
        tuple(round(float(v), 12) for v in frame.feature_vector),
        round(float(frame.weighted_readiness_score), 9),
        tuple(frame.calibrated_probs),
        bool(frame.ood_rejected),
        round(float(frame.helmholtz_energy), 9),
        tuple(frame.ood_reasons),
    )


def run_fuzz(
    vessels: int = 24,
    seed: int = 20261206,
    shuffle_rounds: int = 4,
    *,
    fmin: int = 4,
    fmax: int = 48,
) -> dict[str, Any]:
    """Run the shuffle/backfill equivalence + ledger reconciliation adversarial fuzz."""
    workload = build_mixed_workload(vessels, seed, fmin=fmin, fmax=fmax)
    slots = workload["slots"]
    by_vessel = workload["by_vessel"]
    partial = workload["partial"]

    # Oracle: every vessel alone on a FRESH runtime with its complete sequence.
    oracle: dict[str, Any] = {}
    max_dev = 0.0
    for slot in slots:
        rid = slot["request_id"]
        fresh = PortTugRuntime.build(db_path=":memory:")
        try:
            packed = _pack_payload(fresh, [slot], by_vessel[rid])
            oracle[rid] = packed.frames[0]
        finally:
            fresh.store.close()

    shared = PortTugRuntime.build(db_path=":memory:")
    mismatches: list[dict[str, Any]] = []
    try:
        # 1) Outage-time partial mixed run on the reused runtime (populates caches).
        partial_frames: list[dict[str, Any]] = []
        for rid, frames in partial.items():
            partial_frames.extend(frames)
        rng = random.Random(seed + 1)
        rng.shuffle(partial_frames)
        partial_slots = list(slots)
        rng.shuffle(partial_slots)
        _pack_payload(shared, partial_slots, partial_frames)

        # 2) Backfill arrives: full sequences, shuffled frames AND slots, several orders.
        for round_idx in range(shuffle_rounds):
            round_rng = random.Random(seed + 100 + round_idx)
            pooled = [f for frames in by_vessel.values() for f in frames]
            round_rng.shuffle(pooled)
            round_slots = list(slots)
            round_rng.shuffle(round_slots)
            packed = _pack_payload(shared, round_slots, pooled)
            by_id = {f.request_id: f for f in packed.frames if f.valid_mask}
            for rid, expected in oracle.items():
                actual = by_id.get(rid)
                if actual is None:
                    mismatches.append({"round": round_idx, "request_id": rid, "problem": "missing frame"})
                    continue
                dev = max(
                    (abs(a - b) for a, b in zip(actual.feature_vector, expected.feature_vector)),
                    default=0.0,
                )
                max_dev = max(max_dev, dev)
                if dev >= 1e-12 or _frame_signature(actual) != _frame_signature(expected):
                    mismatches.append(
                        {
                            "round": round_idx,
                            "request_id": rid,
                            "max_abs_dev": dev,
                            "expected_tier": expected.fallback_tier,
                            "actual_tier": actual.fallback_tier,
                            "expected_vector": list(expected.feature_vector),
                            "actual_vector": list(actual.feature_vector),
                        }
                    )

        # 3) Durable batch submission of the fully backfilled shuffled mix.
        final_rng = random.Random(seed + 999)
        final_frames = [f for frames in by_vessel.values() for f in frames]
        final_rng.shuffle(final_frames)
        final_slots = list(slots)
        final_rng.shuffle(final_slots)
        batch_id = f"FUZZ-BATCH-{seed}"
        outcome = shared.batch_dispatch.submit_payload(
            {"batch_id": batch_id, "slots": final_slots, "telemetry_frames": final_frames}
        )
        receipt = outcome.receipt
        ledger_count = shared.store.connection.execute(
            "SELECT COUNT(*) c FROM tug_feature_ledger WHERE batch_id = ?", (batch_id,)
        ).fetchone()["c"]
        per_request = shared.store.connection.execute(
            "SELECT request_id, COUNT(*) c FROM tug_feature_ledger WHERE batch_id = ? GROUP BY request_id",
            (batch_id,),
        ).fetchall()
        dup_rows = [dict(r) for r in per_request if r["c"] > 1]
        ledger_ok = (
            receipt.reconciliation["matched"]
            and ledger_count == vessels
            and not dup_rows
            and all(r["c"] == 1 for r in per_request)
        )
    finally:
        shared.store.close()

    ok = not mismatches and ledger_ok and max_dev < 1e-9
    return {
        "command": "fuzz",
        "ok": ok,
        "vessels": vessels,
        "shuffle_rounds": shuffle_rounds,
        "max_vector_deviation": max_dev,
        "mismatch_count": len(mismatches),
        "mismatches": mismatches[:20],
        "ledger": {
            "batch_id": batch_id,
            "ledger_rows": ledger_count,
            "per_request_unique": all(r["c"] == 1 for r in per_request),
            "duplicate_rows": dup_rows,
            "reconciliation_matched": receipt.reconciliation["matched"],
            "uniform_config_hash": receipt.reconciliation["uniform_config_hash"],
            "status": receipt.status,
        },
    }


def run_fault_replay(vessels: int = 24, seed: int = 77) -> dict[str, Any]:
    """Replay (A) receipt-interrupt retry idempotency and (B) contract rollback adjudication."""
    report: dict[str, Any] = {"command": "fault-replay", "scenarios": {}}
    workload = build_mixed_workload(vessels, seed, fmin=4, fmax=40)
    slots, frames = workload["slots"], workload["frames"]

    # ---- Scenario A: ledger receipt interrupted after N committed entries ----
    runtime = PortTugRuntime.build(db_path=":memory:")
    batch_a = f"REPLAY-RECEIPT-{seed}"
    after = max(1, vessels // 3)
    try:
        first = runtime.batch_dispatch.submit_payload(
            {"batch_id": batch_a, "slots": slots, "telemetry_frames": frames},
            fault=FaultPolicy(after_entries=after, error_message="simulated receipt delivery failure"),
        )
        first_receipt = first.receipt
        interrupted_ok = (
            first_receipt.status == "INTERRUPTED"
            and first_receipt.posted_count == after
            and first_receipt.pending_count == vessels - after
        )
        retry = runtime.batch_dispatch.retry_batch(batch_a)
        retry_receipt = retry.receipt
        rows = runtime.store.connection.execute(
            "SELECT request_id, COUNT(*) c FROM tug_feature_ledger WHERE batch_id = ? GROUP BY request_id",
            (batch_a,),
        ).fetchall()
        counts = {r["request_id"]: int(r["c"]) for r in rows}
        scenario_a = {
            "after_entries": after,
            "first_status": first_receipt.status,
            "first_posted": first_receipt.posted_count,
            "first_pending": first_receipt.pending_count,
            "retry_status": retry_receipt.status,
            "retry_posted": retry_receipt.posted_count,
            "ledger_rows": sum(counts.values()),
            "every_vessel_once": len(counts) == vessels and all(c == 1 for c in counts.values()),
            "reconciliation_matched": retry_receipt.reconciliation["matched"],
            "idempotent_resubmit": None,
        }
        # A second full resubmit must still not duplicate anything.
        again = runtime.batch_dispatch.submit_payload(
            {"batch_id": batch_a, "slots": slots, "telemetry_frames": frames}
        )
        rows2 = runtime.store.connection.execute(
            "SELECT COUNT(*) c FROM tug_feature_ledger WHERE batch_id = ?", (batch_a,)
        ).fetchone()["c"]
        scenario_a["idempotent_resubmit"] = {
            "status": again.receipt.status,
            "ledger_rows_after_resubmit": int(rows2),
            "no_duplicates": int(rows2) == vessels,
        }
        scenario_a["ok"] = (
            interrupted_ok
            and retry_receipt.status == "COMPLETED"
            and scenario_a["every_vessel_once"]
            and retry_receipt.reconciliation["matched"]
            and scenario_a["idempotent_resubmit"]["no_duplicates"]
        )
    finally:
        runtime.store.close()
    report["scenarios"]["receipt_interrupt_retry"] = scenario_a

    # ---- Scenario B: concurrent contract rollback mid-batch adjudication ----
    runtime = PortTugRuntime.build(db_path=":memory:")
    batch_b = f"REPLAY-CONTRACT-{seed}"
    try:
        initial = runtime.vault.current_epoch()
        h_initial = initial.config_hash
        up = runtime.vault.upgrade(
            SchemaUpgradeRequest(
                expected_version=initial.epoch_version,
                target_schema="v3",
                reason="replay_peak_v3_rollout",
            )
        )
        mid = vessels // 2
        triggered = {"done": False}

        def hook(slot_index: int, slot: Any, frame: Any) -> None:
            if slot_index == mid and not triggered["done"]:
                triggered["done"] = True
                runtime.vault.rollback(
                    SchemaRollbackRequest(expected_version=up.new_version, reason="replay_concurrent_rollback")
                )

        outcome = runtime.batch_dispatch.submit_payload(
            {"batch_id": batch_b, "slots": slots, "telemetry_frames": frames},
            on_slot_built=hook,
        )
        receipt = outcome.receipt
        final_hash = receipt.caliber_config_hash
        packed_hashes = sorted({f.config_hash for f in outcome.packed.frames if f.valid_mask})
        ledger_hashes = sorted(
            r["config_hash"]
            for r in runtime.store.connection.execute(
                "SELECT DISTINCT config_hash FROM tug_feature_ledger WHERE batch_id = ?", (batch_b,)
            ).fetchall()
        )
        rows_b = runtime.store.connection.execute(
            "SELECT COUNT(*) c FROM tug_feature_ledger WHERE batch_id = ?", (batch_b,)
        ).fetchone()["c"]
        scenario_b = {
            "initial_hash": h_initial[:12],
            "upgrade_epoch": up.new_version,
            "rollback_restored_same_hash": final_hash == h_initial,
            "hook_triggered": triggered["done"],
            "reused_count": receipt.reused_count,
            "recomputed_count": receipt.recomputed_count,
            "deferred_count": receipt.deferred_count,
            "packed_unique_hashes": [h[:12] for h in packed_hashes],
            "ledger_unique_hashes": [h[:12] for h in ledger_hashes],
            "ledger_rows": int(rows_b),
            "reconciliation_matched": receipt.reconciliation["matched"],
            "status": receipt.status,
        }
        scenario_b["ok"] = (
            triggered["done"]
            and receipt.status == "COMPLETED"
            and receipt.reused_count > 0
            and receipt.recomputed_count > 0
            and receipt.deferred_count == 0
            and final_hash == h_initial
            and packed_hashes == [h_initial]
            and ledger_hashes == [h_initial]
            and int(rows_b) == vessels
            and receipt.reconciliation["matched"]
        )
    finally:
        runtime.store.close()
    report["scenarios"]["contract_rollback_adjudication"] = scenario_b

    report["ok"] = all(sc["ok"] for sc in report["scenarios"].values())
    return report


def workload_to_cli_summary(workload: dict[str, Any]) -> dict[str, Any]:
    return {
        "vessels": workload["vessels"],
        "frames": len(workload["frames"]),
        "seed": workload["seed"],
    }


# Re-exported for callers that prefer the dataclass payload shape.
__all__ = [
    "build_mixed_workload",
    "run_benchmark",
    "run_fuzz",
    "run_fault_replay",
    "rss_mb",
    "make_frame",
]
