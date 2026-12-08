"""Shifted LogSumExp calibration, Helmholtz OOD energy, and three-tier dropout routing."""

from __future__ import annotations

from decimal import Decimal, ROUND_HALF_UP
from dataclasses import dataclass
import math
from typing import Any, Iterable

from port_tug_feats.ais_drop_fallback.contracts import (
    AisFrameCandidate,
    FallbackResolution,
    OodAssessment,
)
from port_tug_feats.core.tug_wal_store import InvalidPayloadError
from port_tug_feats.tide_welford_stat.contracts import HydroSample
from port_tug_feats.tide_welford_stat.service import TideWelfordService


PROB_QUANT = Decimal("0.000001")


def _quantize_probabilities_decimal(probs: list[float]) -> tuple[str, ...]:
    """Quantize probabilities to 6 decimals with largest-remainder conservation to 1.000000."""
    target_units = int((Decimal("1") / PROB_QUANT).to_integral_value())
    decs = [Decimal(str(max(0.0, p))) for p in probs]
    total = sum(decs, Decimal("0"))
    if total <= Decimal("0"):
        uniform = [Decimal("1") / Decimal(len(probs)) for _ in probs]
        decs = uniform
        total = Decimal("1")
    scaled = [(d / total) / PROB_QUANT for d in decs]
    floors = [int(v.to_integral_value(rounding="ROUND_FLOOR")) for v in scaled]
    rem = target_units - sum(floors)
    order = sorted([(scaled[i] - Decimal(floors[i]), -i, i) for i in range(len(probs))], reverse=True)
    for k in range(rem):
        floors[order[k][2]] += 1
    return tuple(
        f"{(Decimal(u) * PROB_QUANT).quantize(PROB_QUANT, rounding=ROUND_HALF_UP):.6f}"
        for u in floors
    )


def softmax_energy_and_maxprob(
    logits: Iterable[float],
    temperature: float = 1.0,
) -> tuple[list[float], float, float]:
    """Overflow-safe shifted LogSumExp softmax probs, Helmholtz energy, and max prob (float)."""
    if temperature <= 0.0 or not math.isfinite(temperature):
        raise InvalidPayloadError("Calibration temperature must be positive and finite.")
    raw = [float(x) for x in logits]
    if not raw:
        raise InvalidPayloadError("Logits vector cannot be empty.")
    if any(not math.isfinite(x) for x in raw):
        raise InvalidPayloadError("Logits contain non-finite entries.")

    scaled = [x / temperature for x in raw]
    max_scaled = max(scaled)
    exps = [math.exp(v - max_scaled) for v in scaled]
    sum_exp = sum(exps)
    probs = [e / sum_exp for e in exps]
    helmholtz_energy = -temperature * (max_scaled + math.log(sum_exp))
    return probs, round(helmholtz_energy, 9), max(probs)


def compute_calibrated_softmax_and_energy(
    logits: Iterable[float],
    temperature: float = 1.0,
) -> tuple[tuple[str, ...], float, float]:
    """Compute overflow-safe shifted LogSumExp Softmax probabilities and Helmholtz free energy."""
    probs, helmholtz_energy, max_prob = softmax_energy_and_maxprob(logits, temperature=temperature)
    quantized = _quantize_probabilities_decimal(probs)
    return quantized, helmholtz_energy, max_prob


def compute_ece(
    logits_batch: list[tuple[float, ...]],
    labels: list[int],
    *,
    temperature: float = 1.0,
    num_bins: int = 10,
) -> float:
    """Compute Expected Calibration Error across a labeled batch."""
    if not logits_batch or len(logits_batch) != len(labels):
        return 0.0
    bin_totals = [0 for _ in range(num_bins)]
    bin_conf_sums = [0.0 for _ in range(num_bins)]
    bin_acc_sums = [0.0 for _ in range(num_bins)]

    for logits, label in zip(logits_batch, labels):
        quantized, _, max_prob = compute_calibrated_softmax_and_energy(logits, temperature=temperature)
        probs = [float(p) for p in quantized]
        pred = max(range(len(probs)), key=lambda i: probs[i])
        acc = 1.0 if pred == label else 0.0
        b_idx = min(num_bins - 1, int(max_prob * num_bins))
        bin_totals[b_idx] += 1
        bin_conf_sums[b_idx] += max_prob
        bin_acc_sums[b_idx] += acc

    n = len(logits_batch)
    ece = 0.0
    for count, conf_sum, acc_sum in zip(bin_totals, bin_conf_sums, bin_acc_sums):
        if count > 0:
            ece += (count / n) * abs((acc_sum / count) - (conf_sum / count))
    return round(ece, 9)


@dataclass(frozen=True)
class _FrameVerdict:
    """Float-only OOD verdict used by the hot routing loop (Decimal deferred to winner)."""

    accepted: bool
    helmholtz_energy: float
    max_calibrated_prob: float
    probs: tuple[float, ...]
    max_sector_zscore: float
    reasons: tuple[str, ...]


def evaluate_frame_verdict(
    frame: AisFrameCandidate,
    *,
    baselines: dict[str, Any],
    welford_service: TideWelfordService,
) -> _FrameVerdict:
    """Evaluate geofence, Welford Z-score, confidence, and Helmholtz energy (float math)."""
    ood_cfg = baselines["ood_detection"]
    temp = float(ood_cfg.get("temperature", 1.45))
    energy_threshold = float(ood_cfg.get("helmholtz_energy_threshold", -2.40))
    max_z_limit = float(ood_cfg.get("max_sector_zscore", 4.2))
    min_conf = float(ood_cfg.get("min_calibrated_confidence", 0.55))
    lat_lo, lat_hi = [float(v) for v in ood_cfg.get("valid_lat_range", [29.4, 30.3])]
    lon_lo, lon_hi = [float(v) for v in ood_cfg.get("valid_lon_range", [121.5, 122.6])]
    max_sog = float(ood_cfg.get("max_sog_knots", 22.0))
    max_draft = float(ood_cfg.get("max_draft_m", 24.5))

    probs, energy, max_prob = softmax_energy_and_maxprob(frame.class_logits, temperature=temp)
    norm_hydro = welford_service.normalize_sample(
        HydroSample(
            tidal_velocity_kn=frame.tidal_velocity_kn,
            draft_clearance_m=frame.draft_clearance_m,
            wind_drift_kn=frame.wind_drift_kn,
        ),
        use_locked_reference=True,
    )
    max_z = max(
        abs(norm_hydro.tidal_velocity_norm),
        abs(norm_hydro.draft_clearance_norm),
        abs(norm_hydro.wind_drift_norm),
    )

    reasons: list[str] = []
    if not (lat_lo <= frame.lat <= lat_hi) or not (lon_lo <= frame.lon <= lon_hi):
        reasons.append("OUT_OF_HARBOR_GEOFENCE")
    if frame.sog_kn < 0.0 or frame.sog_kn > max_sog:
        reasons.append("INVALID_SPEED_OVER_GROUND")
    if frame.vessel_draft_m <= 0.0 or frame.vessel_draft_m > max_draft:
        reasons.append("INVALID_VESSEL_DRAFT")
    if energy > energy_threshold:
        reasons.append("HELMHOLTZ_FREE_ENERGY_HIGH")
    if max_z > max_z_limit:
        reasons.append("HYDRO_ZSCORE_ANOMALY")
    if max_prob < min_conf:
        reasons.append("LOW_CALIBRATED_CONFIDENCE")

    return _FrameVerdict(
        accepted=(len(reasons) == 0),
        helmholtz_energy=energy,
        max_calibrated_prob=round(max_prob, 9),
        probs=tuple(probs),
        max_sector_zscore=round(max_z, 6),
        reasons=tuple(reasons),
    )


def assess_frame_ood(
    frame: AisFrameCandidate,
    *,
    baselines: dict[str, Any],
    welford_service: TideWelfordService,
) -> OodAssessment:
    """Evaluate geofence bounds, Welford Z-score, calibrated confidence, and Helmholtz energy."""
    verdict = evaluate_frame_verdict(frame, baselines=baselines, welford_service=welford_service)
    quantized = _quantize_probabilities_decimal(list(verdict.probs))
    return OodAssessment(
        accepted=verdict.accepted,
        helmholtz_energy=verdict.helmholtz_energy,
        max_calibrated_prob=verdict.max_calibrated_prob,
        calibrated_probs=quantized,
        max_sector_zscore=verdict.max_sector_zscore,
        reasons=verdict.reasons,
    )


def resolve_three_tier_fallback(
    *,
    request_id: str,
    sector_id: str,
    request_ts_utc: float,
    candidates: Iterable[AisFrameCandidate],
    baselines: dict[str, Any],
    welford_service: TideWelfordService,
    config_hash: str,
) -> FallbackResolution:
    """Select realtime_ais -> terminal_rolling_window -> harbor_sector_baseline safely."""
    win_cfg = baselines.get("temporal_window_minutes", {})
    realtime_lag_sec = float(win_cfg.get("realtime_ais_max_lag_min", 5)) * 60.0
    rolling_win_sec = float(win_cfg.get("terminal_rolling_window_min", 60)) * 60.0
    temp = float(baselines["ood_detection"].get("temperature", 1.45))

    realtime_valid: list[tuple[AisFrameCandidate, _FrameVerdict]] = []
    rolling_valid: list[tuple[AisFrameCandidate, _FrameVerdict]] = []
    ood_reasons: list[str] = []
    ood_rejected_count = 0

    for cand in candidates:
        if cand.event_ts_utc > request_ts_utc:
            continue
        verdict = evaluate_frame_verdict(cand, baselines=baselines, welford_service=welford_service)
        if not verdict.accepted:
            ood_rejected_count += 1
            for reason in verdict.reasons:
                tag = f"{cand.frame_id}:{reason}"
                if tag not in ood_reasons:
                    ood_reasons.append(tag)
            continue

        age_sec = request_ts_utc - cand.event_ts_utc
        if 0.0 <= age_sec <= realtime_lag_sec:
            realtime_valid.append((cand, verdict))
        elif realtime_lag_sec < age_sec <= rolling_win_sec:
            rolling_valid.append((cand, verdict))

    if realtime_valid:
        realtime_valid.sort(key=lambda pair: (pair[0].event_ts_utc, pair[0].frame_id))
        chosen, chosen_verdict = realtime_valid[-1]
        chosen_probs = _quantize_probabilities_decimal(list(chosen_verdict.probs))
        return FallbackResolution(
            request_id=request_id,
            sector_id=chosen.sector_id,
            fallback_tier="realtime_ais",
            config_hash=config_hash,
            bollard_pull_kn=chosen.bollard_pull_kn,
            vessel_draft_m=chosen.vessel_draft_m,
            tidal_velocity_kn=chosen.tidal_velocity_kn,
            draft_clearance_m=chosen.draft_clearance_m,
            wind_drift_kn=chosen.wind_drift_kn,
            tug_power_utilization=chosen.tug_power_utilization,
            sector_congestion_ratio=chosen.sector_congestion_ratio,
            ood_rejected=(ood_rejected_count > 0),
            ood_rejected_count=ood_rejected_count,
            ood_reasons=tuple(ood_reasons),
            helmholtz_energy=chosen_verdict.helmholtz_energy,
            calibrated_probs=chosen_probs,
            empty_pool_flag=False,
            source_frame_ids=(chosen.frame_id,),
        )

    if rolling_valid:
        rolling_valid.sort(key=lambda pair: (pair[0].event_ts_utc, pair[0].frame_id))
        n = len(rolling_valid)
        frames = [p[0] for p in rolling_valid]
        latest_verdict = rolling_valid[-1][1]
        latest_probs = _quantize_probabilities_decimal(list(latest_verdict.probs))
        return FallbackResolution(
            request_id=request_id,
            sector_id=sector_id,
            fallback_tier="terminal_rolling_window",
            config_hash=config_hash,
            bollard_pull_kn=round(sum(f.bollard_pull_kn for f in frames) / n, 6),
            vessel_draft_m=round(sum(f.vessel_draft_m for f in frames) / n, 6),
            tidal_velocity_kn=round(sum(f.tidal_velocity_kn for f in frames) / n, 6),
            draft_clearance_m=round(sum(f.draft_clearance_m for f in frames) / n, 6),
            wind_drift_kn=round(sum(f.wind_drift_kn for f in frames) / n, 6),
            tug_power_utilization=round(sum(f.tug_power_utilization for f in frames) / n, 6),
            sector_congestion_ratio=round(sum(f.sector_congestion_ratio for f in frames) / n, 6),
            ood_rejected=(ood_rejected_count > 0),
            ood_rejected_count=ood_rejected_count,
            ood_reasons=tuple(ood_reasons),
            helmholtz_energy=latest_verdict.helmholtz_energy,
            calibrated_probs=latest_probs,
            empty_pool_flag=False,
            source_frame_ids=tuple(f.frame_id for f in frames),
        )

    sectors = baselines.get("sector_baselines", {})
    sector_entry = sectors.get(sector_id) or sectors["DEFAULT_HARBOR_SECTOR"]
    base_probs, base_energy, _ = compute_calibrated_softmax_and_energy(
        sector_entry.get("class_logits", [1.8, 1.1, 0.2, -0.3]),
        temperature=temp,
    )
    return FallbackResolution(
        request_id=request_id,
        sector_id=str(sector_entry.get("sector_id", sector_id)),
        fallback_tier="harbor_sector_baseline",
        config_hash=config_hash,
        bollard_pull_kn=float(sector_entry["bollard_pull_kn"]),
        vessel_draft_m=float(sector_entry["vessel_draft_m"]),
        tidal_velocity_kn=float(sector_entry["tidal_velocity_kn"]),
        draft_clearance_m=float(sector_entry["draft_clearance_m"]),
        wind_drift_kn=float(sector_entry["wind_drift_kn"]),
        tug_power_utilization=float(sector_entry["tug_power_utilization"]),
        sector_congestion_ratio=float(sector_entry["sector_congestion_ratio"]),
        ood_rejected=(ood_rejected_count > 0),
        ood_rejected_count=ood_rejected_count,
        ood_reasons=tuple(ood_reasons),
        helmholtz_energy=base_energy,
        calibrated_probs=base_probs,
        empty_pool_flag=(ood_rejected_count == 0),
        source_frame_ids=(),
    )
