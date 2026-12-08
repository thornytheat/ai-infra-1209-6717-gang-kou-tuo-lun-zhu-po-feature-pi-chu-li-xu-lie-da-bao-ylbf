"""Forward/backward feature discretization, binning, and Decimal weight projection."""

from __future__ import annotations

import bisect
from decimal import Decimal, ROUND_HALF_UP
import math
from typing import Any

from port_tug_feats.core.tug_wal_store import InvalidPayloadError, UnsupportedSchemaError
from port_tug_feats.tug_schema_adapt.contracts import (
    AdaptedFeatureVector,
    RawTugObservation,
    SUPPORTED_SCHEMAS,
    SchemaBridgeAudit,
)


DECIMAL_QUANT = Decimal("0.000001")


def validate_schema_version(schema_version: str) -> str:
    ver = str(schema_version).strip().lower()
    if ver not in SUPPORTED_SCHEMAS:
        raise UnsupportedSchemaError(
            f"Unsupported tug feature schema '{schema_version}'.",
            details={"schema_version": schema_version, "supported": list(SUPPORTED_SCHEMAS)},
        )
    return ver


def compute_bin_index(value: float, edges: list[float]) -> float:
    """Map scalar into normalized half-open bin index [0.0, 1.0] using bisect_right."""
    if not math.isfinite(value):
        raise InvalidPayloadError("Feature value must be finite.", details={"value": str(value)})
    if len(edges) < 2:
        raise InvalidPayloadError("Bin edges require at least 2 boundary points.")
    num_bins = len(edges) - 1
    idx = bisect.bisect_right(edges, value) - 1
    clamped_idx = max(0, min(num_bins - 1, idx))
    return round(clamped_idx / max(1, num_bins - 1), 12)


def bin_to_midpoint(normalized_bin: float, edges: list[float]) -> float:
    """Invert normalized bin coordinate back to physical bin midpoint for backward projection."""
    num_bins = len(edges) - 1
    idx = int(round(max(0.0, min(1.0, normalized_bin)) * max(1, num_bins - 1)))
    idx = max(0, min(num_bins - 1, idx))
    return round(0.5 * (float(edges[idx]) + float(edges[idx + 1])), 6)


def normalize_decimal_weights(raw_weights: list[str | float]) -> tuple[Decimal, ...]:
    """Normalize weight vector in Decimal with largest-remainder conservation to 1.000000."""
    if not raw_weights:
        raise InvalidPayloadError("Bin weight profile cannot be empty.")
    decs = [Decimal(str(w)) for w in raw_weights]
    total = sum(decs, Decimal("0"))
    if total <= Decimal("0"):
        raise InvalidPayloadError("Bin weight profile sum must be positive.")
    scaled = [(d / total) / DECIMAL_QUANT for d in decs]
    floors = [int(val.to_integral_value(rounding="ROUND_FLOOR")) for val in scaled]
    target_units = int((Decimal("1") / DECIMAL_QUANT).to_integral_value())
    remainder = target_units - sum(floors)
    remainders = sorted(
        [(scaled[i] - Decimal(floors[i]), -i, i) for i in range(len(decs))],
        reverse=True,
    )
    for step in range(remainder):
        idx = remainders[step][2]
        floors[idx] += 1
    return tuple((Decimal(u) * DECIMAL_QUANT).quantize(DECIMAL_QUANT, rounding=ROUND_HALF_UP) for u in floors)


def compute_current_resistance_proxy(tidal_velocity_kn: float, vessel_draft_m: float) -> float:
    """Estimate dimensionless hydrodynamic current resistance load during berthing."""
    return round(abs(float(tidal_velocity_kn)) * (1.0 + max(0.0, float(vessel_draft_m) - 8.0) / 14.0), 12)


def bridge_observation(
    obs: RawTugObservation,
    *,
    target_schema: str,
    specs: dict[str, Any],
    config_hash: str,
    cache_hit: bool = False,
) -> AdaptedFeatureVector:
    """Convert RawTugObservation into target schema v1, v2, or v3 deterministically."""
    src = validate_schema_version(obs.source_schema)
    dst = validate_schema_version(target_schema)
    for field_name, val in (
        ("bollard_pull_kn", obs.bollard_pull_kn),
        ("vessel_draft_m", obs.vessel_draft_m),
        ("tidal_velocity_kn", obs.tidal_velocity_kn),
        ("draft_clearance_norm", obs.draft_clearance_norm),
        ("wind_drift_norm", obs.wind_drift_norm),
        ("tug_power_utilization", obs.tug_power_utilization),
        ("sector_congestion_ratio", obs.sector_congestion_ratio),
    ):
        if not math.isfinite(float(val)):
            raise InvalidPayloadError(f"Non-finite observation field '{field_name}'.")

    if src == dst:
        direction = "identity"
    elif SUPPORTED_SCHEMAS.index(dst) > SUPPORTED_SCHEMAS.index(src):
        direction = "forward_upgrade"
    else:
        direction = "backward_compatible"

    feature_names = tuple(specs["feature_dimensions"][dst])
    schema_cfg = specs["schemas"][dst]

    if dst == "v1":
        values = (
            round(float(obs.bollard_pull_kn), 6),
            round(float(obs.vessel_draft_m), 6),
            round(float(obs.tidal_velocity_kn), 6),
        )
        v1_weights = normalize_decimal_weights(["0.50", "0.30", "0.20"])
        weight_sum = sum(v1_weights, Decimal("0"))
        norm_components = (
            min(1.0, max(0.0, obs.bollard_pull_kn / 950.0)),
            min(1.0, max(0.0, obs.vessel_draft_m / 20.0)),
            min(1.0, max(0.0, abs(obs.tidal_velocity_kn) / 6.0)),
        )
        score = sum(float(w) * c for w, c in zip(v1_weights, norm_components))
    else:
        thrust_edges = [float(x) for x in schema_cfg["thrust_kn_edges"]]
        resist_edges = [float(x) for x in schema_cfg["current_resistance_edges"]]
        thrust_bin = compute_bin_index(obs.bollard_pull_kn, thrust_edges)
        resist_proxy = compute_current_resistance_proxy(obs.tidal_velocity_kn, obs.vessel_draft_m)
        resist_bin = compute_bin_index(resist_proxy, resist_edges)
        draft_norm = round(float(obs.draft_clearance_norm), 12)
        wind_norm = round(float(obs.wind_drift_norm), 12)

        if dst == "v2":
            values = (thrust_bin, resist_bin, draft_norm, wind_norm)
            weights = normalize_decimal_weights(schema_cfg["bin_weight_profile"])
            weight_sum = sum(weights, Decimal("0"))
            comp = (
                thrust_bin,
                1.0 - resist_bin,
                1.0 / (1.0 + math.exp(-draft_norm)),
                1.0 / (1.0 + math.exp(wind_norm)),
            )
            score = sum(float(w) * c for w, c in zip(weights, comp))
        else:
            util_cap = float(schema_cfg.get("composite_utilization_cap", 1.25))
            util = round(min(util_cap, max(0.0, float(obs.tug_power_utilization))), 12)
            congestion = round(min(1.0, max(0.0, float(obs.sector_congestion_ratio))), 12)
            values = (thrust_bin, resist_bin, draft_norm, wind_norm, util, congestion)
            weights = normalize_decimal_weights(schema_cfg["bin_weight_profile"])
            weight_sum = sum(weights, Decimal("0"))
            comp = (
                thrust_bin,
                1.0 - resist_bin,
                1.0 / (1.0 + math.exp(-draft_norm)),
                1.0 / (1.0 + math.exp(wind_norm)),
                min(1.0, util),
                1.0 - congestion,
            )
            score = sum(float(w) * c for w, c in zip(weights, comp))

    audit = SchemaBridgeAudit(
        source_schema=src,
        target_schema=dst,
        direction=direction,
        config_hash=config_hash,
        weight_sum_decimal=f"{weight_sum:.6f}",
        cache_hit=cache_hit,
    )
    return AdaptedFeatureVector(
        observation_id=obs.observation_id,
        schema_version=dst,
        feature_names=feature_names,
        values=values,
        weighted_readiness_score=round(score, 9),
        audit=audit,
        diagnostics={"bollard_pull_kn": obs.bollard_pull_kn, "vessel_draft_m": obs.vessel_draft_m},
    )


def project_v2_to_v1_fallback(
    v2_values: tuple[float, float, float, float],
    *,
    specs: dict[str, Any],
) -> tuple[float, float, float]:
    """Reconstruct approximate v1 physical features from v2 normalized bins for legacy rankers."""
    v2_cfg = specs["schemas"]["v2"]
    thrust_kn = bin_to_midpoint(v2_values[0], [float(x) for x in v2_cfg["thrust_kn_edges"]])
    resist_mid = bin_to_midpoint(v2_values[1], [float(x) for x in v2_cfg["current_resistance_edges"]])
    approx_draft = round(max(6.0, min(22.0, 14.0 + v2_values[2] * 1.5)), 6)
    approx_tide = round(resist_mid / (1.0 + max(0.0, approx_draft - 8.0) / 14.0), 6)
    return (thrust_kn, approx_draft, approx_tide)
