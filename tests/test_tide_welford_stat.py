"""Unit tests for tide_welford_stat numerical stability and empty/zero-variance guards."""

from __future__ import annotations

import math
import unittest

from port_tug_feats.core import InvalidPayloadError
from port_tug_feats.tide_welford_stat import (
    DEFAULT_WELFORD_EPS,
    HydroSample,
    TideWelfordService,
)
from port_tug_feats.tide_welford_stat.welford_engine import WelfordChannelAccumulator


class TestTideWelfordStat(unittest.TestCase):
    def setUp(self) -> None:
        self.service = TideWelfordService(eps=DEFAULT_WELFORD_EPS)

    def test_large_offset_and_zero_variance_safe(self) -> None:
        # Counterexample against naive E[x^2] - E[x]^2 catastrophic cancellation under large 1e9 offset
        offset = 1e9
        vals = [offset + 0.1, offset + 0.2, offset + 0.3, offset + 0.4]
        naive_mean = sum(vals) / len(vals)
        naive_sq_mean = sum(x * x for x in vals) / len(vals)
        naive_var = naive_sq_mean - naive_mean * naive_mean
        self.assertNotAlmostEqual(naive_var, 0.0125, places=3)

        snap = self.service.summarize_scalar_stream("tidal_offset", vals)
        self.assertAlmostEqual(snap.mean, offset + 0.25, places=6)
        self.assertAlmostEqual(snap.variance, 0.0125, places=7)
        self.assertTrue(math.isfinite(snap.std) and snap.std > 0.0)

        const_snap = self.service.summarize_scalar_stream("const_tide", [2.5, 2.5, 2.5, 2.5])
        self.assertEqual(const_snap.status_code, "ZERO_VARIANCE_CLAMPED")
        self.assertEqual(const_snap.variance, 0.0)
        self.assertAlmostEqual(const_snap.std, math.sqrt(DEFAULT_WELFORD_EPS), places=12)

    def test_empty_telemetry_pool_zero_division_guard(self) -> None:
        snap = self.service.summarize_scalar_stream("empty_stream", [])
        self.assertEqual(snap.count, 0)
        self.assertEqual(snap.status_code, "EMPTY_TELEMETRY_POOL")
        self.assertAlmostEqual(snap.std, math.sqrt(DEFAULT_WELFORD_EPS), places=12)

        moments = self.service.fit_moments([])
        self.assertEqual(moments.status_code, "EMPTY_TELEMETRY_POOL")
        self.assertEqual(moments.sample_count, 0)

    def test_singleton_pool_status_and_finite_normalization(self) -> None:
        single = [HydroSample(tidal_velocity_kn=2.0, draft_clearance_m=2.5, wind_drift_kn=0.8)]
        norm = self.service.normalize_sample(single[0], stream_samples=single, use_locked_reference=False)
        self.assertEqual(norm.status_code, "SINGLETON_POOL")
        self.assertEqual(norm.tidal_velocity_norm, 0.0)
        self.assertEqual(norm.draft_clearance_norm, 0.0)
        self.assertEqual(norm.wind_drift_norm, 0.0)

    def test_empty_stream_falls_back_to_locked_reference(self) -> None:
        target = HydroSample(tidal_velocity_kn=1.85, draft_clearance_m=2.40, wind_drift_kn=0.72)
        norm = self.service.normalize_sample(target, stream_samples=[], use_locked_reference=False)
        self.assertEqual(norm.moments_source, "empty_pool_reference_fallback")
        self.assertAlmostEqual(norm.tidal_velocity_norm, 0.0, places=9)
        self.assertAlmostEqual(norm.draft_clearance_norm, 0.0, places=9)

    def test_parallel_welford_merge_matches_single_pass(self) -> None:
        part_a = [1.1, 1.8, 2.4, 3.0]
        part_b = [0.7, 2.2, 2.9]
        acc_a = WelfordChannelAccumulator("tide")
        acc_a.update_many(part_a)
        acc_b = WelfordChannelAccumulator("tide")
        acc_b.update_many(part_b)
        merged = acc_a.merge(acc_b).snapshot()

        full = self.service.summarize_scalar_stream("tide", part_a + part_b)
        self.assertEqual(merged.count, full.count)
        self.assertAlmostEqual(merged.mean, full.mean, places=12)
        self.assertAlmostEqual(merged.variance, full.variance, places=12)

    def test_non_finite_sample_rejected(self) -> None:
        with self.assertRaises(InvalidPayloadError):
            self.service.summarize_scalar_stream("bad", [1.0, float("inf")])


if __name__ == "__main__":
    unittest.main()
