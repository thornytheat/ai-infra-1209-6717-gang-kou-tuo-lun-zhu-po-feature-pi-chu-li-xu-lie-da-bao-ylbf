"""Unit tests for ais_drop_fallback three-tier fallback, calibration, and OOD rejection."""

from __future__ import annotations

from decimal import Decimal
import unittest

from port_tug_feats.ais_drop_fallback import AisDropFallbackService, AisFrameCandidate
from port_tug_feats.core import EpochSnapshot, TugWalStore


class TestAisDropFallback(unittest.TestCase):
    def setUp(self) -> None:
        self.service = AisDropFallbackService()
        self.req_ts = 1765000800.0  # 2026-12-06T06:00:00Z

    def _candidate(self, frame_id: str, age_sec: float, **overrides: object) -> AisFrameCandidate:
        defaults: dict[str, object] = {
            "frame_id": frame_id,
            "sector_id": "BEILUN_ORE_TERMINAL",
            "event_ts_utc": self.req_ts - age_sec,
            "lat": 29.935,
            "lon": 121.884,
            "sog_kn": 5.4,
            "bollard_pull_kn": 660.0,
            "vessel_draft_m": 16.4,
            "tidal_velocity_kn": 2.25,
            "draft_clearance_m": 2.05,
            "wind_drift_kn": 0.88,
            "tug_power_utilization": 0.81,
            "sector_congestion_ratio": 0.64,
            "class_logits": (2.6, 1.0, 0.2, -0.5),
        }
        defaults.update(overrides)
        return AisFrameCandidate(**defaults)  # type: ignore[arg-type]

    def test_realtime_ais_selected_when_valid_and_fresh(self) -> None:
        rt = self._candidate("RT-1", age_sec=120.0)
        old = self._candidate("OLD-1", age_sec=1500.0, bollard_pull_kn=500.0)
        res = self.service.resolve_stream(
            request_id="R-RT",
            sector_id="BEILUN_ORE_TERMINAL",
            request_ts_utc=self.req_ts,
            candidates=[old, rt],
        )
        self.assertEqual(res.fallback_tier, "realtime_ais")
        self.assertEqual(res.source_frame_ids, ("RT-1",))
        self.assertFalse(res.ood_rejected)
        self.assertEqual(sum(Decimal(p) for p in res.calibrated_probs), Decimal("1.000000"))

    def test_rolling_window_fallback_on_realtime_dropout(self) -> None:
        w1 = self._candidate("WIN-1", age_sec=900.0, bollard_pull_kn=520.0)
        w2 = self._candidate("WIN-2", age_sec=1800.0, bollard_pull_kn=560.0)
        res = self.service.resolve_stream(
            request_id="R-WIN",
            sector_id="BEILUN_ORE_TERMINAL",
            request_ts_utc=self.req_ts,
            candidates=[w1, w2],
        )
        self.assertEqual(res.fallback_tier, "terminal_rolling_window")
        self.assertAlmostEqual(res.bollard_pull_kn, 540.0, places=6)
        self.assertEqual(set(res.source_frame_ids), {"WIN-1", "WIN-2"})

    def test_ood_helmholtz_rejection_and_empty_pool_fallback(self) -> None:
        ood_frame = self._candidate(
            "OOD-OFFSHORE",
            age_sec=30.0,
            lat=35.4,
            lon=125.9,
            sog_kn=31.0,
            tidal_velocity_kn=11.4,
            class_logits=(0.15, 0.14, 0.12, 0.11),
        )
        res_ood = self.service.resolve_stream(
            request_id="R-OOD",
            sector_id="BEILUN_ORE_TERMINAL",
            request_ts_utc=self.req_ts,
            candidates=[ood_frame],
        )
        self.assertEqual(res_ood.fallback_tier, "harbor_sector_baseline")
        self.assertTrue(res_ood.ood_rejected)
        self.assertEqual(res_ood.ood_rejected_count, 1)
        self.assertFalse(res_ood.empty_pool_flag)
        self.assertTrue(any("OUT_OF_HARBOR_GEOFENCE" in r for r in res_ood.ood_reasons))
        self.assertTrue(any("HELMHOLTZ_FREE_ENERGY_HIGH" in r for r in res_ood.ood_reasons))

        res_empty = self.service.resolve_stream(
            request_id="R-EMPTY",
            sector_id="MEISHAN_DEEP_BERTH",
            request_ts_utc=self.req_ts,
            candidates=[],
        )
        self.assertEqual(res_empty.fallback_tier, "harbor_sector_baseline")
        self.assertTrue(res_empty.empty_pool_flag)
        self.assertEqual(res_empty.bollard_pull_kn, 710.0)

    def test_extreme_logits_shifted_logsumexp_no_overflow(self) -> None:
        out = self.service.calibrate_logits([500.0, 498.0, -500.0, -500.0], temperature=1.45)
        probs = [Decimal(p) for p in out["calibrated_probs"]]
        self.assertEqual(sum(probs), Decimal("1.000000"))
        self.assertGreater(float(probs[0]), 0.75)

    def test_temperature_calibration_lowers_ece(self) -> None:
        overconfident_logits = [
            (4.5, 0.1, -1.0, -1.5),
            (3.8, 0.2, -0.8, -1.2),
            (4.2, 0.3, -1.2, -1.4),
            (3.9, 0.4, -0.9, -1.1),
        ]
        labels = [0, 1, 0, 1]
        raw_ece = self.service.measure_ece(overconfident_logits, labels, temperature=1.0)
        cal_ece = self.service.measure_ece(overconfident_logits, labels, temperature=3.5)
        self.assertLess(cal_ece, raw_ece)

    def test_epoch_bus_invalidates_fallback_cache(self) -> None:
        store = TugWalStore(db_path=":memory:")
        try:
            svc = AisDropFallbackService(store=store)
            rt = self._candidate("RT-CACHE", age_sec=60.0)
            r1 = svc.resolve_stream(
                request_id="C1", sector_id="BEILUN_ORE_TERMINAL", request_ts_utc=self.req_ts, candidates=[rt]
            )
            r2 = svc.resolve_stream(
                request_id="C1", sector_id="BEILUN_ORE_TERMINAL", request_ts_utc=self.req_ts, candidates=[rt]
            )
            self.assertFalse(r1.cache_hit)
            self.assertTrue(r2.cache_hit)

            store.epoch_bus.advance_epoch(
                EpochSnapshot(epoch_version=5, schema_version="v3", config_hash="hash-v3", specs=store.specs)
            )
            self.assertEqual(svc.invalidation_count, 1)
            self.assertEqual(svc.cache_size(), 0)
        finally:
            store.close()


if __name__ == "__main__":
    unittest.main()
