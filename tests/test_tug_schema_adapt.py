"""Unit tests for tug_schema_adapt cross-generation bridging and Decimal conservation."""

from __future__ import annotations

from decimal import Decimal
import unittest

from port_tug_feats.core import (
    EpochSnapshot,
    InvalidPayloadError,
    TugWalStore,
    UnsupportedSchemaError,
)
from port_tug_feats.tug_schema_adapt import RawTugObservation, TugSchemaAdaptService


class TestTugSchemaAdapt(unittest.TestCase):
    def setUp(self) -> None:
        self.service = TugSchemaAdaptService()

    def _obs(self, obs_id: str = "OBS-1", source_schema: str = "v1") -> RawTugObservation:
        return RawTugObservation(
            observation_id=obs_id,
            bollard_pull_kn=640.0,
            vessel_draft_m=16.2,
            tidal_velocity_kn=2.15,
            draft_clearance_norm=-0.375,
            wind_drift_norm=0.216667,
            tug_power_utilization=0.78,
            sector_congestion_ratio=0.62,
            source_schema=source_schema,
        )

    def test_v1_to_v2_and_v3_forward_upgrade(self) -> None:
        v2 = self.service.transform(self._obs("O-2", "v1"), target_schema="v2")
        v3 = self.service.transform(self._obs("O-3", "v1"), target_schema="v3")
        self.assertEqual(v2.schema_version, "v2")
        self.assertEqual(len(v2.values), 4)
        self.assertEqual(v2.audit.direction, "forward_upgrade")
        self.assertEqual(v3.schema_version, "v3")
        self.assertEqual(len(v3.values), 6)
        self.assertEqual(v3.values[:4], v2.values)

    def test_backward_compatible_v3_to_v1_projection(self) -> None:
        v1 = self.service.transform(self._obs("O-BACK", "v3"), target_schema="v1")
        self.assertEqual(v1.schema_version, "v1")
        self.assertEqual(v1.audit.direction, "backward_compatible")
        self.assertEqual(v1.values, (640.0, 16.2, 2.15))

        v2 = self.service.transform(self._obs("O-V2", "v3"), target_schema="v2")
        reconstructed = self.service.downgrade_v2_to_v1(v2.values)  # type: ignore[arg-type]
        self.assertEqual(len(reconstructed), 3)
        self.assertTrue(all(val >= 0.0 for val in reconstructed))

    def test_decimal_bin_weight_profile_conservation(self) -> None:
        for schema in ("v1", "v2", "v3"):
            vec = self.service.transform(self._obs(f"W-{schema}", "v1"), target_schema=schema)
            self.assertEqual(Decimal(vec.audit.weight_sum_decimal), Decimal("1.000000"))

    def test_unsupported_schema_and_nan_rejected(self) -> None:
        with self.assertRaises(UnsupportedSchemaError) as ctx:
            self.service.transform(self._obs(), target_schema="v99")
        self.assertEqual(ctx.exception.code, "PTF_UNSUPPORTED_SCHEMA")

        bad_obs = RawTugObservation(
            observation_id="NAN-OBS",
            bollard_pull_kn=float("nan"),
            vessel_draft_m=14.0,
            tidal_velocity_kn=1.5,
            draft_clearance_norm=0.0,
            wind_drift_norm=0.0,
        )
        with self.assertRaises(InvalidPayloadError):
            self.service.transform(bad_obs, target_schema="v2")

    def test_cache_hit_and_epoch_bus_invalidation(self) -> None:
        store = TugWalStore(db_path=":memory:")
        try:
            svc = TugSchemaAdaptService(store=store)
            first = svc.transform(self._obs("CACHE-1", "v1"), target_schema="v2")
            second = svc.transform(self._obs("CACHE-1", "v1"), target_schema="v2")
            self.assertFalse(first.audit.cache_hit)
            self.assertTrue(second.audit.cache_hit)
            self.assertEqual(svc.cache_size(), 1)

            store.epoch_bus.advance_epoch(
                EpochSnapshot(
                    epoch_version=99,
                    schema_version="v3",
                    config_hash="new-hash-99",
                    specs=store.specs,
                )
            )
            self.assertEqual(svc.invalidation_count, 1)
            self.assertEqual(svc.cache_size(), 0)
            after = svc.transform(self._obs("CACHE-1", "v1"), target_schema="v2")
            self.assertFalse(after.audit.cache_hit)
            self.assertEqual(after.audit.config_hash, "new-hash-99")
        finally:
            store.close()

    def test_boundary_bin_edges_clamped_deterministically(self) -> None:
        low_obs = RawTugObservation("LOW", 10.0, 5.0, 0.0, 0.0, 0.0, source_schema="v1")
        high_obs = RawTugObservation("HIGH", 5000.0, 22.0, 8.0, 1.0, 1.0, source_schema="v1")
        v_low = self.service.transform(low_obs, target_schema="v2")
        v_high = self.service.transform(high_obs, target_schema="v2")
        self.assertEqual(v_low.values[0], 0.0)
        self.assertEqual(v_high.values[0], 1.0)


if __name__ == "__main__":
    unittest.main()
