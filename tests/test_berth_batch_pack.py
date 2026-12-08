"""Unit tests for berth_batch_pack batch invariance, mask propagation, and empty batches."""

from __future__ import annotations

import unittest

from port_tug_feats.berth_batch_pack import (
    BerthBatchPackService,
    BerthingBatchRequest,
    BerthingRequestSlot,
)
from port_tug_feats.core import LineageCycleError, TugWalStore


class TestBerthBatchPack(unittest.TestCase):
    def setUp(self) -> None:
        self.store = TugWalStore(db_path=":memory:")
        self.service = BerthBatchPackService(store=self.store)
        self.telemetry = [
            {
                "frame_id": "F-1",
                "vessel_imo": "IMO9451023",
                "tug_id": "TUG-18",
                "sector_id": "BEILUN_ORE_TERMINAL",
                "event_ts": "2026-12-06T05:57:00Z",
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
                "class_logits": [2.6, 1.0, 0.2, -0.5],
            },
            {
                "frame_id": "F-FUTURE",
                "vessel_imo": "IMO9451023",
                "tug_id": "TUG-18",
                "sector_id": "BEILUN_ORE_TERMINAL",
                "event_ts": "2026-12-06T06:20:00Z",
                "lat": 29.935,
                "lon": 121.884,
                "sog_kn": 2.0,
                "bollard_pull_kn": 900.0,
                "vessel_draft_m": 16.4,
                "tidal_velocity_kn": 4.8,
                "draft_clearance_m": 3.5,
                "wind_drift_kn": 2.0,
                "berth_actual_duration_min": 41.0,
                "class_logits": [3.5, 0.2, -0.4, -0.9],
            },
        ]

    def tearDown(self) -> None:
        self.store.close()

    def test_batch_invariance_single_vs_padded_batch(self) -> None:
        real_slot = BerthingRequestSlot(
            request_id="REQ-REAL-1",
            vessel_imo="IMO9451023",
            sector_id="BEILUN_ORE_TERMINAL",
            request_ts="2026-12-06T06:00:00Z",
            source_schema="v1",
            target_schema="v3",
            valid_mask=True,
        )
        padded_slots = tuple(
            BerthingRequestSlot(
                request_id=f"PAD-{i}",
                vessel_imo="IMO_PAD",
                sector_id="DEFAULT_HARBOR_SECTOR",
                request_ts="2026-12-06T06:00:00Z",
                target_schema="v3",
                valid_mask=False,
                padding_values=(99999.0, -99999.0),
            )
            for i in range(7)
        )
        check = self.service.verify_batch_invariance(real_slot, self.telemetry, padded_slots, tolerance=1e-9)
        self.assertTrue(check["batch_invariant"])
        self.assertLess(check["max_abs_deviation"], 1e-9)

    def test_padded_slot_emits_zero_vector_and_false_mask(self) -> None:
        pad_slot = BerthingRequestSlot(
            request_id="PAD-ONLY",
            vessel_imo="IMO_PAD",
            sector_id="BEILUN_ORE_TERMINAL",
            request_ts="2026-12-06T06:00:00Z",
            target_schema="v2",
            valid_mask=False,
        )
        res = self.service.pack_batch(BerthingBatchRequest(slots=(pad_slot,), telemetry_frames=self.telemetry))
        self.assertEqual(res.batch_status, "ALL_MASKED_BATCH")
        self.assertEqual(res.valid_count, 0)
        self.assertEqual(res.padded_count, 1)
        self.assertEqual(res.valid_mask_vector, (False,))
        self.assertEqual(res.fallback_tiers, ("padded_masked",))
        self.assertEqual(res.frames[0].feature_vector, (0.0, 0.0, 0.0, 0.0))

    def test_empty_batch_returns_explicit_status_without_zero_division(self) -> None:
        res = self.service.pack_batch(BerthingBatchRequest(slots=(), telemetry_frames=self.telemetry))
        self.assertEqual(res.batch_status, "EMPTY_BATCH")
        self.assertEqual(res.total_slots, 0)
        self.assertEqual(res.frames, ())

    def test_mixed_schema_versions_in_single_batch(self) -> None:
        slots = (
            BerthingRequestSlot("R-V1", "IMO9451023", "BEILUN_ORE_TERMINAL", "2026-12-06T06:00:00Z", "v1", "v1", True),
            BerthingRequestSlot("R-V2", "IMO9451023", "BEILUN_ORE_TERMINAL", "2026-12-06T06:00:00Z", "v1", "v2", True),
            BerthingRequestSlot("R-V3", "IMO9451023", "BEILUN_ORE_TERMINAL", "2026-12-06T06:00:00Z", "v2", "v3", True),
        )
        res = self.service.pack_batch(BerthingBatchRequest(slots=slots, telemetry_frames=self.telemetry))
        self.assertEqual(len(res.frames[0].feature_vector), 3)
        self.assertEqual(len(res.frames[1].feature_vector), 4)
        self.assertEqual(len(res.frames[2].feature_vector), 6)
        self.assertEqual(res.frames[0].future_truncated_count, 1)

    def test_cyclic_lineage_aborts_batch_packing(self) -> None:
        slot = BerthingRequestSlot("R-CYC", "IMO9451023", "BEILUN_ORE_TERMINAL", "2026-12-06T06:00:00Z")
        with self.assertRaises(LineageCycleError):
            self.service.pack_batch(
                BerthingBatchRequest(
                    slots=(slot,),
                    telemetry_frames=self.telemetry,
                    lineage_edges={"a": ["b"], "b": ["a"]},
                )
            )

    def test_all_dropout_batch_uses_sector_baseline(self) -> None:
        slot = BerthingRequestSlot("R-DROP", "IMO_MISSING", "CHUANSAN_CONTAINER", "2026-12-06T06:00:00Z")
        packed = self.service.pack_single(slot, self.telemetry)
        self.assertEqual(packed.fallback_tier, "harbor_sector_baseline")
        self.assertTrue(packed.valid_mask)
        self.assertEqual(packed.sector_id, "CHUANSAN_CONTAINER")


if __name__ == "__main__":
    unittest.main()
