"""Unit tests for ais_stream_guard temporal leakage cutoff and lineage DAG validation."""

from __future__ import annotations

import unittest

from port_tug_feats.ais_stream_guard import (
    AisStreamGuardService,
    TelemetryGuardRequest,
)
from port_tug_feats.core import InvalidPayloadError, LineageCycleError


class TestAisStreamGuard(unittest.TestCase):
    def setUp(self) -> None:
        self.service = AisStreamGuardService()

    def _sample_frame(self, frame_id: str, event_ts: str, **extra: object) -> dict[str, object]:
        base: dict[str, object] = {
            "frame_id": frame_id,
            "vessel_imo": "IMO9451023",
            "tug_id": "YONG_GANG_TUO_18",
            "sector_id": "BEILUN_ORE_TERMINAL",
            "event_ts": event_ts,
            "lat": 29.935,
            "lon": 121.884,
            "sog_kn": 5.2,
            "bollard_pull_kn": 650.0,
            "vessel_draft_m": 16.4,
            "tidal_velocity_kn": 2.2,
            "draft_clearance_m": 2.1,
            "wind_drift_kn": 0.8,
            "class_logits": [2.5, 1.0, 0.2, -0.4],
        }
        base.update(extra)
        return base

    def test_future_telemetry_and_label_strictly_truncated(self) -> None:
        past = self._sample_frame("F-PAST", "2026-12-06T05:55:00Z", berth_actual_duration_min=38.0)
        boundary = self._sample_frame("F-EXACT", "2026-12-06T06:00:00Z")
        future = self._sample_frame("F-FUTURE", "2026-12-06T06:00:01Z", berth_actual_duration_min=95.0)

        report = self.service.filter_telemetry(
            TelemetryGuardRequest(
                request_id="REQ-1",
                vessel_imo="IMO9451023",
                sector_id="BEILUN_ORE_TERMINAL",
                request_ts="2026-12-06T06:00:00Z",
                raw_frames=[future, boundary, past],
            )
        )
        self.assertEqual(report.future_truncated_count, 1)
        self.assertEqual(report.future_truncated_ids, ("F-FUTURE",))
        self.assertEqual(report.stripped_label_count, 1)
        self.assertEqual([f.frame_id for f in report.accepted_frames], ["F-PAST", "F-EXACT"])
        self.assertEqual(report.accepted_frames[0].stripped_labels, ("berth_actual_duration_min",))

    def test_mutating_future_events_never_alters_past_features(self) -> None:
        past = self._sample_frame("F-PAST", "2026-12-06T05:58:00Z")
        future_v1 = self._sample_frame("F-FUT", "2026-12-06T06:15:00Z", bollard_pull_kn=200.0)
        future_v2 = self._sample_frame("F-FUT", "2026-12-06T06:15:00Z", bollard_pull_kn=990.0)

        r1 = self.service.filter_telemetry(
            TelemetryGuardRequest("REQ-INV", "IMO9451023", "BEILUN_ORE_TERMINAL", "2026-12-06T06:00:00Z", [past, future_v1])
        )
        r2 = self.service.filter_telemetry(
            TelemetryGuardRequest("REQ-INV", "IMO9451023", "BEILUN_ORE_TERMINAL", "2026-12-06T06:00:00Z", [past, future_v2])
        )
        self.assertEqual(r1.accepted_frames, r2.accepted_frames)

    def test_timezone_offset_utc_equivalence(self) -> None:
        utc_epoch, utc_iso = self.service.normalize_timestamp("2026-12-06T06:00:00Z")
        cst_epoch, cst_iso = self.service.normalize_timestamp("2026-12-06T14:00:00+08:00")
        self.assertEqual(utc_epoch, cst_epoch)
        self.assertEqual(utc_iso, cst_iso)

    def test_half_open_window_boundary_no_double_count(self) -> None:
        timestamps = [
            "2026-12-06T04:00:00Z",
            "2026-12-06T05:00:00Z",
            "2026-12-06T05:30:00Z",
            "2026-12-06T06:00:00Z",
        ]
        windows = [
            ("2026-12-06T04:00:00Z", "2026-12-06T05:00:00Z"),
            ("2026-12-06T05:00:00Z", "2026-12-06T06:00:00Z"),
        ]
        counts = self.service.count_in_half_open_windows(timestamps, windows)
        self.assertEqual(counts[0]["count"], 1)
        self.assertEqual(counts[1]["count"], 2)
        self.assertEqual(sum(c["count"] for c in counts), 3)

    def test_lineage_cycle_detected_non_recursive(self) -> None:
        cyclic_graph = {
            "raw_ais": [],
            "node_a": ["node_b"],
            "node_b": ["node_c"],
            "node_c": ["node_a"],
        }
        with self.assertRaises(LineageCycleError) as ctx:
            self.service.validate_lineage(cyclic_graph)
        self.assertEqual(ctx.exception.code, "PTF_LINEAGE_CYCLE")
        self.assertGreaterEqual(len(ctx.exception.details["cycle_path"]), 3)

    def test_self_referential_lineage_rejected(self) -> None:
        with self.assertRaises(LineageCycleError) as ctx:
            self.service.validate_lineage({"feature_norm": ["feature_norm"]})
        self.assertEqual(ctx.exception.details["cycle_path"], ["feature_norm", "feature_norm"])

    def test_malformed_timestamp_and_non_finite_fields_dropped_or_rejected(self) -> None:
        with self.assertRaises(InvalidPayloadError):
            self.service.normalize_timestamp("not-a-timestamp")
        bad_nan = self._sample_frame("F-NAN", "2026-12-06T05:59:00Z", bollard_pull_kn=float("nan"))
        bad_ts = self._sample_frame("F-BADTS", "invalid-ts")
        report = self.service.filter_telemetry(
            TelemetryGuardRequest("REQ-BAD", "IMO9451023", "BEILUN_ORE_TERMINAL", "2026-12-06T06:00:00Z", [bad_nan, bad_ts])
        )
        self.assertEqual(len(report.accepted_frames), 0)
        self.assertEqual(report.malformed_dropped_count, 2)


if __name__ == "__main__":
    unittest.main()
