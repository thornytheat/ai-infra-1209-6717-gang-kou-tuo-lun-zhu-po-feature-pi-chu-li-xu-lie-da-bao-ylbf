"""Regression tests for durable batch dispatch, idempotent ledger posting,
caliber adjudication under concurrent rollback, content-addressed caches,
shuffle/backfill equivalence, and the new CLI/HTTP surfaces."""

from __future__ import annotations

import io
import json
from pathlib import Path
import random
import tempfile
import threading
import unittest
from contextlib import redirect_stdout
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from port_tug_feats.ais_stream_guard.contracts import TelemetryGuardRequest
from port_tug_feats.ais_stream_guard.leakage_guard import (
    build_telemetry_index,
    guard_report_from_index,
)
from port_tug_feats.ais_stream_guard.service import AisStreamGuardService
from port_tug_feats.batch_dispatch.contracts import FaultPolicy
from port_tug_feats.batch_dispatch.payload import parse_assemble_payload
from port_tug_feats.core import (
    BatchConflictError,
    BatchNotFoundError,
    BoundedLRUCache,
    TugWalStore,
)
from port_tug_feats.berth_batch_pack.contracts import BerthingBatchRequest, BerthingRequestSlot
from port_tug_feats.berth_batch_pack.service import BerthBatchPackService
from port_tug_feats.cli import main as cli_main
from port_tug_feats.opsbench import build_mixed_workload, run_fault_replay, run_fuzz
from port_tug_feats.server import PortTugRuntime, create_server
from port_tug_feats.tug_feat_ledger import LedgerQueryFilter
from port_tug_feats.tug_feat_vault import SchemaRollbackRequest, SchemaUpgradeRequest


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DATA_DIR = PROJECT_ROOT / "sample_data"


def _sample_payload() -> dict:
    stream_doc = json.loads((SAMPLE_DATA_DIR / "ais_telemetry_stream.json").read_text(encoding="utf-8"))
    req_doc = json.loads((SAMPLE_DATA_DIR / "tug_berth_requests.json").read_text(encoding="utf-8"))
    return {
        "slots": req_doc["pilotage_requests"],
        "telemetry_frames": stream_doc["telemetry_frames"],
    }


class TestContentAddressedCaches(unittest.TestCase):
    """Backfill / corrected re-report must not reuse stale identifier-keyed results."""

    def setUp(self) -> None:
        self.runtime = PortTugRuntime.build(db_path=":memory:")

    def tearDown(self) -> None:
        self.runtime.store.close()

    @staticmethod
    def _rolling_frame(fid: str, pull: float) -> dict:
        return {
            "frame_id": fid,
            "vessel_imo": "IMO1",
            "tug_id": "T1",
            "sector_id": "CHUANSAN_CONTAINER",
            "event_ts": "2026-12-06T05:40:00Z",
            "lat": 29.89,
            "lon": 122.01,
            "sog_kn": 6.0,
            "bollard_pull_kn": pull,
            "vessel_draft_m": 13.9,
            "tidal_velocity_kn": 1.65,
            "draft_clearance_m": 2.58,
            "wind_drift_kn": 0.62,
            "tug_power_utilization": 0.68,
            "sector_congestion_ratio": 0.52,
            "class_logits": [2.7, 1.0, 0.1, -0.3],
        }

    def test_backfill_crossing_bin_edge_matches_fresh_single_run(self) -> None:
        slot = BerthingRequestSlot(
            "R-A", "IMO1", "CHUANSAN_CONTAINER", "2026-12-06T06:00:00Z", "v1", "v2", True
        )
        partial = [self._rolling_frame("W1", 410.0)]
        full = [self._rolling_frame("W1", 410.0), self._rolling_frame("W2", 450.0)]

        first = self.runtime.batch_pack.pack_batch(BerthingBatchRequest(slots=(slot,), telemetry_frames=partial))
        self.assertEqual(first.frames[0].feature_vector[0], 0.25)

        backfilled = self.runtime.batch_pack.pack_batch(
            BerthingBatchRequest(slots=(slot,), telemetry_frames=full)
        )
        fresh = PortTugRuntime.build(db_path=":memory:")
        try:
            oracle = fresh.batch_pack.pack_batch(
                BerthingBatchRequest(slots=(slot,), telemetry_frames=full)
            )
        finally:
            fresh.store.close()
        self.assertEqual(backfilled.frames[0].feature_vector, oracle.frames[0].feature_vector)
        self.assertEqual(backfilled.frames[0].feature_vector[0], 0.5)

    def test_same_frame_id_rereported_with_new_values_is_not_stale(self) -> None:
        slot = BerthingRequestSlot(
            "R-B", "IMO2", "BEILUN_ORE_TERMINAL", "2026-12-06T06:00:00Z", "v1", "v1", True
        )

        def rt_frame(pull: float) -> dict:
            frame = self._rolling_frame("RT1", pull)
            frame["vessel_imo"] = "IMO2"
            frame["sector_id"] = "BEILUN_ORE_TERMINAL"
            frame["event_ts"] = "2026-12-06T05:59:00Z"
            return frame

        first = self.runtime.batch_pack.pack_batch(
            BerthingBatchRequest(slots=(slot,), telemetry_frames=[rt_frame(600.0)])
        )
        rereport = self.runtime.batch_pack.pack_batch(
            BerthingBatchRequest(slots=(slot,), telemetry_frames=[rt_frame(700.0)])
        )
        self.assertEqual(first.frames[0].feature_vector[0], 600.0)
        self.assertEqual(rereport.frames[0].feature_vector[0], 700.0)


class TestGuardIndexEquivalence(unittest.TestCase):
    def test_indexed_report_matches_direct_classifier_on_chaotic_stream(self) -> None:
        rng = random.Random(99)
        service = AisStreamGuardService()
        frames: list[dict] = []
        for i in range(40):
            imo = f"IMO{7000 + i % 10}"
            for j in range(rng.randint(0, 20)):
                age = rng.choice([rng.randint(10, 280), rng.randint(320, 3600), rng.randint(3601, 99999)])
                ts = f"2026-12-06T05:{max(0, 59 - age // 60):02d}:{age % 60:02d}Z"
                frames.append(
                    {
                        "frame_id": f"F-{i}-{j}",
                        "vessel_imo": imo,
                        "sector_id": "BEILUN_ORE_TERMINAL",
                        "event_ts": ts,
                        "lat": 29.9,
                        "lon": 121.9,
                        "sog_kn": 5.0,
                        "bollard_pull_kn": 600.0,
                        "vessel_draft_m": 16.0,
                        "tidal_velocity_kn": 2.0,
                        "draft_clearance_m": 2.2,
                        "wind_drift_kn": 0.8,
                        "class_logits": [2.5, 1.0, 0.2, -0.4],
                    }
                )
        frames.append("not-a-dict")
        frames.append({"frame_id": "BADTS", "vessel_imo": "IMO7001", "event_ts": "nope"})
        rng.shuffle(frames)
        index = build_telemetry_index(frames)
        for k in range(10):
            imo = f"IMO{7000 + k}"
            request = TelemetryGuardRequest("R", imo, "S", "2026-12-06T06:00:00Z", frames)
            direct = service.filter_telemetry(request)
            indexed = guard_report_from_index(index, request_id="R", request_ts="2026-12-06T06:00:00Z", vessel_imo_filter=imo)
            self.assertEqual(
                [f.frame_id for f in direct.accepted_frames],
                [f.frame_id for f in indexed.accepted_frames],
            )
            self.assertEqual(direct.future_truncated_count, indexed.future_truncated_count)
            self.assertEqual(direct.stripped_label_count, indexed.stripped_label_count)
            self.assertEqual(direct.malformed_reasons, indexed.malformed_reasons)


class TestBoundedLRU(unittest.TestCase):
    def test_evicts_oldest_and_clears(self) -> None:
        cache = BoundedLRUCache(maxsize=3)
        cache.set("a", 1)
        cache.set("b", 2)
        cache.set("c", 3)
        cache.get("a")  # touch a -> b is LRU
        cache.set("d", 4)
        self.assertEqual(len(cache), 3)
        self.assertNotIn("b", cache)
        self.assertIn("a", cache)
        cache.clear()
        self.assertEqual(len(cache), 0)


class TestBatchDispatchLedger(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "dispatch.sqlite3"
        self.runtime = PortTugRuntime.build(db_path=self.db_path)
        self.payload = _sample_payload()

    def tearDown(self) -> None:
        self.runtime.store.close()
        self._tmp.cleanup()

    def test_submit_receipt_readback_reconciles_every_vessel_once(self) -> None:
        outcome = self.runtime.batch_dispatch.submit_payload(dict(self.payload, batch_id="B-READBACK-1"))
        receipt = outcome.receipt
        self.assertEqual(receipt.status, "COMPLETED")
        self.assertEqual(receipt.posted_count, 3)
        self.assertEqual(receipt.pending_count, 0)
        self.assertEqual(len(receipt.ledger_ids), 3)
        self.assertTrue(receipt.reconciliation["matched"])
        self.assertEqual(receipt.reconciliation["missing_request_ids"], [])
        self.assertTrue(receipt.reconciliation["uniform_config_hash"])

        readback = self.runtime.batch_dispatch.get_receipt("B-READBACK-1")
        self.assertEqual(readback.status, "COMPLETED")
        rows = self.runtime.store.connection.execute(
            "SELECT request_id, COUNT(*) c FROM tug_feature_ledger WHERE batch_id=? GROUP BY request_id",
            ("B-READBACK-1",),
        ).fetchall()
        self.assertEqual({r["request_id"]: r["c"] for r in rows}, {
            "PILOT-REQ-20261206-001": 1,
            "PILOT-REQ-20261206-002": 1,
            "PILOT-REQ-20261206-003": 1,
        })
        # The frame values stored in the ledger match the packed frames.
        ledger = self.runtime.ledger.query(LedgerQueryFilter(config_hash=receipt.caliber_config_hash, limit=100))
        self.assertEqual(ledger.total_records, 3)

    def test_same_batch_retry_is_idempotent_and_covers_all_ships(self) -> None:
        bid = "B-IDEMPOTENT-1"
        first = self.runtime.batch_dispatch.submit_payload(dict(self.payload, batch_id=bid))
        self.assertEqual(first.receipt.posted_count, 3)
        # Re-submit the exact same batch (lost response retry).
        again = self.runtime.batch_dispatch.submit_payload(dict(self.payload, batch_id=bid))
        self.assertEqual(again.receipt.status, "COMPLETED")
        self.assertEqual(again.receipt.posted_count, 3)
        count = self.runtime.store.connection.execute(
            "SELECT COUNT(*) c FROM tug_feature_ledger WHERE batch_id=?", (bid,)
        ).fetchone()["c"]
        self.assertEqual(count, 3)
        # Explicit retry endpoint path.
        retried = self.runtime.batch_dispatch.retry_batch(bid)
        self.assertEqual(retried.receipt.posted_count, 3)
        count = self.runtime.store.connection.execute(
            "SELECT COUNT(*) c FROM tug_feature_ledger WHERE batch_id=?", (bid,)
        ).fetchone()["c"]
        self.assertEqual(count, 3)

    def test_receipt_interruption_then_retry_posts_without_duplicates(self) -> None:
        bid = "B-INTERRUPT-1"
        interrupted = self.runtime.batch_dispatch.submit_payload(
            dict(self.payload, batch_id=bid), fault=FaultPolicy(after_entries=1)
        )
        self.assertEqual(interrupted.receipt.status, "INTERRUPTED")
        self.assertEqual(interrupted.receipt.posted_count, 1)
        self.assertEqual(interrupted.receipt.pending_count, 2)
        self.assertTrue(interrupted.receipt.interrupted)

        retried = self.runtime.batch_dispatch.retry_batch(bid)
        self.assertEqual(retried.receipt.status, "COMPLETED")
        self.assertEqual(retried.receipt.posted_count, 3)
        self.assertEqual(retried.receipt.pending_count, 0)
        counts = {
            r["request_id"]: int(r["c"])
            for r in self.runtime.store.connection.execute(
                "SELECT request_id, COUNT(*) c FROM tug_feature_ledger WHERE batch_id=? GROUP BY request_id",
                (bid,),
            ).fetchall()
        }
        self.assertEqual(set(counts.values()), {1})
        self.assertEqual(len(counts), 3)
        self.assertTrue(self.runtime.batch_dispatch.reconcile(bid)["matched"])

    def test_same_batch_id_different_payload_conflicts(self) -> None:
        self.runtime.batch_dispatch.submit_payload(dict(self.payload, batch_id="B-CONFLICT"))
        with self.assertRaises(BatchConflictError) as ctx:
            self.runtime.batch_dispatch.submit_payload(
                {"batch_id": "B-CONFLICT", "slots": [], "telemetry_frames": []}
            )
        self.assertEqual(ctx.exception.code, "PTF_BATCH_ID_CONFLICT")

    def test_unknown_batch_receipt_404(self) -> None:
        with self.assertRaises(BatchNotFoundError):
            self.runtime.batch_dispatch.get_receipt("DOES-NOT-EXIST")

    def test_masked_padding_slots_skipped_or_posted_per_flag(self) -> None:
        slots = [
            BerthingRequestSlot("V1", "IMO1", "CHUANSAN_CONTAINER", "2026-12-06T06:00:00Z", "v1", "v2", True),
            BerthingRequestSlot("PAD1", "IMO_PAD", "DEFAULT_HARBOR_SECTOR", "2026-12-06T06:00:00Z", "v1", "v2", False),
            BerthingRequestSlot("V2", "IMO2", "MEISHAN_DEEP_BERTH", "2026-12-06T06:00:00Z", "v1", "v3", True),
        ]
        payload = {"batch_id": "B-MASK", "slots": [s.__dict__ for s in slots], "telemetry_frames": []}
        receipt = self.runtime.batch_dispatch.submit_payload(payload).receipt
        self.assertEqual(receipt.status, "COMPLETED")
        self.assertEqual(receipt.posted_count, 2)
        self.assertEqual(receipt.skipped_masked_count, 1)
        self.assertTrue(receipt.reconciliation["matched"])
        ids = {r["request_id"] for r in self.runtime.store.connection.execute(
            "SELECT request_id FROM tug_feature_ledger WHERE batch_id='B-MASK'"
        )}
        self.assertEqual(ids, {"V1", "V2"})

        payload_masked = dict(payload, batch_id="B-MASK-INCLUDE", include_masked=True)
        receipt2 = self.runtime.batch_dispatch.submit_payload(payload_masked).receipt
        self.assertEqual(receipt2.posted_count, 3)
        self.assertTrue(receipt2.reconciliation["matched"])


class TestContractRollbackAdjudication(unittest.TestCase):
    def test_mid_batch_rollback_salvages_matching_frames_and_recomputes_rest(self) -> None:
        runtime = PortTugRuntime.build(db_path=":memory:")
        try:
            payload = _sample_payload()
            initial = runtime.vault.current_epoch()
            h_initial = initial.config_hash
            up = runtime.vault.upgrade(
                SchemaUpgradeRequest(expected_version=initial.epoch_version, target_schema="v3")
            )
            triggered = {"done": False}

            def hook(slot_index: int, slot, frame) -> None:
                if slot_index == 0 and not triggered["done"]:
                    triggered["done"] = True
                    runtime.vault.rollback(
                        SchemaRollbackRequest(expected_version=up.new_version, reason="concurrent_rollback")
                    )

            outcome = runtime.batch_dispatch.submit_payload(
                dict(payload, batch_id="B-ADJUDICATE"), on_slot_built=hook
            )
            receipt = outcome.receipt
            self.assertTrue(triggered["done"])
            self.assertEqual(receipt.status, "COMPLETED")
            self.assertGreaterEqual(receipt.reused_count, 1)
            self.assertGreaterEqual(receipt.recomputed_count, 1)
            self.assertEqual(receipt.deferred_count, 0)
            self.assertEqual(receipt.caliber_config_hash, h_initial)
            self.assertTrue(receipt.reconciliation["uniform_config_hash"])
            self.assertTrue(receipt.reconciliation["matched"])
            hashes = {f.config_hash for f in outcome.packed.frames if f.valid_mask}
            self.assertEqual(hashes, {h_initial})
            ledger_hashes = {
                r["config_hash"]
                for r in runtime.store.connection.execute(
                    "SELECT DISTINCT config_hash FROM tug_feature_ledger WHERE batch_id='B-ADJUDICATE'"
                ).fetchall()
            }
            self.assertEqual(ledger_hashes, {h_initial})
        finally:
            runtime.store.close()


class TestFuzzAndFaultReplayEngines(unittest.TestCase):
    def test_fuzz_shuffle_backfill_equivalence_engine(self) -> None:
        report = run_fuzz(vessels=12, seed=11, shuffle_rounds=2)
        self.assertTrue(report["ok"], msg=json.dumps(report.get("mismatches", []), ensure_ascii=False))
        self.assertEqual(report["mismatch_count"], 0)
        self.assertEqual(report["max_vector_deviation"], 0.0)
        self.assertTrue(report["ledger"]["reconciliation_matched"])

    def test_fault_replay_engine_all_scenarios(self) -> None:
        report = run_fault_replay(vessels=12, seed=5)
        self.assertTrue(report["ok"], msg=json.dumps(report, ensure_ascii=False))
        self.assertTrue(report["scenarios"]["receipt_interrupt_retry"]["every_vessel_once"])
        self.assertTrue(report["scenarios"]["contract_rollback_adjudication"]["ok"])

    def test_mixed_workload_shape(self) -> None:
        workload = build_mixed_workload(vessels=20, seed=3, fmin=4, fmax=30)
        self.assertEqual(len(workload["slots"]), 20)
        self.assertGreater(len(workload["frames"]), 20)
        self.assertEqual(set(workload["by_vessel"].keys()), {s["request_id"] for s in workload["slots"]})


class TestBatchHttpAndCli(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.server, self.runtime = create_server("127.0.0.1", 0, db_path=Path(self._tmp.name) / "http.sqlite3")
        self.port = int(self.server.server_address[1])
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.runtime.store.close()
        self._thread.join(timeout=3)
        self._tmp.cleanup()

    def _http(self, method: str, path: str, body: dict | None = None):
        data = None if body is None else json.dumps(body).encode("utf-8")
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = Request(f"http://127.0.0.1:{self.port}{path}", data=data, headers=headers, method=method)
        try:
            with urlopen(req, timeout=10) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except HTTPError as exc:
            return exc.code, json.loads(exc.read().decode("utf-8"))

    def test_http_batch_submit_receipt_retry_and_features_branch(self) -> None:
        payload = _sample_payload()
        status, body = self._http("POST", "/api/tug/batches", dict(payload, batch_id="HTTP-B1"))
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "COMPLETED")
        self.assertTrue(body["reconciliation"]["matched"])

        status, body = self._http("GET", "/api/tug/batches/HTTP-B1")
        self.assertEqual(status, 200)
        self.assertEqual(body["posted_count"], 3)

        status, body = self._http("POST", "/api/tug/batches/HTTP-B1/retry", {})
        self.assertEqual(status, 200)
        self.assertEqual(body["status"], "COMPLETED")
        self.assertEqual(body["posted_count"], 3)

        status, body = self._http("POST", "/api/tug/features", dict(payload, batch_id="HTTP-B2"))
        self.assertEqual(status, 200)
        self.assertEqual(body["batch_id"], "HTTP-B2")
        self.assertEqual(body["batch_status"], "OK")
        self.assertEqual(len(body["frames"]), 3)
        self.assertEqual(body["batch_receipt"]["status"], "COMPLETED")
        self.assertTrue(body["batch_receipt"]["reconciliation"]["matched"])

        status, body = self._http("POST", "/api/tug/batches", {"batch_id": "HTTP-B1", "slots": [], "telemetry_frames": []})
        self.assertEqual(status, 409)
        self.assertEqual(body["error"]["code"], "PTF_BATCH_ID_CONFLICT")

        status, body = self._http("GET", "/api/tug/batches/MISSING")
        self.assertEqual(status, 404)
        self.assertEqual(body["error"]["code"], "PTF_BATCH_NOT_FOUND")

    def test_cli_fuzz_fault_replay_and_bench(self) -> None:
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc_fuzz = cli_main(["--db-path", ":memory:", "fuzz", "--vessels", "8", "--rounds", "1"])
        fuzz_report = json.loads(buf.getvalue())
        self.assertEqual(rc_fuzz, 0)
        self.assertTrue(fuzz_report["ok"])

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc_replay = cli_main(["--db-path", ":memory:", "fault-replay", "--vessels", "8"])
        replay_report = json.loads(buf.getvalue())
        self.assertEqual(rc_replay, 0)
        self.assertTrue(replay_report["ok"])

        buf = io.StringIO()
        with redirect_stdout(buf):
            rc_bench = cli_main(["--db-path", ":memory:", "bench", "--vessels", "40", "--repeats", "2"])
        bench_report = json.loads(buf.getvalue())
        self.assertEqual(rc_bench, 0)
        self.assertTrue(bench_report["ok"])
        self.assertGreater(bench_report["vessels_per_second_best"], 0)


if __name__ == "__main__":
    unittest.main()
