"""End-to-end integration tests covering CLI, ThreadingHTTPServer API, sample_data, and epoch propagation."""

from __future__ import annotations

from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import tempfile
import threading
import unittest
from urllib.error import HTTPError
from urllib.request import Request, urlopen

from port_tug_feats.cli import main as cli_main
from port_tug_feats.server import create_server


PROJECT_ROOT = Path(__file__).resolve().parents[1]
SAMPLE_DATA_DIR = PROJECT_ROOT / "sample_data"


class TestEndToEnd(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "e2e.sqlite3"
        self.server, self.runtime = create_server("127.0.0.1", 0, db_path=self.db_path)
        self.port = int(self.server.server_address[1])
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        self.runtime.store.close()
        self._thread.join(timeout=3)
        self._tmp.cleanup()

    def _http_json(self, method: str, path: str, payload: dict[str, object] | None = None) -> tuple[int, dict[str, object]]:
        url = f"http://127.0.0.1:{self.port}{path}"
        data = None if payload is None else json.dumps(payload).encode("utf-8")
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = Request(url, data=data, headers=headers, method=method)
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode("utf-8"))
        except HTTPError as err:
            return err.code, json.loads(err.read().decode("utf-8"))

    def test_healthz_and_routes_inventory(self) -> None:
        s1, health = self._http_json("GET", "/healthz")
        self.assertEqual(s1, 200)
        self.assertEqual(health["status"], "ok")
        self.assertEqual(health["schema_version"], "v2")

        s2, routes = self._http_json("GET", "/routes")
        self.assertEqual(s2, 200)
        paths = {r["path"] for r in routes["routes"]}  # type: ignore[index]
        self.assertEqual(
            paths,
            {
                "/healthz",
                "/routes",
                "/api/tug/features",
                "/api/tug/batches",
                "/api/tug/batches/{batch_id}",
                "/api/tug/batches/{batch_id}/retry",
                "/api/tug/schema/upgrade",
                "/api/tug/schema/rollback",
                "/api/tug/ledger",
            },
        )

    def test_http_features_sample_data_roundtrip_and_future_truncation(self) -> None:
        stream_doc = json.loads((SAMPLE_DATA_DIR / "ais_telemetry_stream.json").read_text(encoding="utf-8"))
        req_doc = json.loads((SAMPLE_DATA_DIR / "tug_berth_requests.json").read_text(encoding="utf-8"))
        status, body = self._http_json(
            "POST",
            "/api/tug/features",
            {
                "slots": req_doc["pilotage_requests"],
                "telemetry_frames": stream_doc["telemetry_frames"],
            },
        )
        self.assertEqual(status, 200)
        self.assertEqual(body["batch_status"], "OK")
        self.assertEqual(body["valid_count"], 3)
        frames = body["frames"]  # type: ignore[assignment]
        self.assertEqual(frames[0]["fallback_tier"], "realtime_ais")
        self.assertEqual(frames[0]["future_truncated_count"], 1)
        self.assertEqual(frames[1]["fallback_tier"], "terminal_rolling_window")
        self.assertEqual(frames[2]["fallback_tier"], "realtime_ais")

        s_ldg, ledger_body = self._http_json("GET", "/api/tug/ledger?only_active_epoch=true")
        self.assertEqual(s_ldg, 200)
        self.assertEqual(ledger_body["total_records"], 3)

    def test_upgrade_rollback_invalidates_downstream_caches(self) -> None:
        stream_doc = json.loads((SAMPLE_DATA_DIR / "ais_telemetry_stream.json").read_text(encoding="utf-8"))
        req_doc = json.loads((SAMPLE_DATA_DIR / "tug_berth_requests.json").read_text(encoding="utf-8"))
        self._http_json(
            "POST",
            "/api/tug/features",
            {"slots": req_doc["pilotage_requests"][:1], "telemetry_frames": stream_doc["telemetry_frames"]},
        )
        self._http_json("GET", "/api/tug/ledger")
        self.assertGreater(self.runtime.schema_adapt.cache_size(), 0)
        self.assertGreater(self.runtime.dropout_mux.cache_size(), 0)
        self.assertGreater(self.runtime.ledger.cache_size(), 0)

        s_up, up_body = self._http_json(
            "POST",
            "/api/tug/schema/upgrade",
            {"expected_version": 2, "target_schema": "v3", "reason": "e2e_v3_rollout"},
        )
        self.assertEqual(s_up, 200)
        self.assertEqual(
            set(up_body["invalidated_modules"]),  # type: ignore[arg-type]
            {"ais_drop_fallback", "tug_feat_ledger", "tug_schema_adapt"},
        )
        self.assertEqual(self.runtime.schema_adapt.cache_size(), 0)
        self.assertEqual(self.runtime.dropout_mux.cache_size(), 0)
        self.assertEqual(self.runtime.ledger.cache_size(), 0)

        # Stale expected_version=2 must return HTTP 400 PTF_STALE_SCHEMA_VERSION
        s_stale, stale_body = self._http_json(
            "POST",
            "/api/tug/schema/upgrade",
            {"expected_version": 2, "target_schema": "v1"},
        )
        self.assertEqual(s_stale, 400)
        self.assertEqual(stale_body["error"]["code"], "PTF_STALE_SCHEMA_VERSION")  # type: ignore[index]

        s_rb, rb_body = self._http_json(
            "POST",
            "/api/tug/schema/rollback",
            {"expected_version": 3, "reason": "e2e_rollback_v2"},
        )
        self.assertEqual(s_rb, 200)
        self.assertEqual(rb_body["new_schema"], "v2")

    def test_http_malformed_and_cyclic_lineage_return_400(self) -> None:
        s_bad, bad_body = self._http_json("POST", "/api/tug/features", {"slots": "not_a_list"})
        self.assertEqual(s_bad, 400)
        self.assertEqual(bad_body["error"]["code"], "PTF_INVALID_PAYLOAD")  # type: ignore[index]

        s_cyc, cyc_body = self._http_json(
            "POST",
            "/api/tug/features",
            {
                "slots": [
                    {
                        "request_id": "R-CYC",
                        "vessel_imo": "IMO9451023",
                        "sector_id": "BEILUN_ORE_TERMINAL",
                        "request_ts": "2026-12-06T06:00:00Z",
                    }
                ],
                "telemetry_frames": [],
                "lineage_edges": {"f1": ["f2"], "f2": ["f1"]},
            },
        )
        self.assertEqual(s_cyc, 400)
        self.assertEqual(cyc_body["error"]["code"], "PTF_LINEAGE_CYCLE")  # type: ignore[index]

    def test_cli_demo_and_degraded_subcommands(self) -> None:
        buf_demo = io.StringIO()
        with redirect_stdout(buf_demo):
            self.assertEqual(cli_main(["--db-path", ":memory:", "demo"]), 0)
        demo_out = json.loads(buf_demo.getvalue())
        self.assertEqual(demo_out["mode"], "demo")

        buf_deg = io.StringIO()
        with redirect_stdout(buf_deg):
            self.assertEqual(cli_main(["--db-path", ":memory:", "degraded"]), 0)
        deg_out = json.loads(buf_deg.getvalue())
        self.assertEqual(deg_out["mode"], "degraded")

    def test_cli_upgrade_rollback_and_ledger_export_roundtrip(self) -> None:
        cli_db = Path(self._tmp.name) / "cli.sqlite3"
        export_path = Path(self._tmp.name) / "cli_ledger_export.json"
        with redirect_stdout(io.StringIO()):
            self.assertEqual(
                cli_main(["--db-path", str(cli_db), "upgrade", "--expected-version", "2", "--target-schema", "v3"]),
                0,
            )
            self.assertEqual(
                cli_main(["--db-path", str(cli_db), "rollback", "--expected-version", "3"]),
                0,
            )
            self.assertEqual(
                cli_main(["--db-path", str(cli_db), "ledger", "--export", str(export_path)]),
                0,
            )
        self.assertTrue(export_path.is_file())


if __name__ == "__main__":
    unittest.main()
