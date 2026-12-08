"""Command-line interface for port tugboat feature engine operations."""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any, Sequence

from port_tug_feats.core.tug_wal_store import PortTugError
from port_tug_feats.server import PortTugRuntime
from port_tug_feats.tug_feat_ledger.contracts import LedgerQueryFilter


PROJECT_ROOT = Path(__file__).resolve().parents[2]
SAMPLE_DATA_DIR = PROJECT_ROOT / "sample_data"


def _load_json(path: Path) -> dict[str, Any]:
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def _run_demo(runtime: PortTugRuntime) -> dict[str, Any]:
    stream_doc = _load_json(SAMPLE_DATA_DIR / "ais_telemetry_stream.json")
    req_doc = _load_json(SAMPLE_DATA_DIR / "tug_berth_requests.json")
    payload = {
        "slots": req_doc["pilotage_requests"],
        "telemetry_frames": stream_doc["telemetry_frames"],
    }
    assembled = runtime.handle_assemble_features(payload)
    return {
        "mode": "demo",
        "active_epoch": runtime.vault.current_epoch().to_dict(),
        "assembled": assembled,
    }


def _run_degraded(runtime: PortTugRuntime) -> dict[str, Any]:
    stream_doc = _load_json(SAMPLE_DATA_DIR / "ais_telemetry_stream.json")
    anomaly_doc = _load_json(SAMPLE_DATA_DIR / "ais_dropout_anomalies.json")
    combined_frames = list(stream_doc["telemetry_frames"]) + list(anomaly_doc["corrupted_telemetry_frames"])
    payload = {
        "slots": anomaly_doc["pilotage_requests"],
        "telemetry_frames": combined_frames,
    }
    assembled = runtime.handle_assemble_features(payload)
    return {
        "mode": "degraded",
        "scenario": anomaly_doc.get("scenario_name"),
        "active_epoch": runtime.vault.current_epoch().to_dict(),
        "assembled": assembled,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="port_tug_feats",
        description="Port tugboat pilotage recommendation feature evolution and AIS dropout fallback CLI",
    )
    parser.add_argument("--db-path", default=":memory:", help="SQLite WAL path (default: :memory:)")
    parser.add_argument("--config-dir", default=None, help="Override config directory")

    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("demo", help="Run normal pilotage feature assembly sample workflow")
    sub.add_parser("degraded", help="Run degraded AIS dropout & OOD rejection sample workflow")

    p_asm = sub.add_parser("assemble", help="Assemble feature batch from input JSON file")
    p_asm.add_argument("--input", required=True, help="Path to JSON input containing slots & telemetry_frames")
    p_asm.add_argument("--export", default=None, help="Optional atomic JSON export path for ledger")

    p_upg = sub.add_parser("upgrade", help="Upgrade feature schema generation with optimistic lock")
    p_upg.add_argument("--expected-version", type=int, required=True)
    p_upg.add_argument("--target-schema", required=True, choices=["v1", "v2", "v3"])
    p_upg.add_argument("--reason", default="cli_schema_upgrade")
    p_upg.add_argument("--override-json", default=None, help="Optional JSON string of schema overrides")

    p_rb = sub.add_parser("rollback", help="Roll back feature schema generation with optimistic lock")
    p_rb.add_argument("--expected-version", type=int, required=True)
    p_rb.add_argument("--target-epoch", type=int, default=None)
    p_rb.add_argument("--target-schema", default=None, choices=["v1", "v2", "v3"])
    p_rb.add_argument("--reason", default="cli_schema_rollback")

    p_ldg = sub.add_parser("ledger", help="Query or atomically export archived feature ledger")
    p_ldg.add_argument("--active-only", action="store_true")
    p_ldg.add_argument("--tier", default=None)
    p_ldg.add_argument("--limit", type=int, default=50)
    p_ldg.add_argument("--export", default=None, help="Optional atomic JSON export path")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    runtime = PortTugRuntime.build(db_path=args.db_path, config_dir=args.config_dir)
    try:
        if args.command == "demo":
            result = _run_demo(runtime)
        elif args.command == "degraded":
            result = _run_degraded(runtime)
        elif args.command == "assemble":
            payload = _load_json(Path(args.input))
            result = runtime.handle_assemble_features(payload)
            if args.export:
                export_res = runtime.ledger.export_json(args.export)
                result["export"] = export_res.to_dict()
        elif args.command == "upgrade":
            override = json.loads(args.override_json) if args.override_json else {}
            result = runtime.handle_upgrade_schema(
                {
                    "expected_version": args.expected_version,
                    "target_schema": args.target_schema,
                    "reason": args.reason,
                    "override_params": override,
                }
            )
        elif args.command == "rollback":
            result = runtime.handle_rollback_schema(
                {
                    "expected_version": args.expected_version,
                    "target_epoch_version": args.target_epoch,
                    "target_schema": args.target_schema,
                    "reason": args.reason,
                }
            )
        elif args.command == "ledger":
            report = runtime.ledger.query(
                LedgerQueryFilter(
                    only_active_epoch=args.active_only,
                    fallback_tier=args.tier,
                    limit=args.limit,
                )
            )
            result = report.to_dict()
            if args.export:
                export_res = runtime.ledger.export_json(args.export, query_filter=LedgerQueryFilter(limit=args.limit))
                result["export"] = export_res.to_dict()
        else:
            parser.print_help()
            return 2

        print(json.dumps(result, indent=2, ensure_ascii=False))
        return 0
    except PortTugError as exc:
        print(json.dumps(exc.to_dict(), indent=2, ensure_ascii=False), file=sys.stderr)
        return 1
    finally:
        runtime.store.close()


if __name__ == "__main__":
    raise SystemExit(main())
