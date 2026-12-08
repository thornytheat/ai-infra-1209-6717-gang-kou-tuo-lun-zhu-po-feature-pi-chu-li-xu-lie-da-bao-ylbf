"""Standard-library ThreadingHTTPServer exposing port tugboat feature APIs."""

from __future__ import annotations

from dataclasses import dataclass
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs, urlparse

from port_tug_feats.ais_drop_fallback.service import AisDropFallbackService
from port_tug_feats.ais_stream_guard.service import AisStreamGuardService
from port_tug_feats.berth_batch_pack.contracts import (
    BerthingBatchRequest,
    BerthingRequestSlot,
)
from port_tug_feats.berth_batch_pack.service import BerthBatchPackService
from port_tug_feats.core.tug_wal_store import (
    DEFAULT_CONFIG_DIR,
    DEFAULT_DB_PATH,
    InvalidPayloadError,
    PortTugError,
    TugWalStore,
)
from port_tug_feats.tide_welford_stat.service import TideWelfordService
from port_tug_feats.tug_feat_ledger.contracts import LedgerQueryFilter
from port_tug_feats.tug_feat_ledger.service import TugFeatLedgerService
from port_tug_feats.tug_feat_vault.contracts import (
    SchemaRollbackRequest,
    SchemaUpgradeRequest,
)
from port_tug_feats.tug_feat_vault.service import TugFeatVaultService
from port_tug_feats.tug_schema_adapt.service import TugSchemaAdaptService


ROUTE_CATALOG: list[dict[str, str]] = [
    {"method": "GET", "path": "/healthz", "description": "Service health, active schema epoch, and storage mode"},
    {"method": "GET", "path": "/routes", "description": "List available HTTP endpoints"},
    {"method": "POST", "path": "/api/tug/features", "description": "Assemble leakage-guarded, fallback-protected feature frames"},
    {"method": "POST", "path": "/api/tug/schema/upgrade", "description": "Optimistic-locked schema upgrade and downstream cache invalidation"},
    {"method": "POST", "path": "/api/tug/schema/rollback", "description": "Optimistic-locked schema rollback and epoch restoration"},
    {"method": "GET", "path": "/api/tug/ledger", "description": "Query config-hash-bound assembled frame and dropout audit ledger"},
]


@dataclass
class PortTugRuntime:
    """Cohesive runtime wiring all seven domain services onto one WAL store and epoch bus."""

    store: TugWalStore
    guard: AisStreamGuardService
    welford: TideWelfordService
    schema_adapt: TugSchemaAdaptService
    dropout_mux: AisDropFallbackService
    batch_pack: BerthBatchPackService
    vault: TugFeatVaultService
    ledger: TugFeatLedgerService

    @classmethod
    def build(
        cls,
        *,
        db_path: Path | str | None = None,
        config_dir: Path | str | None = None,
    ) -> "PortTugRuntime":
        store = TugWalStore(db_path=db_path or DEFAULT_DB_PATH, config_dir=config_dir or DEFAULT_CONFIG_DIR)
        lineage_edges = store.specs.get("compatibility_rules", {}).get("lineage_dag_edges", {})
        guard = AisStreamGuardService(default_lineage_edges=lineage_edges)
        welford = TideWelfordService(reference_moments=store.baselines.get("reference_moments"))
        schema_adapt = TugSchemaAdaptService(store=store)
        dropout_mux = AisDropFallbackService(store=store, welford_service=welford)
        batch_pack = BerthBatchPackService(
            store=store,
            guard_service=guard,
            welford_service=welford,
            fallback_service=dropout_mux,
            schema_service=schema_adapt,
        )
        vault = TugFeatVaultService(store=store)
        ledger = TugFeatLedgerService(store=store)
        return cls(
            store=store,
            guard=guard,
            welford=welford,
            schema_adapt=schema_adapt,
            dropout_mux=dropout_mux,
            batch_pack=batch_pack,
            vault=vault,
            ledger=ledger,
        )

    def handle_assemble_features(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise InvalidPayloadError("Request payload must be a JSON object.")
        raw_slots = payload.get("slots")
        if raw_slots is None and "requests" in payload:
            raw_slots = payload.get("requests")
        if not isinstance(raw_slots, list):
            raise InvalidPayloadError("Field 'slots' must be a list of berthing request slots.")

        telemetry_frames = payload.get("telemetry_frames")
        if telemetry_frames is None:
            telemetry_frames = []
        if not isinstance(telemetry_frames, list):
            raise InvalidPayloadError("Field 'telemetry_frames' must be a list.")

        lineage_edges = payload.get("lineage_edges")
        if lineage_edges is not None and not isinstance(lineage_edges, dict):
            raise InvalidPayloadError("Field 'lineage_edges' must be a mapping of node -> dependencies.")

        slots: list[BerthingRequestSlot] = []
        for idx, item in enumerate(raw_slots):
            if not isinstance(item, dict):
                raise InvalidPayloadError(f"Slot at index {idx} must be a JSON object.")
            req_id = str(item.get("request_id") or "").strip()
            vessel_imo = str(item.get("vessel_imo") or "").strip()
            sector_id = str(item.get("sector_id") or "DEFAULT_HARBOR_SECTOR").strip()
            request_ts = item.get("request_ts")
            valid_mask = bool(item.get("valid_mask", True))
            if valid_mask and (not req_id or not vessel_imo or not request_ts):
                raise InvalidPayloadError(
                    f"Valid slot at index {idx} requires 'request_id', 'vessel_imo', and 'request_ts'."
                )
            slots.append(
                BerthingRequestSlot(
                    request_id=req_id or f"PAD-SLOT-{idx}",
                    vessel_imo=vessel_imo or "PAD_IMO",
                    sector_id=sector_id,
                    request_ts=str(request_ts or "1970-01-01T00:00:00Z"),
                    source_schema=str(item.get("source_schema") or "v1"),
                    target_schema=(str(item["target_schema"]) if item.get("target_schema") else None),
                    valid_mask=valid_mask,
                )
            )

        packed = self.batch_pack.pack_batch(
            BerthingBatchRequest(
                slots=tuple(slots),
                telemetry_frames=telemetry_frames,
                lineage_edges=lineage_edges,
            )
        )
        archive_ids = self.ledger.archive_batch(packed, include_masked=bool(payload.get("include_masked", False)))
        out = packed.to_dict()
        out["archived_ledger_ids"] = archive_ids
        return out

    def handle_upgrade_schema(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise InvalidPayloadError("Request payload must be a JSON object.")
        if "expected_version" not in payload or "target_schema" not in payload:
            raise InvalidPayloadError("Fields 'expected_version' and 'target_schema' are required.")
        expected = payload["expected_version"]
        if not isinstance(expected, int) or isinstance(expected, bool):
            raise InvalidPayloadError("Field 'expected_version' must be an integer.")
        override = payload.get("override_params") or {}
        if not isinstance(override, dict):
            raise InvalidPayloadError("Field 'override_params' must be a JSON object.")
        result = self.vault.upgrade(
            SchemaUpgradeRequest(
                expected_version=expected,
                target_schema=str(payload["target_schema"]),
                reason=str(payload.get("reason") or "api_schema_upgrade"),
                override_params=override,
            )
        )
        return result.to_dict()

    def handle_rollback_schema(self, payload: dict[str, Any]) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise InvalidPayloadError("Request payload must be a JSON object.")
        if "expected_version" not in payload:
            raise InvalidPayloadError("Field 'expected_version' is required.")
        expected = payload["expected_version"]
        if not isinstance(expected, int) or isinstance(expected, bool):
            raise InvalidPayloadError("Field 'expected_version' must be an integer.")
        target_epoch = payload.get("target_epoch_version")
        if target_epoch is not None and (not isinstance(target_epoch, int) or isinstance(target_epoch, bool)):
            raise InvalidPayloadError("Field 'target_epoch_version' must be an integer.")
        target_schema = payload.get("target_schema")
        result = self.vault.rollback(
            SchemaRollbackRequest(
                expected_version=expected,
                target_epoch_version=target_epoch,
                target_schema=(str(target_schema) if target_schema is not None else None),
                reason=str(payload.get("reason") or "api_schema_rollback"),
            )
        )
        return result.to_dict()

    def handle_query_ledger(self, query_params: dict[str, list[str]]) -> dict[str, Any]:
        cfg_hash = query_params.get("config_hash", [None])[0]
        tier = query_params.get("fallback_tier", [None])[0]
        active_only = query_params.get("only_active_epoch", ["false"])[0].lower() in ("1", "true", "yes")
        raw_limit = query_params.get("limit", ["100"])[0]
        try:
            limit = int(raw_limit)
        except ValueError as exc:
            raise InvalidPayloadError("Query parameter 'limit' must be an integer.") from exc

        report = self.ledger.query(
            LedgerQueryFilter(
                config_hash=cfg_hash,
                only_active_epoch=active_only,
                fallback_tier=tier,
                limit=limit,
            )
        )
        return report.to_dict()


def make_request_handler(runtime: PortTugRuntime) -> type[BaseHTTPRequestHandler]:
    """Create BaseHTTPRequestHandler bound to a PortTugRuntime instance."""

    class PortTugRequestHandler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, format: str, *args: Any) -> None:
            return

        def _send_json(self, status_code: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status_code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def _read_json_body(self) -> dict[str, Any]:
            length_hdr = self.headers.get("Content-Length")
            if length_hdr is None:
                raise InvalidPayloadError("Missing Content-Length header.")
            try:
                content_length = int(length_hdr)
            except ValueError as exc:
                raise InvalidPayloadError("Invalid Content-Length header.") from exc
            if content_length <= 0 or content_length > 4 * 1024 * 1024:
                raise InvalidPayloadError("Request body size out of bounds.")
            raw = self.rfile.read(content_length)
            try:
                parsed = json.loads(raw.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise InvalidPayloadError(f"Malformed JSON body: {exc}") from exc
            if not isinstance(parsed, dict):
                raise InvalidPayloadError("JSON request body must be an object.")
            return parsed

        def do_GET(self) -> None:
            parsed = urlparse(self.path)
            try:
                if parsed.path == "/healthz":
                    epoch = runtime.vault.current_epoch()
                    self._send_json(
                        HTTPStatus.OK,
                        {
                            "status": "ok",
                            "service": "port-tug-feats",
                            "epoch_version": epoch.epoch_version,
                            "schema_version": epoch.schema_version,
                            "config_hash": epoch.config_hash,
                            "storage_mode": runtime.store.storage_mode,
                        },
                    )
                elif parsed.path == "/routes":
                    self._send_json(HTTPStatus.OK, {"routes": ROUTE_CATALOG})
                elif parsed.path == "/api/tug/ledger":
                    params = parse_qs(parsed.query)
                    result = runtime.handle_query_ledger(params)
                    self._send_json(HTTPStatus.OK, result)
                else:
                    self._send_json(
                        HTTPStatus.NOT_FOUND,
                        {"error": {"code": "PTF_NOT_FOUND", "message": f"Unknown route: {parsed.path}"}},
                    )
            except PortTugError as exc:
                self._send_json(exc.http_status, exc.to_dict())

        def do_POST(self) -> None:
            parsed = urlparse(self.path)
            try:
                payload = self._read_json_body()
                if parsed.path == "/api/tug/features":
                    result = runtime.handle_assemble_features(payload)
                    self._send_json(HTTPStatus.OK, result)
                elif parsed.path == "/api/tug/schema/upgrade":
                    result = runtime.handle_upgrade_schema(payload)
                    self._send_json(HTTPStatus.OK, result)
                elif parsed.path == "/api/tug/schema/rollback":
                    result = runtime.handle_rollback_schema(payload)
                    self._send_json(HTTPStatus.OK, result)
                else:
                    self._send_json(
                        HTTPStatus.NOT_FOUND,
                        {"error": {"code": "PTF_NOT_FOUND", "message": f"Unknown route: {parsed.path}"}},
                    )
            except PortTugError as exc:
                self._send_json(exc.http_status, exc.to_dict())

    return PortTugRequestHandler


def create_server(
    host: str = "127.0.0.1",
    port: int = 0,
    *,
    db_path: Path | str | None = None,
    config_dir: Path | str | None = None,
) -> tuple[ThreadingHTTPServer, PortTugRuntime]:
    runtime = PortTugRuntime.build(db_path=db_path, config_dir=config_dir)
    handler_cls = make_request_handler(runtime)
    server = ThreadingHTTPServer((host, port), handler_cls)
    return server, runtime


def main() -> None:
    host = os.environ.get("PTF_HOST", "0.0.0.0")
    port = int(os.environ.get("PTF_PORT", "19217"))
    server, runtime = create_server(host, port)
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.server_close()
        runtime.store.close()


if __name__ == "__main__":
    main()
