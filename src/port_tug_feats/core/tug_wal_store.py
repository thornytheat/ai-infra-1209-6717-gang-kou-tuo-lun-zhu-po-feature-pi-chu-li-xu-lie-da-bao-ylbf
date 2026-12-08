"""SQLite WAL storage, atomic JSON export, and cross-module config_hash epoch bus."""

from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import tempfile
import threading
from typing import Any, Callable, Iterator


PROJECT_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_CONFIG_DIR = Path(os.environ.get("PTF_CONFIG_DIR", str(PROJECT_ROOT / "configs")))
DEFAULT_DB_PATH = Path(os.environ.get("PTF_DB_PATH", str(PROJECT_ROOT / "data" / "port_tug_feats.sqlite3")))


class PortTugError(Exception):
    """Base error carrying structured error code and HTTP status."""

    code: str = "PTF_INTERNAL_ERROR"
    http_status: int = 400

    def __init__(self, message: str, *, code: str | None = None, details: dict[str, Any] | None = None) -> None:
        super().__init__(message)
        if code is not None:
            self.code = code
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        return {
            "error": {
                "code": self.code,
                "message": str(self),
                "details": self.details,
            }
        }


class InvalidPayloadError(PortTugError):
    code = "PTF_INVALID_PAYLOAD"
    http_status = 400


class UnsupportedSchemaError(PortTugError):
    code = "PTF_UNSUPPORTED_SCHEMA"
    http_status = 400


class LineageCycleError(PortTugError):
    code = "PTF_LINEAGE_CYCLE"
    http_status = 400


class StaleSchemaVersionError(PortTugError):
    code = "PTF_STALE_SCHEMA_VERSION"
    http_status = 400


class StorageReadOnlyError(PortTugError):
    code = "PTF_STORAGE_READONLY"
    http_status = 400


class BatchConflictError(PortTugError):
    """Same batch_id reused with a different payload fingerprint."""

    code = "PTF_BATCH_ID_CONFLICT"
    http_status = 409


class BatchNotFoundError(PortTugError):
    """Requested batch receipt does not exist."""

    code = "PTF_BATCH_NOT_FOUND"
    http_status = 404


class BatchPostingInterrupted(PortTugError):
    """Raised by fault injection when a ledger receipt delivery is interrupted."""

    code = "PTF_BATCH_POSTING_INTERRUPTED"
    http_status = 409


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def compute_config_hash(payload: dict[str, Any]) -> str:
    """Return deterministic SHA-256 hex digest for canonical JSON config."""
    encoded = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


def load_schema_specs(config_dir: Path | str | None = None) -> dict[str, Any]:
    base = Path(config_dir) if config_dir is not None else DEFAULT_CONFIG_DIR
    spec_path = base / "tug_schema_specs.json"
    with spec_path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def load_harbor_baselines(config_dir: Path | str | None = None) -> dict[str, Any]:
    base = Path(config_dir) if config_dir is not None else DEFAULT_CONFIG_DIR
    baseline_path = base / "harbor_sector_baselines.json"
    with baseline_path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def atomic_write_json(target_path: Path | str, payload: Any) -> Path:
    """Atomically write JSON to target_path via NamedTemporaryFile and os.replace."""
    dest = Path(target_path)
    parent = dest.parent
    try:
        parent.mkdir(parents=True, exist_ok=True)
    except OSError as exc:
        raise StorageReadOnlyError(
            f"Unable to prepare export directory '{parent}': {exc}",
            details={"target_path": str(dest)},
        ) from exc

    tmp_path: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=str(parent),
            prefix=f".{dest.name}.",
            suffix=".tmp",
            delete=False,
        ) as tmp_file:
            tmp_path = tmp_file.name
            json.dump(payload, tmp_file, indent=2, sort_keys=True, ensure_ascii=False)
            tmp_file.write("\n")
            tmp_file.flush()
            os.fsync(tmp_file.fileno())
        os.replace(tmp_path, dest)
        tmp_path = None
        return dest
    except OSError as exc:
        raise StorageReadOnlyError(
            f"Atomic JSON export failed for '{dest}': {exc}",
            details={"target_path": str(dest)},
        ) from exc
    finally:
        if tmp_path is not None and os.path.exists(tmp_path):
            try:
                os.unlink(tmp_path)
            except OSError:
                pass


@dataclass
class EpochSnapshot:
    epoch_version: int
    schema_version: str
    config_hash: str
    specs: dict[str, Any] = field(default_factory=dict)


class FeatureEpochBus:
    """Thread-safe configuration epoch bus notifying downstream module caches on config_hash change."""

    def __init__(self, initial_epoch: EpochSnapshot) -> None:
        self._lock = threading.RLock()
        self._snapshot = initial_epoch
        self._listeners: dict[str, Callable[[EpochSnapshot], None]] = {}
        self._history: list[tuple[int, str, str]] = [
            (initial_epoch.epoch_version, initial_epoch.schema_version, initial_epoch.config_hash)
        ]

    def current(self) -> EpochSnapshot:
        with self._lock:
            return self._snapshot

    def current_hash(self) -> str:
        with self._lock:
            return self._snapshot.config_hash

    def register_listener(self, module_name: str, callback: Callable[[EpochSnapshot], None]) -> None:
        with self._lock:
            self._listeners[module_name] = callback

    def registered_modules(self) -> list[str]:
        with self._lock:
            return sorted(self._listeners.keys())

    def advance_epoch(self, snapshot: EpochSnapshot) -> list[str]:
        with self._lock:
            self._snapshot = snapshot
            self._history.append((snapshot.epoch_version, snapshot.schema_version, snapshot.config_hash))
            listeners = list(self._listeners.items())
        notified: list[str] = []
        for name, callback in listeners:
            callback(snapshot)
            notified.append(name)
        return sorted(notified)

    def epoch_history(self) -> list[tuple[int, str, str]]:
        with self._lock:
            return list(self._history)


class TugWalStore:
    """SQLite WAL backing store with read-only path fallback and optimistic epoch transactions."""

    def __init__(
        self,
        db_path: Path | str | None = None,
        *,
        config_dir: Path | str | None = None,
        require_writable: bool = False,
    ) -> None:
        self.db_path = Path(db_path) if db_path is not None else DEFAULT_DB_PATH
        self.config_dir = Path(config_dir) if config_dir is not None else DEFAULT_CONFIG_DIR
        self._lock = threading.RLock()
        self.storage_mode = "sqlite_wal"
        self.fallback_reason: str | None = None
        self._specs = load_schema_specs(self.config_dir)
        self._baselines = load_harbor_baselines(self.config_dir)
        self._conn = self._open_connection(require_writable=require_writable)
        self._init_schema()
        initial_epoch = self._ensure_initial_epoch()
        self.epoch_bus = FeatureEpochBus(initial_epoch)

    def _open_connection(self, *, require_writable: bool) -> sqlite3.Connection:
        if str(self.db_path) == ":memory:":
            conn = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            self.storage_mode = "memory"
            return conn
        try:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
            conn = sqlite3.connect(str(self.db_path), check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            conn.execute("PRAGMA journal_mode=WAL;")
            conn.execute("PRAGMA synchronous=NORMAL;")
            conn.execute("PRAGMA busy_timeout=5000;")
            return conn
        except (OSError, sqlite3.Error) as exc:
            if require_writable:
                raise StorageReadOnlyError(
                    f"Database path '{self.db_path}' is not writable: {exc}",
                    details={"db_path": str(self.db_path)},
                ) from exc
            self.storage_mode = "memory_fallback"
            self.fallback_reason = str(exc)
            conn = sqlite3.connect(":memory:", check_same_thread=False, isolation_level=None)
            conn.row_factory = sqlite3.Row
            return conn

    def _init_schema(self) -> None:
        with self._lock:
            self._conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS schema_epochs (
                    epoch_version INTEGER PRIMARY KEY,
                    schema_version TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    specs_json TEXT NOT NULL,
                    reason TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL,
                    is_active INTEGER NOT NULL DEFAULT 0
                );
                CREATE TABLE IF NOT EXISTS tug_feature_ledger (
                    ledger_id INTEGER PRIMARY KEY AUTOINCREMENT,
                    request_id TEXT NOT NULL,
                    vessel_imo TEXT NOT NULL,
                    sector_id TEXT NOT NULL,
                    schema_version TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    fallback_tier TEXT NOT NULL,
                    ood_rejected INTEGER NOT NULL,
                    valid_mask INTEGER NOT NULL,
                    frame_json TEXT NOT NULL,
                    created_at_utc TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_ledger_config_hash
                    ON tug_feature_ledger(config_hash);
                CREATE INDEX IF NOT EXISTS idx_ledger_request_id
                    ON tug_feature_ledger(request_id);

                CREATE TABLE IF NOT EXISTS batch_submissions (
                    batch_id TEXT PRIMARY KEY,
                    payload_fingerprint TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    status TEXT NOT NULL,
                    caliber_epoch_version INTEGER,
                    caliber_schema_version TEXT,
                    caliber_config_hash TEXT,
                    total_slots INTEGER NOT NULL DEFAULT 0,
                    valid_count INTEGER NOT NULL DEFAULT 0,
                    posted_count INTEGER NOT NULL DEFAULT 0,
                    pending_count INTEGER NOT NULL DEFAULT 0,
                    duplicate_skipped_count INTEGER NOT NULL DEFAULT 0,
                    reused_count INTEGER NOT NULL DEFAULT 0,
                    recomputed_count INTEGER NOT NULL DEFAULT 0,
                    deferred_count INTEGER NOT NULL DEFAULT 0,
                    error_code TEXT,
                    error_message TEXT,
                    receipt_json TEXT,
                    created_at_utc TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS batch_postings (
                    batch_id TEXT NOT NULL,
                    request_id TEXT NOT NULL,
                    vessel_imo TEXT NOT NULL,
                    sector_id TEXT NOT NULL,
                    schema_version TEXT NOT NULL,
                    config_hash TEXT NOT NULL,
                    fallback_tier TEXT NOT NULL,
                    valid_mask INTEGER NOT NULL,
                    ledger_id INTEGER,
                    status TEXT NOT NULL,
                    action TEXT NOT NULL DEFAULT 'planned',
                    attempt_count INTEGER NOT NULL DEFAULT 0,
                    last_error TEXT,
                    frame_json TEXT NOT NULL DEFAULT '{}',
                    created_at_utc TEXT NOT NULL,
                    updated_at_utc TEXT NOT NULL,
                    PRIMARY KEY (batch_id, request_id)
                );
                CREATE INDEX IF NOT EXISTS idx_batch_postings_status
                    ON batch_postings(batch_id, status);
                CREATE INDEX IF NOT EXISTS idx_batch_postings_ledger
                    ON batch_postings(ledger_id);
                """
            )
        self._migrate_ledger_batch_column()

    def _migrate_ledger_batch_column(self) -> None:
        """Add batch identity columns/constraints to older ledger files (idempotent)."""
        with self._lock:
            columns = {str(row["name"]) for row in self._conn.execute("PRAGMA table_info(tug_feature_ledger)")}
            if "batch_id" not in columns:
                self._conn.execute("ALTER TABLE tug_feature_ledger ADD COLUMN batch_id TEXT")
            self._conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_ledger_batch_id ON tug_feature_ledger(batch_id)"
            )
            # One ledger row per (batch, request); legacy rows with NULL batch_id
            # are exempt because SQLite treats NULLs as distinct in unique indexes.
            self._conn.execute(
                "CREATE UNIQUE INDEX IF NOT EXISTS uq_ledger_batch_request "
                "ON tug_feature_ledger(batch_id, request_id) WHERE batch_id IS NOT NULL"
            )
            batch_cols = {
                str(row["name"]) for row in self._conn.execute("PRAGMA table_info(batch_submissions)")
            }
            if batch_cols and "caliber_schema_version" not in batch_cols:
                self._conn.execute(
                    "ALTER TABLE batch_submissions ADD COLUMN caliber_schema_version TEXT"
                )

    def _ensure_initial_epoch(self) -> EpochSnapshot:
        with self._lock:
            row = self._conn.execute(
                "SELECT epoch_version, schema_version, config_hash, specs_json "
                "FROM schema_epochs WHERE is_active = 1 ORDER BY epoch_version DESC LIMIT 1"
            ).fetchone()
            if row is not None:
                return EpochSnapshot(
                    epoch_version=int(row["epoch_version"]),
                    schema_version=str(row["schema_version"]),
                    config_hash=str(row["config_hash"]),
                    specs=json.loads(row["specs_json"]),
                )
            schema_ver = str(self._specs.get("active_schema_version", "v2"))
            epoch_ver = int(self._specs.get("active_epoch_version", 1))
            active_payload = {
                "schema_version": schema_ver,
                "schema_params": self._specs["schemas"][schema_ver],
                "harbor_name": self._baselines.get("harbor_name", ""),
            }
            cfg_hash = compute_config_hash(active_payload)
            with self.begin_immediate():
                self._conn.execute(
                    """
                    INSERT OR REPLACE INTO schema_epochs
                    (epoch_version, schema_version, config_hash, specs_json, reason, created_at_utc, is_active)
                    VALUES (?, ?, ?, ?, ?, ?, 1)
                    """,
                    (
                        epoch_ver,
                        schema_ver,
                        cfg_hash,
                        json.dumps(self._specs, sort_keys=True),
                        "initial_bootstrap",
                        utc_now_iso(),
                    ),
                )
            return EpochSnapshot(
                epoch_version=epoch_ver,
                schema_version=schema_ver,
                config_hash=cfg_hash,
                specs=self._specs,
            )

    @contextmanager
    def begin_immediate(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE;")
            try:
                yield self._conn
                self._conn.execute("COMMIT;")
            except Exception:
                self._conn.execute("ROLLBACK;")
                raise

    @property
    def connection(self) -> sqlite3.Connection:
        return self._conn

    @property
    def specs(self) -> dict[str, Any]:
        return self._specs

    @property
    def baselines(self) -> dict[str, Any]:
        return self._baselines

    def close(self) -> None:
        with self._lock:
            self._conn.close()
