"""Unit tests for tug_feat_ledger persistence, cache invalidation, and atomic JSON export."""

from __future__ import annotations

import json
from pathlib import Path
import tempfile
import unittest

from port_tug_feats.berth_batch_pack import (
    BerthBatchPackService,
    BerthingBatchRequest,
    BerthingRequestSlot,
)
from port_tug_feats.core import InvalidPayloadError, StorageReadOnlyError, TugWalStore
from port_tug_feats.tug_feat_ledger import LedgerQueryFilter, TugFeatLedgerService
from port_tug_feats.tug_feat_vault import SchemaUpgradeRequest, TugFeatVaultService


class TestTugFeatLedger(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "ledger_test.sqlite3"
        self.store = TugWalStore(db_path=self.db_path)
        self.packer = BerthBatchPackService(store=self.store)
        self.vault = TugFeatVaultService(store=self.store)
        self.ledger = TugFeatLedgerService(store=self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def _pack_sample(self, req_id: str = "LDG-REQ-1") -> object:
        slots = (
            BerthingRequestSlot(req_id, "IMO9451023", "BEILUN_ORE_TERMINAL", "2026-12-06T06:00:00Z", "v1", "v2", True),
            BerthingRequestSlot(f"{req_id}-PAD", "IMO_PAD", "DEFAULT_HARBOR_SECTOR", "2026-12-06T06:00:00Z", "v1", "v2", False),
        )
        telemetry = [
            {
                "frame_id": "F-LDG-1",
                "vessel_imo": "IMO9451023",
                "tug_id": "TUG-18",
                "sector_id": "BEILUN_ORE_TERMINAL",
                "event_ts": "2026-12-06T05:58:00Z",
                "lat": 29.935,
                "lon": 121.884,
                "sog_kn": 5.1,
                "bollard_pull_kn": 650.0,
                "vessel_draft_m": 16.2,
                "tidal_velocity_kn": 2.2,
                "draft_clearance_m": 2.1,
                "wind_drift_kn": 0.85,
                "class_logits": [2.5, 1.0, 0.2, -0.4],
            }
        ]
        return self.packer.pack_batch(BerthingBatchRequest(slots=slots, telemetry_frames=telemetry))

    def test_archive_batch_persists_valid_frames_and_binds_config_hash(self) -> None:
        packed = self._pack_sample("LDG-1")
        ids = self.ledger.archive_batch(packed)  # type: ignore[arg-type]
        self.assertEqual(len(ids), 1)
        report = self.ledger.query(LedgerQueryFilter(only_active_epoch=True))
        self.assertEqual(report.total_records, 1)
        self.assertEqual(report.records[0].config_hash, self.vault.current_epoch().config_hash)
        self.assertEqual(report.tier_distribution.get("realtime_ais"), 1)

    def test_query_cache_hit_and_invalidation_on_vault_upgrade(self) -> None:
        packed = self._pack_sample("LDG-CACHE")
        self.ledger.archive_batch(packed)  # type: ignore[arg-type]
        r1 = self.ledger.query()
        r2 = self.ledger.query()
        self.assertFalse(r1.cache_hit)
        self.assertTrue(r2.cache_hit)
        self.assertEqual(self.ledger.cache_size(), 1)

        curr = self.vault.current_epoch()
        self.vault.upgrade(SchemaUpgradeRequest(expected_version=curr.epoch_version, target_schema="v3"))
        self.assertEqual(self.ledger.invalidation_count, 1)
        self.assertEqual(self.ledger.cache_size(), 0)
        r3 = self.ledger.query(LedgerQueryFilter(only_active_epoch=True))
        self.assertFalse(r3.cache_hit)
        self.assertEqual(r3.total_records, 0)

    def test_filter_by_fallback_tier(self) -> None:
        self.ledger.archive_batch(self._pack_sample("LDG-RT"))  # type: ignore[arg-type]
        dropout_batch = self.packer.pack_batch(
            BerthingBatchRequest(
                slots=(BerthingRequestSlot("LDG-BASE", "IMO_NONE", "MEISHAN_DEEP_BERTH", "2026-12-06T06:00:00Z"),),
                telemetry_frames=[],
            )
        )
        self.ledger.archive_batch(dropout_batch)
        only_base = self.ledger.query(LedgerQueryFilter(fallback_tier="harbor_sector_baseline"))
        self.assertEqual(only_base.total_records, 1)
        self.assertEqual(only_base.records[0].request_id, "LDG-BASE")

    def test_atomic_json_export_succeeds_and_reads_back(self) -> None:
        self.ledger.archive_batch(self._pack_sample("LDG-EXP"))  # type: ignore[arg-type]
        export_file = Path(self._tmp.name) / "exports" / "tug_ledger.json"
        res = self.ledger.export_json(export_file)
        self.assertTrue(export_file.is_file())
        self.assertEqual(res.exported_count, 1)
        data = json.loads(export_file.read_text(encoding="utf-8"))
        self.assertEqual(data["summary"]["total_records"], 1)
        self.assertEqual(data["summary"]["records"][0]["request_id"], "LDG-EXP")

    def test_atomic_json_export_fails_cleanly_on_non_writable_parent(self) -> None:
        blocker = Path(self._tmp.name) / "blocker_file"
        blocker.write_text("file not dir", encoding="utf-8")
        bad_export = blocker / "cannot_create.json"
        with self.assertRaises(StorageReadOnlyError) as ctx:
            self.ledger.export_json(bad_export)
        self.assertEqual(ctx.exception.code, "PTF_STORAGE_READONLY")

    def test_invalid_query_limit_rejected(self) -> None:
        with self.assertRaises(InvalidPayloadError):
            self.ledger.query(LedgerQueryFilter(limit=0))


if __name__ == "__main__":
    unittest.main()
