"""Unit tests for tug_feat_vault optimistic-locked upgrades, rollbacks, and epoch propagation."""

from __future__ import annotations

from pathlib import Path
import tempfile
import unittest

from port_tug_feats.ais_drop_fallback import AisDropFallbackService
from port_tug_feats.core import (
    InvalidPayloadError,
    StaleSchemaVersionError,
    StorageReadOnlyError,
    TugWalStore,
    UnsupportedSchemaError,
)
from port_tug_feats.tug_feat_ledger import TugFeatLedgerService
from port_tug_feats.tug_feat_vault import (
    SchemaRollbackRequest,
    SchemaUpgradeRequest,
    TugFeatVaultService,
)
from port_tug_feats.tug_schema_adapt import RawTugObservation, TugSchemaAdaptService


class TestTugFeatVault(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory()
        self.db_path = Path(self._tmp.name) / "vault_test.sqlite3"
        self.store = TugWalStore(db_path=self.db_path)
        self.vault = TugFeatVaultService(self.store)

    def tearDown(self) -> None:
        self.store.close()
        self._tmp.cleanup()

    def test_initial_epoch_loaded_and_wal_mode_enabled(self) -> None:
        epoch = self.vault.current_epoch()
        self.assertEqual(epoch.epoch_version, 2)
        self.assertEqual(epoch.schema_version, "v2")
        self.assertTrue(epoch.is_active)
        self.assertEqual(self.store.storage_mode, "sqlite_wal")

    def test_optimistic_lock_rejects_stale_upgrade_version(self) -> None:
        curr = self.vault.current_epoch()
        with self.assertRaises(StaleSchemaVersionError) as ctx:
            self.vault.upgrade(
                SchemaUpgradeRequest(expected_version=curr.epoch_version - 1, target_schema="v3")
            )
        self.assertEqual(ctx.exception.code, "PTF_STALE_SCHEMA_VERSION")
        self.assertEqual(self.vault.current_epoch().epoch_version, curr.epoch_version)

    def test_optimistic_lock_rejects_stale_rollback_version(self) -> None:
        curr = self.vault.current_epoch()
        self.vault.upgrade(SchemaUpgradeRequest(expected_version=curr.epoch_version, target_schema="v3"))
        with self.assertRaises(StaleSchemaVersionError):
            self.vault.rollback(SchemaRollbackRequest(expected_version=curr.epoch_version))

    def test_upgrade_and_rollback_invalidates_three_downstream_modules(self) -> None:
        adapt = TugSchemaAdaptService(store=self.store)
        mux = AisDropFallbackService(store=self.store)
        ledger = TugFeatLedgerService(store=self.store)

        adapt.transform(
            RawTugObservation("OBS-1", 640.0, 16.0, 2.1, 0.0, 0.0, source_schema="v1"),
            target_schema="v2",
        )
        ledger.query()
        self.assertEqual(adapt.cache_size(), 1)
        self.assertEqual(ledger.cache_size(), 1)

        curr = self.vault.current_epoch()
        up_res = self.vault.upgrade(
            SchemaUpgradeRequest(
                expected_version=curr.epoch_version,
                target_schema="v3",
                override_params={"thrust_kn_edges": [0.0, 250.0, 410.0, 570.0, 750.0, 1100.0]},
            )
        )
        self.assertEqual(up_res.new_schema, "v3")
        self.assertNotEqual(up_res.previous_config_hash, up_res.new_config_hash)
        self.assertEqual(
            set(up_res.invalidated_modules),
            {"ais_drop_fallback", "tug_feat_ledger", "tug_schema_adapt"},
        )
        self.assertEqual(adapt.invalidation_count, 1)
        self.assertEqual(mux.invalidation_count, 1)
        self.assertEqual(ledger.invalidation_count, 1)
        self.assertEqual(adapt.cache_size(), 0)
        self.assertEqual(ledger.cache_size(), 0)

        rb_res = self.vault.rollback(SchemaRollbackRequest(expected_version=up_res.new_version))
        self.assertEqual(rb_res.new_schema, "v2")
        self.assertEqual(rb_res.new_version, up_res.new_version + 1)
        self.assertEqual(adapt.invalidation_count, 2)
        self.assertEqual(mux.invalidation_count, 2)
        self.assertEqual(ledger.invalidation_count, 2)

    def test_non_monotonic_edges_and_unsupported_schema_rejected(self) -> None:
        curr = self.vault.current_epoch()
        with self.assertRaises(UnsupportedSchemaError):
            self.vault.upgrade(SchemaUpgradeRequest(expected_version=curr.epoch_version, target_schema="v9"))
        with self.assertRaises(InvalidPayloadError):
            self.vault.upgrade(
                SchemaUpgradeRequest(
                    expected_version=curr.epoch_version,
                    target_schema="v3",
                    override_params={"thrust_kn_edges": [0.0, 500.0, 400.0]},
                )
            )

    def test_readonly_path_fallback_deterministic_under_root(self) -> None:
        blocker = Path(self._tmp.name) / "regular_file_blocker"
        blocker.write_text("not a directory", encoding="utf-8")
        bad_db = blocker / "nested.sqlite3"

        fallback_store = TugWalStore(db_path=bad_db, require_writable=False)
        try:
            self.assertEqual(fallback_store.storage_mode, "memory_fallback")
            self.assertIsNotNone(fallback_store.fallback_reason)
            vault_fb = TugFeatVaultService(fallback_store)
            self.assertEqual(vault_fb.current_epoch().schema_version, "v2")
        finally:
            fallback_store.close()

        with self.assertRaises(StorageReadOnlyError) as ctx:
            TugWalStore(db_path=bad_db, require_writable=True)
        self.assertEqual(ctx.exception.code, "PTF_STORAGE_READONLY")


if __name__ == "__main__":
    unittest.main()
