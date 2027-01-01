from __future__ import annotations

import io
import tempfile
import unittest
from pathlib import Path

from phase1.errors import Phase1Error, QuotaExceeded, StorageError
from phase1.rollout import (
    RolloutPolicy,
    prepare_schema_payload_rollout,
    promote_schema_payload_rollout,
)
from phase1.store import Phase1Store


class SchemaPayloadRolloutTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.store = Phase1Store(self.root / "store", storage_format="segments-v2")
        self.store.ingest(
            io.BytesIO(
                (
                    "name,email,city\n"
                    "Иван,ivan@example.test,Москва\n"
                    "Алекс,alex@example.test,Сочи\n"
                ).encode("utf-8")
            ),
            "contacts.csv",
        )

    def tearDown(self) -> None:
        self.store.close()
        self.temp_dir.cleanup()

    def test_canary_builds_successor_candidate_without_touching_current(self) -> None:
        before = self.store.verify()
        candidate_root = self.root / "candidate"
        backup_path = self.root / "backup.lagb"
        receipt = prepare_schema_payload_rollout(
            self.store,
            candidate_root=candidate_root,
            backup_path=backup_path,
            policy=RolloutPolicy(
                verify_restore=True,
                candidate_reservation_bytes=2_000_000,
                backup_reservation_bytes=2_000_000,
            ),
            queries=(
                {
                    "query": "ivan@example.test",
                    "mode": "exact",
                    "fields": ["email"],
                },
                {
                    "query": "ал*",
                    "mode": "prefix",
                    "fields": ["name"],
                },
            ),
        )
        self.assertEqual(receipt.status, "CANARY_PASS")
        self.assertEqual(receipt.promotion, "NO_GO")
        self.assertEqual(receipt.source_generation_id, before["generation_id"])
        self.assertEqual(self.store.manager.current_id(), before["generation_id"])
        self.assertTrue(backup_path.is_file())
        self.assertTrue(receipt.restore_verified)
        self.assertTrue(receipt.differential_verified)
        self.assertEqual(len(receipt.artifacts), 1)
        self.assertEqual(receipt.canary["queries_checked"], 2)
        self.assertEqual(self.store.verify()["manifest"], before["manifest"])

    def test_promotion_is_fail_closed_and_does_not_change_current(self) -> None:
        before = self.store.manager.current_id()
        candidate_root = self.root / "candidate"
        backup_path = self.root / "backup.lagb"
        receipt = prepare_schema_payload_rollout(
            self.store,
            candidate_root=candidate_root,
            backup_path=backup_path,
            policy=RolloutPolicy(
                verify_restore=True,
                candidate_reservation_bytes=2_000_000,
                backup_reservation_bytes=2_000_000,
            ),
            queries=(
                {
                    "query": "ivan@example.test",
                    "mode": "exact",
                    "fields": ["email"],
                },
            ),
        )
        with self.assertRaises(StorageError) as raised:
            promote_schema_payload_rollout(self.store, receipt)
        self.assertEqual(raised.exception.code, "rollout_promotion_disabled")
        self.assertEqual(self.store.manager.current_id(), before)

    def test_quota_reservation_refuses_before_backup_or_candidate_side_effects(self) -> None:
        candidate_root = self.root / "candidate"
        backup_path = self.root / "backup.lagb"
        current = self.store.verify()["ledger"]["total_allocated_bytes"]
        with self.assertRaises(QuotaExceeded):
            prepare_schema_payload_rollout(
                self.store,
                candidate_root=candidate_root,
                backup_path=backup_path,
                policy=RolloutPolicy(
                    quota_bytes=current,
                    verify_restore=False,
                    candidate_reservation_bytes=1,
                    backup_reservation_bytes=1,
                ),
            )
        self.assertFalse(backup_path.exists())
        self.assertFalse(candidate_root.exists())

    def test_wrong_expected_generation_fails_closed(self) -> None:
        with self.assertRaises(Phase1Error) as raised:
            prepare_schema_payload_rollout(
                self.store,
                candidate_root=self.root / "candidate",
                backup_path=self.root / "backup.lagb",
                expected_generation_id="gen-not-current",
                policy=RolloutPolicy(
                        verify_restore=True,
                    candidate_reservation_bytes=2_000_000,
                    backup_reservation_bytes=2_000_000,
                ),
            )
        self.assertEqual(raised.exception.code, "rollout_generation_mismatch")

    def test_failed_canary_cleans_unretained_candidate_and_backup(self) -> None:
        candidate_root = self.root / "candidate"
        backup_path = self.root / "backup.lagb"
        with self.assertRaises(StorageError) as raised:
            prepare_schema_payload_rollout(
                self.store,
                candidate_root=candidate_root,
                backup_path=backup_path,
                policy=RolloutPolicy(
                    verify_restore=True,
                    retain_candidate=False,
                    retain_backup=False,
                    candidate_reservation_bytes=2_000_000,
                    backup_reservation_bytes=2_000_000,
                ),
                queries=(
                    {
                        "query": "anything",
                        "mode": "approximate",
                        "fields": [],
                    },
                ),
            )
        self.assertEqual(raised.exception.code, "rollout_canary_unavailable")
        self.assertFalse(candidate_root.exists())
        self.assertFalse(backup_path.exists())

    def test_candidate_and_backup_paths_must_be_disjoint(self) -> None:
        candidate_root = self.root / "candidate"
        with self.assertRaises(StorageError) as raised:
            prepare_schema_payload_rollout(
                self.store,
                candidate_root=candidate_root,
                backup_path=candidate_root / "backup.lagb",
                policy=RolloutPolicy(
                    verify_restore=False,
                    candidate_reservation_bytes=2_000_000,
                    backup_reservation_bytes=2_000_000,
                ),
                queries=(
                    {
                        "query": "ivan@example.test",
                        "mode": "exact",
                        "fields": ["email"],
                    },
                ),
            )
        self.assertEqual(raised.exception.code, "rollout_paths_overlap")
