from __future__ import annotations

import io
import json
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from phase0.contract import QueryRequest, SearchMode
from phase1.backup import BackupError, create_backup, restore_backup
from phase1.store import Phase1Store


class BackupRestoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self._stores: list[Phase1Store] = []

    def tearDown(self) -> None:
        for store in reversed(self._stores):
            store.close()
        self.temp_dir.cleanup()

    def _populate(self, root: Path) -> Phase1Store:
        store = Phase1Store(root)
        self._stores.append(store)
        store.ingest(
            io.BytesIO(
                b"email,name,city\n"
                b"one@example.test,Alpha,Moscow\n"
                b"two@example.test,Beta,Sochi\n"
            ),
            "first.csv",
        )
        store.ingest(
            io.BytesIO(
                b"email,name,city\n"
                b"three@example.test,Gamma,Kazan\n"
                b"four@example.test,Delta,Moscow\n"
            ),
            "second.csv",
        )
        return store

    def test_backup_restore_preserves_search_cursor_catalog_and_manifest(self) -> None:
        source_root = self.root / "source"
        source = self._populate(source_root)
        request = QueryRequest(
            query="example.test",
            mode=SearchMode.TOKEN,
            fields=("email",),
            limit=2,
        )
        first_page = source.search(request)
        self.assertTrue(first_page.complete)
        self.assertTrue(first_page.next_cursor)
        source_manifest = source.verify()["manifest"]
        source_imports = source.catalog.list_imports()
        source_stats = source.stats()

        backup_path = self.root / "snapshots" / "store.lagb"
        backup = create_backup(source_root, backup_path)
        self.assertEqual(backup.current_generation_id, source.manager.current_id())
        self.assertGreater(backup.file_count, 3)
        self.assertTrue(backup.manifest_sha256)

        restored_root = self.root / "restored"
        restored = restore_backup(backup_path, restored_root)
        self.assertEqual(restored.current_generation_id, source.manager.current_id())

        reopened = Phase1Store(restored_root)
        self._stores.append(reopened)
        self.assertEqual(reopened.verify()["manifest"], source_manifest)
        self.assertEqual(reopened.catalog.list_imports(), source_imports)
        self.assertEqual(
            reopened.stats()["current_generation"],
            source_stats["current_generation"],
        )

        restored_first_page = reopened.search(request)
        self.assertEqual(
            [item.occurrence_id for item in restored_first_page.results],
            [item.occurrence_id for item in first_page.results],
        )
        self.assertEqual(restored_first_page.total, first_page.total)
        restored_second_page = reopened.search(
            QueryRequest(
                query=request.query,
                mode=request.mode,
                fields=request.fields,
                limit=request.limit,
                cursor=first_page.next_cursor,
            )
        )
        source_second_page = source.search(
            QueryRequest(
                query=request.query,
                mode=request.mode,
                fields=request.fields,
                limit=request.limit,
                cursor=first_page.next_cursor,
            )
        )
        self.assertEqual(
            [item.occurrence_id for item in restored_second_page.results],
            [item.occurrence_id for item in source_second_page.results],
        )
        self.assertTrue(restored_second_page.complete)

    def test_backup_tampering_fails_closed_before_restore(self) -> None:
        source_root = self.root / "source"
        self._populate(source_root)
        backup_path = self.root / "store.lagb"
        create_backup(source_root, backup_path)

        tampered_path = self.root / "tampered.lagb"
        with zipfile.ZipFile(backup_path, "r") as source_archive:
            with zipfile.ZipFile(
                tampered_path,
                "w",
                compression=zipfile.ZIP_STORED,
            ) as target:
                for info in source_archive.infolist():
                    data = source_archive.read(info.filename)
                    if info.filename != "backup-manifest.json":
                        data += b"tamper"
                    target.writestr(info, data)

        with self.assertRaises(BackupError) as context:
            restore_backup(tampered_path, self.root / "restored")
        self.assertEqual(context.exception.code, "backup_hash_mismatch")

    def test_restore_rejects_nonempty_target(self) -> None:
        source_root = self.root / "source"
        self._populate(source_root)
        backup_path = self.root / "store.lagb"
        create_backup(source_root, backup_path)
        target = self.root / "restored"
        target.mkdir()
        (target / "do-not-delete.txt").write_text("keep", encoding="utf-8")

        with self.assertRaises(BackupError) as context:
            restore_backup(backup_path, target)
        self.assertEqual(context.exception.code, "restore_target_not_empty")
        self.assertEqual(
            (target / "do-not-delete.txt").read_text(encoding="utf-8"),
            "keep",
        )

    def test_empty_store_backup_restore_keeps_search_unavailable(self) -> None:
        source_root = self.root / "empty-source"
        source = Phase1Store(source_root)
        self._stores.append(source)
        backup_path = self.root / "empty.lagb"
        result = create_backup(source_root, backup_path)
        self.assertIsNone(result.current_generation_id)

        restored_root = self.root / "empty-restored"
        restored_result = restore_backup(backup_path, restored_root)
        self.assertIsNone(restored_result.current_generation_id)
        restored_store = Phase1Store(restored_root)
        self._stores.append(restored_store)
        self.assertEqual(restored_store.readiness()["status"], "search_unavailable")

    def test_backup_manifest_is_strict_and_restore_is_clean_room(self) -> None:
        source_root = self.root / "source"
        source = self._populate(source_root)
        backup_path = self.root / "store.lagb"
        create_backup(source_root, backup_path)

        with zipfile.ZipFile(backup_path, "r") as archive:
            manifest = json.loads(archive.read("backup-manifest.json"))
            names = set(archive.namelist())

        self.assertEqual(names, {"backup-manifest.json", *manifest["files"]})
        self.assertEqual(manifest["format"], "lead-aggregator-backup-v1")
        self.assertIn("catalog/catalog.sqlite3", manifest["files"])
        self.assertIn("catalog/cursor.key", manifest["files"])
        self.assertTrue(any(name.startswith("generations/") for name in names))
        self.assertTrue(any(name.startswith("segments/") for name in names))
        self.assertNotIn("locks/writer.lock", names)
        self.assertNotIn("leases", "\n".join(names))

        restored_root = self.root / "restored"
        restore_backup(backup_path, restored_root)
        restored = Phase1Store(restored_root)
        self._stores.append(restored)
        self.assertEqual(restored.readiness()["status"], "ready")
        self.assertEqual(
            restored.verify()["manifest"]["row_count"],
            source.verify()["manifest"]["row_count"],
        )

    def test_cli_backup_and_restore_are_machine_readable(self) -> None:
        from phase1.cli import main

        source_root = self.root / "source"
        self._populate(source_root)
        backup_path = self.root / "cli-store.lagb"
        output = io.StringIO()
        with patch("sys.stdout", output):
            code = main(
                [
                    "--data-root",
                    str(source_root),
                    "backup",
                    str(backup_path),
                ]
            )
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(output.getvalue())["status"], "PASS")

        restored_root = self.root / "cli-restored"
        output = io.StringIO()
        with patch("sys.stdout", output):
            code = main(
                [
                    "--data-root",
                    str(restored_root),
                    "restore",
                    str(backup_path),
                ]
            )
        self.assertEqual(code, 0)
        restored_json = json.loads(output.getvalue())
        self.assertEqual(restored_json["status"], "PASS")
        restored_store = Phase1Store(restored_root)
        self._stores.append(restored_store)
        self.assertEqual(restored_store.readiness()["status"], "ready")

    def test_backup_restore_evidence_gate_passes(self) -> None:
        from tools.phase5_backup_restore_evidence import collect

        evidence = collect()
        self.assertEqual(evidence["status"], "PASS")
        self.assertTrue(all(evidence["checks"].values()))
