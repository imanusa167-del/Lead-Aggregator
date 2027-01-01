from __future__ import annotations

import io
import json
import tempfile
import threading
import time
import unittest
from pathlib import Path

from phase0.contract import QueryRequest, SearchMode
from phase1.errors import Phase1Error
from phase1.store import Phase1Store
from phase1.storage_location import StorageLocationError, StorageLocationManager


class StorageLocationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name) / "source"
        self.config = Path(self.temp_dir.name) / "config" / "location.json"
        self.store = Phase1Store(self.root, storage_format="segments-v2")
        self.location = StorageLocationManager(
            self.store,
            config_path=self.config,
            root_source="default",
        )

    def tearDown(self) -> None:
        self.store.close()
        self.temp_dir.cleanup()

    def _wait_for_terminal(self, operation_id: str) -> dict[str, object]:
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            status = self.location.operation_status(operation_id)
            if status["status"] in {"restart_required", "failed"}:
                return status
            time.sleep(0.02)
        self.fail("storage-location operation did not finish")

    def test_empty_project_can_select_new_location_without_copying_data(self) -> None:
        target = Path(self.temp_dir.name) / "empty-target"

        plan = self.location.validate_target(target)
        self.assertEqual(plan["classification"], "empty")
        self.assertEqual(plan["action"], "direct_select")

        operation = self.location.start_operation(str(plan["plan_id"]))
        result = self._wait_for_terminal(str(operation["operation"]["id"]))

        self.assertEqual(result["status"], "restart_required")
        self.assertTrue(result["restart_required"])
        self.assertTrue(target.is_dir())
        self.assertTrue(self.root.is_dir())
        self.assertEqual(
            json_path(self.config)["active_root"],
            str(target.resolve()),
        )
        reopened = Phase1Store(target, storage_format="segments-v2")
        try:
            self.assertEqual(reopened.readiness()["status"], "search_unavailable")
            StorageLocationManager(
                reopened,
                config_path=self.config,
                root_source="config",
            )
            self.assertEqual(
                json_path(self.config)["transaction"]["state"],
                "complete",
            )
        finally:
            reopened.close()

    def test_empty_project_can_attach_existing_database_without_copying(self) -> None:
        target = Path(self.temp_dir.name) / "old-database"
        old_store = Phase1Store(target, storage_format="segments-v2")
        try:
            old_import = old_store.ingest(
                io.BytesIO(
                    b"email,name\n"
                    b"old@example.test,Old\n"
                ),
                "old.csv",
            )
            old_before = (target / "CURRENT").read_bytes()
        finally:
            old_store.close()

        plan = self.location.validate_target(target)
        self.assertEqual(plan["classification"], "existing")
        self.assertEqual(plan["action"], "attach_existing")
        self.assertEqual(plan["destination"]["row_count"], 1)

        operation = self.location.start_operation(str(plan["plan_id"]))
        result = self._wait_for_terminal(str(operation["operation"]["id"]))
        self.assertEqual(result["status"], "restart_required")
        self.assertEqual((target / "CURRENT").read_bytes(), old_before)
        self.assertEqual(self.store.readiness()["data"]["row_count"], 0)

        reopened = Phase1Store(target, storage_format="segments-v2")
        try:
            reopened_location = StorageLocationManager(
                reopened,
                config_path=self.config,
                root_source="config",
            )
            self.assertIsNone(reopened_location.status()["control_error"])
            self.assertEqual(
                json_path(self.config)["transaction"]["state"],
                "complete",
            )
            self.assertEqual(reopened.verify()["row_count"], 1)
            self.assertEqual(
                [item["import_id"] for item in reopened.list_imports() if item["visible"]],
                [old_import.import_id],
            )
        finally:
            reopened.close()

    def test_empty_project_can_choose_old_database_after_stale_location_error(self) -> None:
        target = Path(self.temp_dir.name) / "old-after-error"
        old_store = Phase1Store(target, storage_format="segments-v2")
        try:
            old_store.ingest(
                io.BytesIO(b"email,name\nold@example.test,Old\n"),
                "old.csv",
            )
            target_manifest = json.loads(
                (target / "CURRENT").read_text(encoding="utf-8")
            )["manifest_sha256"]
        finally:
            old_store.close()

        self.config.parent.mkdir(parents=True, exist_ok=True)
        self.config.write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "active_root": str(self.root),
                    "transaction": {
                        "id": "stale-operation",
                        "state": "restart_required",
                        "action": "migrate",
                        "source_root": str(Path(self.temp_dir.name) / "previous"),
                        "target_root": str(self.root),
                        "source_manifest_sha256": None,
                        "target_manifest_sha256": target_manifest,
                    },
                }
            ),
            encoding="utf-8",
        )
        location = StorageLocationManager(
            self.store,
            config_path=self.config,
            root_source="config",
        )
        self.assertEqual(
            location.status()["control_error"]["code"],
            "location_verification_failed",
        )

        plan = location.validate_target(target)

        self.assertEqual(plan["status"], "valid")
        self.assertEqual(plan["action"], "attach_existing")

    def test_existing_database_with_previous_cutover_fence_can_be_reactivated(self) -> None:
        target = Path(self.temp_dir.name) / "previous-database"
        old_store = Phase1Store(target, storage_format="segments-v2")
        try:
            old_store.ingest(
                io.BytesIO(b"email,name\nold@example.test,Old\n"),
                "old.csv",
            )
            old_store.manager.begin_migration_fence(
                operation_id="old-location-operation",
                target_root=self.root,
            )
            old_store.manager.mark_migration_cutover(
                operation_id="old-location-operation",
                target_root=self.root,
                target_manifest_sha256=(
                    json.loads((target / "CURRENT").read_text(encoding="utf-8"))
                    ["manifest_sha256"]
                ),
            )
        finally:
            old_store.close()

        plan = self.location.validate_target(target)
        self.assertEqual(plan["action"], "attach_existing")
        operation = self.location.start_operation(str(plan["plan_id"]))
        result = self._wait_for_terminal(str(operation["operation"]["id"]))
        self.assertEqual(result["status"], "restart_required")

        reopened = Phase1Store(target, storage_format="segments-v2")
        try:
            reopened_location = StorageLocationManager(
                reopened,
                config_path=self.config,
                root_source="config",
            )
            self.assertIsNone(reopened_location.status()["control_error"])
            self.assertFalse(
                (target / "locks" / "storage-location.migration.json").exists()
            )
            reopened.ingest(
                io.BytesIO(b"email,name\nnew@example.test,New\n"),
                "new.csv",
            )
            self.assertEqual(reopened.verify()["row_count"], 2)
        finally:
            reopened.close()

    def test_populated_project_is_copied_and_reopens_with_searchable_data(self) -> None:
        first = self.store.ingest(
            io.BytesIO(
                b"email,name,city\n"
                b"one@example.test,Timur Moscow,Moscow\n"
                b"two@example.test,Anna,Kazan\n"
            ),
            "first.csv",
        )
        second = self.store.ingest(
            io.BytesIO(b"email,name,city\nthree@example.test,Three,Sochi\n"),
            "second.csv",
        )
        before = self.store.search(
            QueryRequest(
                query="example.test",
                mode=SearchMode.TOKEN,
                fields=("email",),
                limit=2,
            )
        )
        self.assertTrue(before.next_cursor)
        target = Path(self.temp_dir.name) / "migrated-target"

        plan = self.location.validate_target(target)
        self.assertEqual(plan["classification"], "populated")
        self.assertEqual(plan["action"], "migrate")
        operation = self.location.start_operation(str(plan["plan_id"]))
        result = self._wait_for_terminal(str(operation["operation"]["id"]))

        self.assertEqual(result["status"], "restart_required")
        self.assertTrue(target.is_dir())
        with self.assertRaises(Phase1Error) as blocked:
            self.store.ingest(
                io.BytesIO(b"email,name\nblocked@example.test,Blocked\n"),
                "blocked.csv",
            )
        self.assertEqual(blocked.exception.code, "restart_required")
        reopened = Phase1Store(target, storage_format="segments-v2")
        try:
            StorageLocationManager(
                reopened,
                config_path=self.config,
                root_source="config",
            )
            self.assertEqual(
                json_path(self.config)["transaction"]["state"],
                "complete",
            )
            self.assertEqual(reopened.verify()["row_count"], 3)
            self.assertEqual(
                [item["import_id"] for item in reopened.list_imports() if item["visible"]],
                [first.import_id, second.import_id],
            )
            after = reopened.search(
                QueryRequest(
                    query="example.test",
                    mode=SearchMode.TOKEN,
                    fields=("email",),
                    limit=2,
                )
            )
            self.assertEqual(
                [item.occurrence_id for item in after.results],
                [item.occurrence_id for item in before.results],
            )
            continued = reopened.search(
                QueryRequest(
                    query="example.test",
                    mode=SearchMode.TOKEN,
                    fields=("email",),
                    limit=2,
                    cursor=before.next_cursor,
                )
            )
            self.assertTrue(continued.complete)
            self.assertEqual(continued.total, before.total)
        finally:
            reopened.close()

        self.assertEqual(self.store.verify()["row_count"], 3)

    def test_nonempty_destination_is_rejected_without_touching_source(self) -> None:
        destination = Path(self.temp_dir.name) / "not-empty"
        destination.mkdir()
        marker = destination / "keep.txt"
        marker.write_text("keep", encoding="utf-8")

        plan = self.location.validate_target(destination)

        self.assertEqual(plan["status"], "error")
        self.assertEqual(plan["error"]["code"], "destination_not_empty")
        self.assertEqual(marker.read_text(encoding="utf-8"), "keep")
        self.assertTrue(self.root.is_dir())

    def test_delete_then_relocation_keeps_the_remaining_database_ready(self) -> None:
        removed = self.store.ingest(
            io.BytesIO(b"email,name\nremoved@example.test,Removed\n"),
            "removed.csv",
        )
        remaining = self.store.ingest(
            io.BytesIO(b"email,name\nremaining@example.test,Remaining\n"),
            "remaining.csv",
        )
        self.store.delete_import(removed.import_id)

        self.assertEqual(self.store.readiness()["status"], "ready")
        result = self.location.validate_target(
            Path(self.temp_dir.name) / "after-delete-target"
        )
        self.assertEqual(result["status"], "valid")
        self.assertEqual(result["source"]["visible_imports"], 1)
        self.assertEqual(result["source"]["row_count"], 1)
        self.assertEqual(
            self.store.list_imports()[1]["import_id"],
            remaining.import_id,
        )

    def test_delete_last_database_makes_relocation_a_direct_empty_selection(self) -> None:
        removed = self.store.ingest(
            io.BytesIO(b"email,name\nremoved@example.test,Removed\n"),
            "removed.csv",
        )
        self.store.delete_import(removed.import_id)

        result = self.location.validate_target(
            Path(self.temp_dir.name) / "empty-after-delete-target"
        )

        self.assertEqual(result["status"], "valid")
        self.assertEqual(result["classification"], "empty")
        self.assertEqual(result["action"], "direct_select")

    def test_overlapping_destination_is_rejected_before_copy(self) -> None:
        nested = self.root / "nested-target"

        result = self.location.validate_target(nested)

        self.assertEqual(result["status"], "error")
        self.assertEqual(result["error"]["code"], "path_overlap")
        self.assertFalse(nested.exists())

    def test_symlinked_destination_is_rejected_before_resolution(self) -> None:
        real_parent = Path(self.temp_dir.name) / "real-parent"
        real_parent.mkdir()
        alias = Path(self.temp_dir.name) / "alias-parent"
        try:
            alias.symlink_to(real_parent, target_is_directory=True)
        except (OSError, NotImplementedError) as exc:
            self.skipTest(f"symlinks unavailable: {exc}")

        result = self.location.validate_target(alias / "new-target")

        self.assertEqual(result["status"], "error")
        self.assertEqual(result["error"]["code"], "path_is_symlink")

    def test_native_folder_picker_returns_selected_server_path(self) -> None:
        dialog_call: dict[str, object] = {}

        def fake_picker(initial_path: Path, title: str) -> str:
            dialog_call.update({"initial_path": initial_path, "title": title})
            return str(self.root.parent / "picked")

        picker_location = StorageLocationManager(
            self.store,
            config_path=self.config,
            root_source="default",
            folder_picker=fake_picker,
        )
        result = picker_location.pick_target()

        self.assertEqual(result["status"], "selected")
        self.assertEqual(result["path"], str((self.root.parent / "picked").resolve()))
        self.assertEqual(dialog_call["initial_path"], self.root)
        self.assertIn("папку", str(dialog_call["title"]))

    def test_native_folder_picker_cancel_and_failure_release_the_lock(self) -> None:
        cancelled_location = StorageLocationManager(
            self.store,
            config_path=self.config,
            root_source="default",
            folder_picker=lambda _initial, _title: None,
        )
        self.assertEqual(cancelled_location.pick_target(), {"status": "cancelled"})

        failed_location = StorageLocationManager(
            self.store,
            config_path=self.config,
            root_source="default",
            folder_picker=lambda _initial, _title: (_ for _ in ()).throw(
                RuntimeError("picker boom")
            ),
        )
        failed = failed_location.pick_target()
        self.assertEqual(failed["status"], "error")
        self.assertEqual(failed["error"]["code"], "native_picker_failed")

    def test_native_folder_picker_serializes_concurrent_dialogs(self) -> None:
        entered = threading.Event()
        release = threading.Event()

        def blocking_picker(_initial: Path, _title: str) -> str | None:
            entered.set()
            release.wait(timeout=5)
            return None

        picker_location = StorageLocationManager(
            self.store,
            config_path=self.config,
            root_source="default",
            folder_picker=blocking_picker,
        )
        result: dict[str, object] = {}
        worker = threading.Thread(
            target=lambda: result.update(picker_location.pick_target())
        )
        worker.start()
        self.assertTrue(entered.wait(timeout=5))
        busy = picker_location.pick_target()
        self.assertEqual(busy["status"], "error")
        self.assertEqual(busy["error"]["code"], "native_picker_busy")
        release.set()
        worker.join(timeout=5)
        self.assertEqual(result, {"status": "cancelled"})

    def test_native_folder_picker_does_not_change_serving_storage(self) -> None:
        self.store.ingest(
            io.BytesIO(b"email,name\nstable@example.test,Stable\n"),
            "stable.csv",
        )
        before_current = (self.root / "CURRENT").read_bytes()
        before_imports = self.store.list_imports()
        before_stats = self.store.stats()
        before_search = self.store.search(
            QueryRequest(
                query="stable@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
            )
        )
        picker_location = StorageLocationManager(
            self.store,
            config_path=self.config,
            root_source="default",
            folder_picker=lambda _initial, _title: str(self.root.parent / "picked"),
        )
        self.assertEqual(picker_location.pick_target()["status"], "selected")
        self.assertEqual((self.root / "CURRENT").read_bytes(), before_current)
        self.assertEqual(self.store.list_imports(), before_imports)
        self.assertEqual(self.store.stats()["row_count"], before_stats["row_count"])
        after_search = self.store.search(
            QueryRequest(
                query="stable@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
            )
        )
        self.assertEqual(
            [item.occurrence_id for item in after_search.results],
            [item.occurrence_id for item in before_search.results],
        )

    def test_windows_picker_does_not_create_tcl_interpreter(self) -> None:
        source = (
            Path(__file__).parents[2] / "phase1" / "storage_location.py"
        ).read_text(encoding="utf-8")
        self.assertNotIn("import tkinter", source)
        self.assertNotIn("tk.Tk(", source)
        self.assertIn("SHBrowseForFolderW", source)

    def test_windows_picker_uses_kernel32_for_console_owner(self) -> None:
        source = (
            Path(__file__).parents[2] / "phase1" / "storage_location.py"
        ).read_text(encoding="utf-8")
        self.assertIn("kernel32 = ctypes.windll.kernel32", source)
        self.assertIn("kernel32.GetConsoleWindow", source)
        self.assertNotIn("user32.GetConsoleWindow", source)

    def test_windows_picker_casts_wide_buffers_to_pointer_fields(self) -> None:
        import ctypes
        from ctypes import wintypes

        from phase1.storage_location import _wide_buffer_pointer

        class BrowseInfo(ctypes.Structure):
            _fields_ = [("pszDisplayName", wintypes.LPWSTR)]

        display_name = ctypes.create_unicode_buffer(260)
        pointer = _wide_buffer_pointer(ctypes, wintypes, display_name)
        BrowseInfo(pszDisplayName=pointer)
        self.assertIsInstance(pointer, wintypes.LPWSTR)

        source = (
            Path(__file__).parents[2] / "phase1" / "storage_location.py"
        ).read_text(encoding="utf-8")
        self.assertIn(
            "pszDisplayName=_wide_buffer_pointer(ctypes, wintypes, display_name)",
            source,
        )
        self.assertIn(
            "_wide_buffer_pointer(ctypes, wintypes, selected_buffer)",
            source,
        )

    def test_new_import_and_delete_work_after_reopening_the_migrated_root(self) -> None:
        self.store.ingest(
            io.BytesIO(b"email,name\nold@example.test,Old\n"),
            "old.csv",
        )
        target = Path(self.temp_dir.name) / "reopened-target"
        plan = self.location.validate_target(target)
        operation = self.location.start_operation(str(plan["plan_id"]))
        result = self._wait_for_terminal(str(operation["operation"]["id"]))
        self.assertEqual(result["status"], "restart_required")

        reopened = Phase1Store(target, storage_format="segments-v2")
        try:
            added = reopened.ingest(
                io.BytesIO(b"email,name\nnew@example.test,New\n"),
                "new.csv",
            )
            self.assertEqual(reopened.verify()["row_count"], 2)
            reopened.delete_import(added.import_id)
            self.assertEqual(reopened.verify()["row_count"], 1)
            response = reopened.search(
                QueryRequest(
                    query="old@example.test",
                    mode=SearchMode.EXACT,
                    fields=("email",),
                )
            )
            self.assertEqual(len(response.results), 1)
        finally:
            reopened.close()

    def test_stale_store_cannot_write_source_after_location_cutover(self) -> None:
        self.store.ingest(
            io.BytesIO(b"email,name\nold@example.test,Old\n"),
            "old.csv",
        )
        stale_store = Phase1Store(self.root, storage_format="segments-v2")
        target = Path(self.temp_dir.name) / "cutover-target"
        try:
            plan = self.location.validate_target(target)
            operation = self.location.start_operation(str(plan["plan_id"]))
            result = self._wait_for_terminal(str(operation["operation"]["id"]))
            self.assertEqual(result["status"], "restart_required")

            with self.assertRaises(Exception) as blocked:
                stale_store.ingest(
                    io.BytesIO(b"email,name\nstale@example.test,Stale\n"),
                    "stale.csv",
                )
            self.assertEqual(getattr(blocked.exception, "code", None), "restart_required")
        finally:
            stale_store.close()

    def test_restart_does_not_finalize_after_target_is_replaced(self) -> None:
        self.store.ingest(
            io.BytesIO(b"email,name\nold@example.test,Old\n"),
            "old.csv",
        )
        target = Path(self.temp_dir.name) / "replacement-target"
        plan = self.location.validate_target(target)
        operation = self.location.start_operation(str(plan["plan_id"]))
        result = self._wait_for_terminal(str(operation["operation"]["id"]))
        self.assertEqual(result["status"], "restart_required")

        replaced = Phase1Store(target, storage_format="segments-v2")
        try:
            replaced.ingest(
                io.BytesIO(b"email,name\nreplacement@example.test,Replacement\n"),
                "replacement.csv",
            )
        finally:
            replaced.close()

        reopened = Phase1Store(target, storage_format="segments-v2")
        try:
            reopened_location = StorageLocationManager(
                reopened,
                config_path=self.config,
                root_source="config",
            )
            self.assertEqual(reopened.readiness()["status"], "ready")
            self.assertEqual(
                reopened_location.status()["control_error"]["code"],
                "location_verification_failed",
            )
            with self.assertRaises(Phase1Error) as blocked:
                reopened.ingest(
                    io.BytesIO(b"email,name\nblocked@example.test,Blocked\n"),
                    "blocked.csv",
                )
            self.assertEqual(blocked.exception.code, "location_control_error")
            self.assertEqual(
                json_path(self.config)["transaction"]["state"],
                "restart_required",
            )
        finally:
            reopened.close()

    def test_invalid_migration_fence_does_not_hide_valid_canonical_storage(self) -> None:
        self.store.ingest(
            io.BytesIO(b"email,name\nvalid@example.test,Valid\n"),
            "valid.csv",
        )
        self.store.close()
        fence = self.root / "locks" / "storage-location.migration.json"
        fence.write_text("{not-json", encoding="utf-8")

        reopened = Phase1Store(self.root, storage_format="segments-v2")
        try:
            self.assertEqual(reopened.readiness()["status"], "ready")
            reopened_location = StorageLocationManager(
                reopened,
                config_path=self.config,
                root_source="default",
            )
            self.assertEqual(
                reopened_location.status()["control_error"]["code"],
                "migration_fence_invalid",
            )
            response = reopened.search(
                QueryRequest(
                    query="valid@example.test",
                    mode=SearchMode.EXACT,
                    fields=("email",),
                )
            )
            self.assertTrue(response.complete)
            with self.assertRaises(Phase1Error) as blocked:
                reopened.ingest(
                    io.BytesIO(b"email,name\nblocked@example.test,Blocked\n"),
                    "blocked.csv",
                )
            self.assertEqual(blocked.exception.code, "restart_required")
        finally:
            reopened.close()

    def test_semantically_invalid_migration_fence_stays_visible_and_blocks_writes(self) -> None:
        self.store.ingest(
            io.BytesIO(b"email,name\nvalid@example.test,Valid\n"),
            "valid.csv",
        )
        self.store.close()
        fence = self.root / "locks" / "storage-location.migration.json"
        fence.write_text(
            json.dumps(
                {
                    "version": 1,
                    "state": "migrating",
                    "operation_id": "",
                    "source_root": str(self.root),
                    "target_root": str(self.root.parent / "target"),
                }
            ),
            encoding="utf-8",
        )

        reopened = Phase1Store(self.root, storage_format="segments-v2")
        try:
            self.assertEqual(reopened.readiness()["status"], "ready")
            reopened_location = StorageLocationManager(
                reopened,
                config_path=self.config,
                root_source="default",
            )
            self.assertEqual(
                reopened_location.status()["control_error"]["code"],
                "migration_fence_invalid",
            )
            self.assertTrue(fence.exists())
            with self.assertRaises(Phase1Error) as blocked:
                reopened.ingest(
                    io.BytesIO(b"email,name\nblocked@example.test,Blocked\n"),
                    "blocked.csv",
                )
            self.assertEqual(blocked.exception.code, "restart_required")
        finally:
            reopened.close()

    def test_deferred_startup_finalizes_location_after_validation(self) -> None:
        self.store.ingest(
            io.BytesIO(b"email,name\nold@example.test,Old\n"),
            "old.csv",
        )
        target = Path(self.temp_dir.name) / "deferred-target"
        plan = self.location.validate_target(target)
        operation = self.location.start_operation(str(plan["plan_id"]))
        result = self._wait_for_terminal(str(operation["operation"]["id"]))
        self.assertEqual(result["status"], "restart_required")

        reopened = Phase1Store(
            target,
            storage_format="segments-v2",
            defer_startup=True,
        )
        try:
            StorageLocationManager(
                reopened,
                config_path=self.config,
                root_source="config",
            )
            self.assertEqual(reopened.readiness()["status"], "starting")
            reopened.start_background()
            self.assertTrue(reopened.wait_until_started(timeout=30))
            self.assertEqual(reopened.readiness()["status"], "ready")
            self.assertEqual(
                json_path(self.config)["transaction"]["state"],
                "complete",
            )
        finally:
            reopened.close()


def json_path(path: Path) -> dict[str, object]:
    import json

    return json.loads(path.read_text(encoding="utf-8"))
