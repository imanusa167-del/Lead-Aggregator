from __future__ import annotations

import io
import threading
import time
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from phase0.contract import QueryRequest
from phase1.store import Phase1Store


class StartupLifecycleTests(unittest.TestCase):
    def test_deferred_store_reports_starting_without_exposing_zero_data(self) -> None:
        with TemporaryDirectory() as tmp:
            store = Phase1Store(Path(tmp), storage_format="segments-v2", defer_startup=True)
            try:
                ready = store.readiness()
                self.assertEqual(ready["status"], "starting")
                self.assertEqual(ready["availability"], "index_not_ready")
                self.assertFalse(ready["ready"])
                self.assertIsNone(ready.get("data"))

                search = store.search(QueryRequest(query="alex"))
                self.assertFalse(search.complete)
                self.assertEqual(search.error_code, "index_not_ready")
                self.assertEqual(search.availability.value, "index_not_ready")

                stats = store.stats()
                self.assertEqual(stats["status"], "starting")
                self.assertIsNone(stats.get("data"))
            finally:
                store.close()

    def test_background_startup_is_non_blocking_and_finishes(self) -> None:
        with TemporaryDirectory() as tmp:
            store = Phase1Store(Path(tmp), storage_format="segments-v2", defer_startup=True)
            entered = threading.Event()
            release = threading.Event()
            original_start = store.manager.start

            def delayed_start() -> object:
                entered.set()
                self.assertTrue(release.wait(5))
                return original_start()

            store.manager.start = delayed_start  # type: ignore[method-assign]
            try:
                store.start_background()
                self.assertTrue(entered.wait(5))
                self.assertEqual(store.readiness()["status"], "starting")
                release.set()
                self.assertTrue(store.wait_until_started(5))
                self.assertEqual(store.readiness()["status"], "search_unavailable")
            finally:
                release.set()
                store.close()

    def test_readiness_uses_published_snapshot_not_revalidation(self) -> None:
        with TemporaryDirectory() as tmp:
            store = Phase1Store(Path(tmp), storage_format="segments-v2")
            try:
                store.ingest(
                    io.BytesIO(b"email,name\nalex@example.test,Alex\n"),
                    "base.csv",
                )
                with mock.patch.object(
                    store.manager,
                    "verify_current",
                    side_effect=AssertionError("readiness revalidated the generation"),
                ):
                    first = store.readiness()
                    second = store.readiness()
                self.assertEqual(first["status"], "ready")
                self.assertEqual(second["generation_id"], first["generation_id"])
            finally:
                store.close()

    def test_manifest_snapshot_supplies_imports_without_opening_reader(self) -> None:
        with TemporaryDirectory() as tmp:
            store = Phase1Store(Path(tmp), storage_format="segments-v2")
            try:
                store.ingest(
                    io.BytesIO(b"email,name\nalex@example.test,Alex\n"),
                    "base.csv",
                )
                with mock.patch.object(
                    store.manager,
                    "open",
                    side_effect=AssertionError("imports opened a second reader"),
                ):
                    rows = store.list_imports()
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["source_label"], "base.csv")
                self.assertTrue(rows[0]["visible"])
            finally:
                store.close()

    def test_background_recovery_preserves_search_and_compact_snapshot(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            with Phase1Store(root, storage_format="segments-v2") as seeded:
                seeded.ingest(
                    io.BytesIO(
                        b"email,name\nalex@example.test,Alex\n"
                        b"ivan@example.test,Ivan\n"
                    ),
                    "base.csv",
                )
            store = Phase1Store(
                root,
                storage_format="segments-v2",
                defer_startup=True,
            )
            try:
                self.assertEqual(store.readiness()["status"], "starting")
                store.start_background()
                self.assertTrue(store.wait_until_started(10))
                ready = store.readiness()
                self.assertEqual(ready["status"], "ready")
                self.assertEqual(ready["row_count"], 2)
                response = store.search(QueryRequest(query="alex"))
                self.assertTrue(response.complete)
                self.assertEqual(len(response.results), 1)
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
