from __future__ import annotations

import io
import json
import multiprocessing
import os
import tempfile
import time
import unittest
from pathlib import Path

from phase0.contract import QueryRequest, SearchMode
from phase1.ledger import measure
from phase1.store import Phase1Store


def _get_killed_mid_import(root: str, ready: multiprocessing.Event) -> None:
    """Simulate a user closing the app while a big import is in flight."""

    store = Phase1Store(root, storage_format="segments-v2")
    import uuid
    staging = Path(root) / "staging" / f"import-{uuid.uuid4().hex}"
    staging.mkdir(parents=True)
    # кусок уже сброшенного 300 МБ источника
    (staging / "source-dead.bin").write_bytes(b"x" * 4_000_000)
    ready.set()
    os._exit(0)  # жёсткий kill: ни finally, ни cleanup


class EmptyHeaderTests(unittest.TestCase):
    def test_empty_headers_are_renamed_and_searchable(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                result = store.ingest(
                    io.BytesIO(b"name,,city\nIvan Petrov,,Moscow\n"),
                    "part1.csv",
                )
                self.assertEqual(result.records_count, 1)
                hit = store.search(
                    QueryRequest(
                        query="Ivan",
                        mode=SearchMode.TOKEN,
                        fields=("name",),
                    )
                )
                self.assertTrue(hit.complete)
                self.assertEqual(len(hit.results), 1)
                moscow = store.search(
                    QueryRequest(query="Moscow", mode=SearchMode.AUTO)
                )
                self.assertTrue(moscow.complete)
                self.assertEqual(len(moscow.results), 1)

    def test_xlsx_empty_and_mixed_headers_are_accepted(self) -> None:
        import openpyxl

        workbook = openpyxl.Workbook()
        sheet = workbook.active
        sheet.append(["", "Наименование", "?", ""])
        sheet.append([None, "АЛЕКС-НН", 42, None])
        buffer = io.BytesIO()
        workbook.save(buffer)
        buffer.seek(0)
        with tempfile.TemporaryDirectory() as temporary:
            store = Phase1Store(Path(temporary), storage_format="segments-v2")
            try:
                result = store.ingest(buffer, "part1.xlsx")
                self.assertEqual(result.records_count, 1)
                hit = store.search(
                    QueryRequest(
                        query="алекс",
                        mode=SearchMode.TOKEN,
                        fields=("Наименование",),
                    )
                )
                self.assertTrue(hit.complete)
                self.assertEqual(len(hit.results), 1)
            finally:
                store.close()


class MidImportKillTests(unittest.TestCase):
    def test_hard_killed_import_leaves_no_bytes_after_restart(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root, storage_format="segments-v2"):
                pass
            before = measure(root).total_allocated_bytes
            ready = multiprocessing.Event()
            proc = multiprocessing.Process(
                target=_get_killed_mid_import, args=(root, ready)
            )
            proc.start()
            ready.wait(10)
            proc.join(10)
            # процесс умер, не вызывая cleanup
            with Phase1Store(root, storage_format="segments-v2") as restarted:
                after = measure(root).total_allocated_bytes
                self.assertEqual(before, after)
                self.assertEqual(restarted.catalog.list_imports(), [])
                staging = root / "staging"
                self.assertFalse(any(staging.iterdir()) if staging.exists() else False)


if __name__ == "__main__":
    unittest.main()
