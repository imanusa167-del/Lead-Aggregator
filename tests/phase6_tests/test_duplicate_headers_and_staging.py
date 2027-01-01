from __future__ import annotations

import io
import tempfile
import unittest
from pathlib import Path

import openpyxl

from phase0.contract import QueryRequest, SearchMode
from phase1.ledger import measure
from phase1.store import Phase1Store


def _xlsx_with_duplicate_question_headers() -> io.BytesIO:
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.append(["?", "Наименование", "?"])
    sheet.append([120917000, "АЛЕКС-НН, ООО", 15240000])
    buffer = io.BytesIO()
    workbook.save(buffer)
    buffer.seek(0)
    return buffer


def _xlsx_with_value_under_empty_header() -> io.BytesIO:
    workbook = openpyxl.Workbook()
    sheet = workbook.active
    sheet.append(["Наименование", None])
    sheet.append(["Клиника", "UNNAMED_VALUE_9001"])
    buffer = io.BytesIO()
    workbook.save(buffer)
    buffer.seek(0)
    return buffer


class DuplicateHeadersTests(unittest.TestCase):
    def test_csv_duplicate_headers_are_accepted_and_searchable(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                result = store.ingest(
                    io.BytesIO(b"?,name,?\n100,ALEX-NN,200\n"),
                    "big.csv",
                )
                self.assertEqual(result.records_count, 1)
                hit = store.search(
                    QueryRequest(
                        query="alex",
                        mode=SearchMode.TOKEN,
                        fields=("name",),
                    )
                )
                self.assertTrue(hit.complete)
                self.assertEqual(len(hit.results), 1)
                exact = store.search(
                    QueryRequest(
                        query="100",
                        mode=SearchMode.EXACT,
                        fields=("?",),
                    )
                )
                self.assertTrue(exact.complete)
                self.assertEqual(len(exact.results), 1)

    def test_xlsx_duplicate_headers_are_accepted_and_searchable(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                result = store.ingest(
                    _xlsx_with_duplicate_question_headers(),
                    "big.xlsx",
                )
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

    def test_xlsx_value_under_empty_header_is_preserved_and_searchable(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                result = store.ingest(
                    _xlsx_with_value_under_empty_header(),
                    "empty-header.xlsx",
                )
                self.assertEqual(result.records_count, 1)
                record = next(store.iter_current_records())
                self.assertEqual(
                    record["fields"]["Колонка 2"]["raw"],
                    "UNNAMED_VALUE_9001",
                )
                hit = store.search(
                    QueryRequest(
                        query="UNNAMED_VALUE_9001",
                        mode=SearchMode.TOKEN,
                        fields=("Колонка 2",),
                    )
                )
                self.assertTrue(hit.complete)
                self.assertEqual(len(hit.results), 1)

    def test_failed_import_leaves_no_staging_or_catalog_garbage(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root, storage_format="segments-v2") as store:
                before = measure(root).total_allocated_bytes
                bad = b"bad\x00bytes" * 200_000  # ~1.7 MB, гарантированный отказ
                with self.assertRaises(Exception):
                    store.ingest(io.BytesIO(bad), "huge.csv")
                after = measure(root).total_allocated_bytes
                self.assertEqual(before, after)
                self.assertEqual(store.catalog.list_imports(), [])
                staging = root / "staging"
                if staging.exists():
                    self.assertEqual(list(staging.rglob("*")), [])


class OrphanStagingTests(unittest.TestCase):
    def test_startup_reclaims_orphan_staging_after_hard_kill(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root, storage_format="segments-v2"):
                pass
            orphan = root / "staging" / "import-deadbeef"
            orphan.mkdir(parents=True)
            (orphan / "source.bin").write_bytes(b"x" * 4096)
            before = measure(root).total_allocated_bytes
            # имитируем жёсткий kill: новый процесс открывает тот же root
            with Phase1Store(root, storage_format="segments-v2"):
                after = measure(root).total_allocated_bytes
            self.assertFalse(orphan.exists())
            self.assertLess(after, before)


if __name__ == "__main__":
    unittest.main()
