from __future__ import annotations

import io
import tempfile
import time
import unittest
from pathlib import Path

from phase0.contract import QueryRequest, SearchMode
from phase1.store import Phase1Store


class ReaderCacheIntegrationTests(unittest.TestCase):
    def test_sequential_searches_reuse_the_same_validated_reader(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(Path(temporary), storage_format="segments-v2") as store:
                rows = "\n".join(
                    f"email{i}@example.test,Имя{i},Город{i % 20}"
                    for i in range(500)
                )
                store.ingest(
                    io.BytesIO(f"email,name,city\n{rows}\n".encode("utf-8")),
                    "people.csv",
                )
                query = QueryRequest(
                    query="email0@example.test",
                    mode=SearchMode.EXACT,
                    fields=("email",),
                )
                # первый поиск создаёт reader
                t0 = time.perf_counter()
                first = store.search(query)
                t1 = time.perf_counter() - t0
                # второй поиск должен переиспользовать его
                t0 = time.perf_counter()
                second = store.search(query)
                t2 = time.perf_counter() - t0
                self.assertEqual(len(first.results), 1)
                self.assertEqual(len(second.results), 1)
                self.assertEqual(first.results[0].row_ordinal, second.results[0].row_ordinal)
                # без кеша второй поиск почти такой же дорогой, как первый
                self.assertLess(t2, t1 * 0.6)

    def test_new_import_invalidates_the_cache_and_sees_new_rows(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(Path(temporary), storage_format="segments-v2") as store:
                store.ingest(
                    io.BytesIO(b"email,name\nalex@example.test,Alex\n"),
                    "one.csv",
                )
                old = store.search(QueryRequest(query="Alex", mode=SearchMode.TOKEN))
                self.assertEqual(len(old.results), 1)
                store.ingest(
                    io.BytesIO(b"email,name\nnew@example.test,New\n"),
                    "two.csv",
                )
                fresh = store.search(QueryRequest(query="New", mode=SearchMode.TOKEN))
                self.assertEqual(len(fresh.results), 1)
                combined = store.search(QueryRequest(query="Alex", mode=SearchMode.TOKEN))
                self.assertEqual(len(combined.results), 1)


if __name__ == "__main__":
    unittest.main()
