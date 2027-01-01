from __future__ import annotations

import io
import tempfile
import unittest
from pathlib import Path

from phase0.contract import QueryRequest, SearchMode
from phase1.compact import CompactIndexReader
from phase1.errors import IntegrityError
from phase1.store import Phase1Store


class CompactV4Tests(unittest.TestCase):
    def test_compact_generation_round_trips_all_search_lanes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                imported = store.ingest(
                    io.BytesIO(
                        (
                            "email,name,city,birth_year\n"
                            "alex@example.test,Алекс Тимур,Москва,1927\n"
                            "ivan@example.test,Иван,Сочи,1980\n"
                            "alex@example.test,Другой,London,1990\n"
                        ).encode("utf-8")
                    ),
                    "people.csv",
                )

                manifest = store.verify()["manifest"]
                self.assertEqual(manifest["storage_format"], "segments-v2")
                self.assertEqual(manifest["index_format"], "compact-sidecar-v2")
                self.assertNotIn("postings_format", manifest)
                names = {
                    item["path"].rsplit("/", 1)[-1]
                    for item in manifest["segments"][0]["files"]
                }
                self.assertEqual(names, {"payload.lcr", "index.c4"})
                index_path = next(
                    Path(temporary) / item["path"]
                    for item in manifest["segments"][0]["files"]
                    if item["path"].endswith("/index.c4")
                )
                index = CompactIndexReader(index_path)
                try:
                    self.assertEqual(index.version, 3)
                finally:
                    index.close()

                exact = store.search(
                    QueryRequest(
                        query="alex@example.test",
                        mode=SearchMode.EXACT,
                        fields=("email",),
                    )
                )
                self.assertEqual(
                    [item.row_ordinal for item in exact.results],
                    [0, 2],
                )
                token = store.search(
                    QueryRequest(
                        query="алекс",
                        mode=SearchMode.TOKEN,
                        fields=("name",),
                    )
                )
                self.assertEqual([item.row_ordinal for item in token.results], [0])
                prefix = store.search(
                    QueryRequest(
                        query="ал*",
                        mode=SearchMode.PREFIX,
                        fields=("name",),
                    )
                )
                self.assertEqual([item.row_ordinal for item in prefix.results], [0])
                auto = store.search(
                    QueryRequest(query="Алекс 1927 Москва", mode=SearchMode.AUTO)
                )
                self.assertEqual([item.row_ordinal for item in auto.results], [0])
                categories = store.stats()["ledger"]["by_category"]
                self.assertEqual(categories.get("sqlite", 0), 0)
                self.assertGreater(categories.get("compact_index", 0), 0)
                self.assertEqual(imported.records_count, 3)

    def test_broad_query_keeps_total_and_cursor_semantics(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                rows = "\n".join(
                    f"common-{index},common-{index},common"
                    for index in range(120)
                )
                store.ingest(
                    io.BytesIO(
                        f"name,notes,city\n{rows}\n".encode("utf-8")
                    ),
                    "broad.csv",
                )

                first = store.search(
                    QueryRequest(
                        query="common",
                        mode=SearchMode.AUTO,
                        limit=7,
                    )
                )
                second = store.search(
                    QueryRequest(
                        query="common",
                        mode=SearchMode.AUTO,
                        limit=7,
                        cursor=first.next_cursor,
                    )
                )

                self.assertTrue(first.complete)
                self.assertTrue(second.complete)
                self.assertEqual(first.total, 120)
                self.assertEqual(second.total, 120)
                self.assertEqual(
                    [item.row_ordinal for item in first.results],
                    list(range(7)),
                )
                self.assertEqual(
                    [item.row_ordinal for item in second.results],
                    list(range(7, 14)),
                )
                self.assertEqual(
                    {item.occurrence_id for item in first.results}
                    & {item.occurrence_id for item in second.results},
                    set(),
                )

    def test_delete_reimport_keeps_certified_count_on_live_compact_rows(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                old = store.ingest(
                    io.BytesIO(b"old_name,old_value\nold,2020\n"),
                    "old.csv",
                )
                store.delete_import(old.import_id)
                store.ingest(
                    io.BytesIO(
                        (
                            "name,year\n"
                            "Alice,2020\n"
                            "Bob,2019\n"
                            "Carol,2020\n"
                        ).encode("utf-8")
                    ),
                    "new.csv",
                )

                response = store.search(
                    QueryRequest(
                        query="2020",
                        mode=SearchMode.AUTO,
                        limit=1,
                    )
                )

                self.assertTrue(response.complete)
                self.assertEqual(response.total, 2)
                self.assertEqual(len(response.results), 1)
                self.assertEqual(
                    response.plan_evidence["schema_count"],
                    1,
                )
                self.assertEqual(
                    response.to_json()["count_mode"],
                    "certified_snapshot_count",
                )

    def test_certified_count_filters_stale_rows_kept_in_a_reused_segment(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                imported = []
                for label, count in (
                    ("a.csv", 100),
                    ("b.csv", 100),
                    ("c.csv", 1),
                    ("d.csv", 100),
                ):
                    rows = "\n".join(
                        f"common-{label}-{index},common"
                        for index in range(count)
                    )
                    imported.append(
                        store.ingest(
                            io.BytesIO(
                                f"name,city\n{rows}\n".encode("utf-8")
                            ),
                            label,
                        )
                    )

                # This compacts a+b+c into one segment.
                store.delete_import(imported[3].import_id)
                # c is small enough that its stale row remains in the reused
                # a+b+c segment instead of forcing another compaction.
                store.delete_import(imported[2].import_id)

                response = store.search(
                    QueryRequest(
                        query="common",
                        mode=SearchMode.TOKEN,
                        fields=("city",),
                        limit=25,
                    )
                )

                self.assertTrue(response.complete)
                self.assertEqual(response.total, 200)
                self.assertEqual(len(response.results), 25)
                self.assertEqual(
                    response.to_json()["count_mode"],
                    "certified_snapshot_count",
                )
                self.assertNotIn(
                    imported[2].import_id,
                    {item.import_id for item in response.results},
                )

    def test_certified_cursor_order_is_stable_across_segments(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                for label in ("a.csv", "b.csv", "c.csv"):
                    store.ingest(
                        io.BytesIO(
                            (
                                "name,city\n"
                                f"{label}-0,common\n"
                                f"{label}-1,common\n"
                            ).encode("utf-8")
                        ),
                        label,
                    )

                request = QueryRequest(
                    query="common",
                    mode=SearchMode.TOKEN,
                    fields=("city",),
                    limit=2,
                )
                seen: list[str] = []
                cursor = None
                while True:
                    page = store.search(
                        QueryRequest(
                            query=request.query,
                            mode=request.mode,
                            fields=request.fields,
                            limit=request.limit,
                            cursor=cursor,
                        )
                    )
                    self.assertTrue(page.complete)
                    self.assertEqual(page.total, 6)
                    seen.extend(item.occurrence_id for item in page.results)
                    if page.next_cursor is None:
                        break
                    cursor = page.next_cursor

                self.assertEqual(len(seen), 6)
                self.assertEqual(len(set(seen)), 6)

    def test_compact_index_tampering_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                store.ingest(
                    io.BytesIO(b"email,name\nalex@example.test,Alex\n"),
                    "people.csv",
                )
                manifest = store.verify()["manifest"]
                index_path = (
                    Path(temporary)
                    / manifest["segments"][0]["files"][1]["path"]
                )
                data = bytearray(index_path.read_bytes())
                data[-1] ^= 1
                index_path.write_bytes(data)
                with self.assertRaises(IntegrityError):
                    store.verify()
