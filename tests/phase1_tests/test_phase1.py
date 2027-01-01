from __future__ import annotations

import io
import json
import tempfile
import unittest
from pathlib import Path

from phase0.contract import QueryRequest, SearchMode
from phase1.ledger import measure
from phase1.store import Phase1Store


class Phase1StoreTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.store = Phase1Store(self.temp_dir.name)

    def tearDown(self) -> None:
        self.store.close()
        self.temp_dir.cleanup()

    def test_streaming_import_preserves_presence_states_and_round_trips(self) -> None:
        source = (
            "external_id,email,name,notes\n"
            "00127,ivan@example.test,Тимур,\n"
            "00128,\\N,null,\"quoted, note\"\n"
            "00129,,invalid,\n"
        ).encode("utf-8")

        imported = self.store.ingest(io.BytesIO(source), "contacts.csv")
        self.assertEqual(imported.records_count, 3)
        self.assertTrue(imported.generation_id)

        response = self.store.search(
            QueryRequest(
                query="00127",
                mode=SearchMode.EXACT,
                fields=("external_id",),
            )
        )
        self.assertEqual([item.row_ordinal for item in response.results], [0])
        self.assertEqual(response.results[0].display_values[0][1], "00127")

        payload_records = list(self.store.iter_current_records())
        states = {
            value["presence"]
            for record in payload_records
            for value in record["fields"].values()
        }
        self.assertEqual(
            states,
            {"value", "empty", "null", "literal_null"},
        )
        literal_null = self.store.search(
            QueryRequest(query="null", mode=SearchMode.TOKEN)
        )
        self.assertEqual([item.row_ordinal for item in literal_null.results], [1])

    def test_quoted_newlines_and_explicit_encoding_are_streamed(self) -> None:
        source = "name,city\nИван,\"Москва\nцентр\"\n".encode("cp1251")
        imported = self.store.ingest(
            io.BytesIO(source),
            "russian.csv",
            encoding="cp1251",
        )
        self.assertEqual(imported.records_count, 1)
        response = self.store.search(
            QueryRequest(query="центр", mode=SearchMode.TOKEN)
        )
        self.assertEqual(len(response.results), 1)

    def test_same_filename_different_schemas_remain_isolated(self) -> None:
        first = self.store.ingest(
            io.BytesIO(b"external_id,name\n00127,Timur\n"),
            "same.csv",
        )
        second = self.store.ingest(
            io.BytesIO(b"email,city\nivan@example.test,Moscow\n"),
            "same.csv",
        )
        self.assertNotEqual(first.schema_fp, second.schema_fp)

        response = self.store.search(
            QueryRequest(
                query="00127",
                mode=SearchMode.EXACT,
                fields=("external_id",),
            )
        )
        self.assertEqual([item.import_id for item in response.results], [first.import_id])

    def test_exact_token_auto_and_prefix_use_canonical_verification(self) -> None:
        imported = self.store.ingest(
            io.BytesIO(
                "email,name,city,birth_year\n"
                "duplicate@example.test,Тимур Васильевич,Moscow,1927\n"
                "duplicate@example.test,Other Person,London,1980\n"
                "ivan@example.test,Иван,Москва,1990\n".encode("utf-8")
            ),
            "people.csv",
        )

        exact = self.store.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=10,
            )
        )
        self.assertEqual(len(exact.results), 2)

        auto = self.store.search(
            QueryRequest(query="Тимур 1927", mode=SearchMode.AUTO)
        )
        self.assertEqual([item.row_ordinal for item in auto.results], [0])
        self.assertEqual(auto.results[0].match_tier, "typed_exact")
        self.assertIn("birth_year", auto.results[0].matched_fields)
        self.assertIn("text_token", auto.results[0].match_reasons)
        auto_json = auto.to_json()
        self.assertIn("plan_evidence", auto_json)
        self.assertNotIn(
            "Тимур",
            json.dumps(auto_json["plan_evidence"], ensure_ascii=False),
        )

        prefix = self.store.search(
            QueryRequest(
                query="dupl*",
                mode=SearchMode.PREFIX,
                fields=("email",),
            )
        )
        self.assertEqual(len(prefix.results), 2)
        self.assertEqual(prefix.results[0].match_tier, "explicit_prefix")
        self.assertEqual(imported.records_count, 3)

    def test_compressed_postings_and_sqlite_fallback_have_identical_results(self) -> None:
        self.store.ingest(
            io.BytesIO(
                b"name,city\n"
                b"Alpha Beta,Moscow\n"
                b"Alpha,Moscow\n"
                b"Gamma,Sochi\n"
                b"Alpha Gamma,Kazan\n"
            ),
            "postings.csv",
        )
        manifest = self.store.verify()["manifest"]
        self.assertEqual(
            manifest["postings_format"],
            "postings-v2-binary-lexicon-v1",
        )
        for segment in manifest["segments"]:
            names = {
                item["path"].rsplit("/", 1)[-1]
                for item in segment["files"]
            }
            self.assertIn("postings.bin", names)
            self.assertIn("postings.lexicon.bin", names)
            self.assertEqual(
                segment["postings_completeness"]["status"],
                "verified",
            )

        requests = (
            QueryRequest(
                query="alpha beta",
                mode=SearchMode.TOKEN,
                fields=("name",),
                limit=20,
            ),
            QueryRequest(
                query="alp*",
                mode=SearchMode.PREFIX,
                fields=("name",),
                limit=20,
            ),
        )
        sqlite_store = Phase1Store(self.temp_dir.name, postings_mode="sqlite")
        compressed_store = Phase1Store(
            self.temp_dir.name,
            postings_mode="compressed",
        )
        try:
            for request in requests:
                sqlite_response = sqlite_store.search(request)
                compressed_response = compressed_store.search(request)
                self.assertEqual(
                    [item.occurrence_id for item in compressed_response.results],
                    [item.occurrence_id for item in sqlite_response.results],
                )
                self.assertEqual(compressed_response.total, sqlite_response.total)
                self.assertTrue(compressed_response.complete)
        finally:
            sqlite_store.close()
            compressed_store.close()

    def test_delete_invalidates_old_cursor_and_reclaims_deleted_storage(self) -> None:
        first = self.store.ingest(
            io.BytesIO(b"email,name\nduplicate@example.test,first\n"),
            "same.csv",
        )
        second = self.store.ingest(
            io.BytesIO(b"email,name\nduplicate@example.test,second\n"),
            "same.csv",
        )
        response_before = self.store.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=1,
            )
        )
        self.assertEqual(len(response_before.results), 1)
        self.assertTrue(response_before.next_cursor)

        before = measure(self.temp_dir.name)
        old_generation = Path(self.temp_dir.name) / "generations" / response_before.generation_id
        self.assertTrue(old_generation.is_dir())

        self.store.delete_import(first.import_id)
        current = self.store.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=10,
            )
        )
        old = self.store.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                cursor=response_before.next_cursor,
                limit=1,
            )
        )
        self.assertEqual([item.import_id for item in current.results], [second.import_id])
        self.assertFalse(old.complete)
        self.assertEqual(old.error_code, "snapshot_expired")
        self.assertFalse(old_generation.exists())
        self.assertLess(measure(self.temp_dir.name).total_allocated_bytes, before.total_allocated_bytes)

    def test_delete_reclaims_generations_that_contain_only_deleted_imports(self) -> None:
        imported = self.store.ingest(
            io.BytesIO(b"email,name\nold@example.test,old\n"),
            "old.csv",
        )
        before = self.store.stats()
        old_generation = Path(self.temp_dir.name) / "generations" / imported.generation_id
        self.assertTrue(old_generation.is_dir())

        deleted = self.store.delete_import(imported.import_id)

        after = self.store.stats()
        self.assertEqual(deleted.deleted_records, 1)
        self.assertEqual(after["visible_imports"], 0)
        self.assertEqual(after["ready_generations"], 1)
        self.assertLess(after["allocated_bytes"], before["allocated_bytes"])
        self.assertFalse(old_generation.exists())

        replacement = self.store.ingest(
            io.BytesIO(b"email,name\nnew@example.test,new\n"),
            "new.csv",
        )
        final = self.store.stats()
        self.assertTrue(replacement.generation_id)
        self.assertEqual(final["visible_imports"], 1)
        self.assertEqual(final["ready_generations"], 1)

    def test_successive_imports_use_reusable_segments(self) -> None:
        first = self.store.ingest(
            io.BytesIO(b"email,name\nfirst@example.test,first\n"),
            "first.csv",
        )
        second = self.store.ingest(
            io.BytesIO(b"email,name\nsecond@example.test,second\n"),
            "second.csv",
        )

        verified = self.store.verify()
        self.assertEqual(verified["manifest"]["storage_format"], "segments-v1")
        self.assertGreaterEqual(len(verified["manifest"]["segments"]), 2)
        self.assertEqual(verified["row_count"], 2)
        self.assertEqual(
            {
                item.import_id
                for item in self.store.search(
                    QueryRequest(
                        "example.test",
                        SearchMode.TOKEN,
                        fields=("email",),
                        limit=10,
                    )
                ).results
            },
            {first.import_id, second.import_id},
        )

    def test_delete_compacts_tombstoned_segments_at_the_threshold(self) -> None:
        first = self.store.ingest(
            io.BytesIO(
                b"email,name\n"
                b"first@example.test,first\n"
            ),
            "first.csv",
        )
        second = self.store.ingest(
            io.BytesIO(b"email,name\nkeep@example.test,keep\n"),
            "second.csv",
        )

        self.store.delete_import(first.import_id)

        manifest = self.store.verify()["manifest"]
        self.assertEqual(manifest["storage_format"], "segments-v1")
        self.assertEqual(manifest["row_count"], 1)
        self.assertEqual(manifest["physical_row_count"], 1)
        self.assertEqual(len(manifest["segments"]), 1)
        self.assertEqual(manifest["segments"][0]["row_count"], 1)
        self.assertEqual(manifest["imports"][0]["import_id"], second.import_id)

    def test_delete_compaction_quota_is_checked_before_replacement_build(self) -> None:
        first = self.store.ingest(
            io.BytesIO(b"email,name\nfirst@example.test,first\n"),
            "first.csv",
        )
        self.store.ingest(
            io.BytesIO(b"email,name\nkeep@example.test,keep\n"),
            "second.csv",
        )
        baseline = self.store.verify()["ledger"]["total_allocated_bytes"]
        segment_names = {
            path.name
            for path in (Path(self.temp_dir.name) / "segments").iterdir()
        }
        generation_id = self.store.manager.current_id()
        self.store.quota_bytes = baseline + 1

        with self.assertRaisesRegex(Exception, "quota"):
            self.store.delete_import(first.import_id)

        self.assertEqual(self.store.manager.current_id(), generation_id)
        self.assertEqual(
            {
                path.name
                for path in (Path(self.temp_dir.name) / "segments").iterdir()
            },
            segment_names,
        )

    def test_cursor_is_bound_to_query_and_limit(self) -> None:
        self.store.ingest(
            io.BytesIO(
                b"email,name\n"
                b"duplicate@example.test,one\n"
                b"duplicate@example.test,two\n"
            ),
            "same.csv",
        )
        first = self.store.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=1,
            )
        )
        self.assertTrue(first.next_cursor)
        second = self.store.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=1,
                cursor=first.next_cursor,
            )
        )
        self.assertEqual(len(second.results), 1)
        mismatch = self.store.search(
            QueryRequest(
                query="other@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=1,
                cursor=first.next_cursor,
            )
        )
        self.assertFalse(mismatch.complete)
        self.assertEqual(mismatch.error_code, "cursor_mismatch")

    def test_manifest_validation_and_recovery_fail_closed(self) -> None:
        imported = self.store.ingest(
            io.BytesIO(b"email\nivan@example.test\n"),
            "contacts.csv",
        )
        current_path = Path(self.temp_dir.name) / "CURRENT"
        pointer = json.loads(current_path.read_text(encoding="utf-8"))
        manifest = (
            Path(self.temp_dir.name)
            / "generations"
            / pointer["generation_id"]
            / "manifest.json"
        )
        manifest.write_text("{}\n", encoding="utf-8")
        broken = Phase1Store(self.temp_dir.name)
        try:
            readiness = broken.readiness()
            self.assertEqual(readiness["availability"], "repair_required")
            self.assertEqual(readiness["error"]["code"], "manifest_hash_mismatch")
            self.assertEqual(
                broken.search(QueryRequest(query="ivan")).error_code,
                "repair_required",
            )
            self.assertTrue(imported.generation_id)
        finally:
            broken.close()

    def test_quota_refusal_has_no_published_side_effect(self) -> None:
        limited = Phase1Store(self.temp_dir.name, quota_bytes=100)
        try:
            with self.assertRaisesRegex(Exception, "quota"):
                limited.ingest(io.BytesIO(b"email\nivan@example.test\n"), "x.csv")
            self.assertFalse((Path(self.temp_dir.name) / "CURRENT").exists())
        finally:
            limited.close()


if __name__ == "__main__":
    unittest.main()
