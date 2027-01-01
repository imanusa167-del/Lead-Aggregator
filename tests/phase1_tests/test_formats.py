from __future__ import annotations

import gzip
import io
import json
import sqlite3
import tempfile
import tarfile
import unittest
import zipfile
from pathlib import Path

from phase0.contract import Presence, QueryRequest, SearchMode
from phase1.errors import IngestError
from phase1.store import Phase1Store


class FormatRouterTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.store = Phase1Store(self.root)

    def tearDown(self) -> None:
        self.store.close()
        self.temp_dir.cleanup()

    def test_json_union_preserves_missing_null_and_member_provenance(self) -> None:
        source = json.dumps(
            [
                {"email": "one@example.test", "city": None},
                {"email": "two@example.test", "name": "Two"},
            ],
            ensure_ascii=False,
        ).encode("utf-8")

        imported = self.store.ingest(io.BytesIO(source), "leads.json")

        self.assertEqual(imported.records_count, 2)
        verified = self.store.verify()
        manifest = verified["manifest"]
        descriptor = manifest["imports"][0]
        self.assertEqual(descriptor["source_format"], "json")
        self.assertEqual(len(descriptor["members"]), 1)
        records = list(self.store.iter_current_records())
        self.assertEqual(records[0]["fields"]["city"]["presence"], Presence.NULL.value)
        self.assertEqual(records[1]["fields"]["city"]["presence"], Presence.MISSING.value)
        self.assertEqual(
            records[0]["provenance"]["source_member_id"],
            descriptor["members"][0]["member_id"],
        )

    def test_jsonl_streams_rows_and_keeps_explicit_null_distinct(self) -> None:
        source = (
            b'{"email":"one@example.test","year":1927}\n'
            b'{"email":"two@example.test","year":null,"note":"\\\\N"}\n'
        )

        imported = self.store.ingest(io.BytesIO(source), "leads.jsonl")

        self.assertEqual(imported.records_count, 2)
        records = list(self.store.iter_current_records())
        self.assertEqual(records[0]["fields"]["year"]["raw"], "1927")
        self.assertEqual(records[1]["fields"]["year"]["presence"], Presence.NULL.value)
        self.assertEqual(records[1]["fields"]["note"]["raw"], r"\N")

    def test_utf8_delimiter_probe_does_not_fail_on_multibyte_boundary(self) -> None:
        rows = ["name,city"]
        rows.extend(f"Иван Иванов {index},Москва" for index in range(3905))
        source = ("\n".join(rows) + "\n").encode("utf-8")

        imported = self.store.ingest(io.BytesIO(source), "boundary.csv")

        self.assertEqual(imported.records_count, 3905)
        self.assertEqual(self.store.readiness()["status"], "ready")

    def test_tar_routes_members_and_rejects_symlinks(self) -> None:
        archive = io.BytesIO()
        with tarfile.open(fileobj=archive, mode="w") as handle:
            payload = b"email,name\none@example.test,One\n"
            info = tarfile.TarInfo("one.csv")
            info.size = len(payload)
            handle.addfile(info, io.BytesIO(payload))

        imported = self.store.ingest(io.BytesIO(archive.getvalue()), "bundle.tar")

        self.assertEqual(imported.records_count, 1)
        member = self.store.verify()["manifest"]["imports"][0]["members"][0]
        self.assertEqual(member["logical_path"], "one.csv")
        self.assertEqual(member["container"], "tar")

    def test_read_only_sqlite_routes_each_table_as_a_member(self) -> None:
        database = self.root / "input.sqlite"
        connection = sqlite3.connect(database)
        connection.executescript(
            """
            CREATE TABLE first(email TEXT, city TEXT);
            INSERT INTO first VALUES ('one@example.test', 'Moscow');
            CREATE TABLE second(email TEXT, name TEXT);
            INSERT INTO second VALUES ('two@example.test', 'Two');
            """
        )
        connection.commit()
        connection.close()

        with database.open("rb") as handle:
            imported = self.store.ingest(handle, database.name)

        self.assertEqual(imported.records_count, 2)
        manifest = self.store.verify()["manifest"]
        members = manifest["imports"][0]["members"]
        self.assertEqual({item["logical_path"] for item in members}, {"first", "second"})
        self.assertEqual(
            {item["format"] for item in members},
            {"sqlite-table"},
        )

    def test_mysql_sql_dump_routes_inserts_and_preserves_sql_presence_states(self) -> None:
        source = (
            "-- mysqldump header; semicolons in comments must not terminate a statement\n"
            "CREATE TABLE `people` (\n"
            "  `id` bigint NOT NULL,\n"
            "  `name` varchar(255),\n"
            "  `city` varchar(255),\n"
            "  `note` text\n"
            ");\n"
            "INSERT INTO `people` (`id`, `name`, `city`, `note`) VALUES\n"
            "(1, 'O\\'Reilly', 'Москва', NULL),\n"
            "(2, 'Алекс', 'Москва', ''),\n"
            "(3, 'Null literal', 'Москва', 'null'),\n"
            "(4, 'Comma value', 'Moscow', '\\N');\n"
        ).encode("utf-8")

        imported = self.store.ingest(io.BytesIO(source), "people.sql")

        self.assertEqual(imported.records_count, 4)
        self.assertEqual(imported.rejected_count, 0)
        manifest_import = self.store.verify()["manifest"]["imports"][0]
        self.assertEqual(manifest_import["source_format"], "sql")
        self.assertEqual(manifest_import["parser_profile"], "mysql-insert-dump-v1")
        self.assertEqual(manifest_import["members"][0]["format"], "sql")
        self.assertEqual(
            manifest_import["members"][0]["parser_profile"],
            "mysql-insert-dump-v1",
        )

        records = list(self.store.iter_current_records())
        self.assertEqual(records[0]["fields"]["name"]["raw"], "O'Reilly")
        self.assertEqual(records[0]["fields"]["note"]["presence"], Presence.NULL.value)
        self.assertEqual(records[1]["fields"]["note"]["presence"], Presence.EMPTY.value)
        self.assertEqual(
            records[2]["fields"]["note"]["presence"],
            Presence.LITERAL_NULL.value,
        )
        self.assertEqual(records[3]["fields"]["note"]["raw"], r"\N")
        self.assertEqual(records[3]["fields"]["note"]["presence"], Presence.VALUE.value)
        self.assertEqual(records[3]["provenance"]["source_member_format"], "sql")
        self.assertEqual(records[3]["provenance"]["member_row_ordinal"], 3)

    def test_mysql_sql_dump_uses_create_table_for_insert_without_columns(self) -> None:
        source = (
            "CREATE TABLE people (`id` bigint, `name` varchar(255));\n"
            "INSERT INTO people VALUES (7, 'Seven');\n"
        ).encode("utf-8")

        imported = self.store.ingest(io.BytesIO(source), "people.sql")

        self.assertEqual(imported.records_count, 1)
        record = list(self.store.iter_current_records())[0]
        self.assertEqual(record["fields"]["id"]["raw"], "7")
        self.assertEqual(record["fields"]["name"]["raw"], "Seven")

    def test_mysql_sql_dump_accepts_replace_and_insert_ignore_modifiers(self) -> None:
        source = (
            "CREATE TABLE people (`id` bigint, `name` varchar(255));\n"
            "REPLACE INTO people (`id`, `name`) VALUES (8, 'Eight');\n"
            "INSERT IGNORE INTO people (`id`, `name`) VALUES (9, 'Nine');\n"
        ).encode("utf-8")

        imported = self.store.ingest(io.BytesIO(source), "people.sql")

        self.assertEqual(imported.records_count, 2)
        self.assertEqual(
            [record["fields"]["name"]["raw"] for record in self.store.iter_current_records()],
            ["Eight", "Nine"],
        )

    def test_mysql_sql_dump_keeps_column_order_and_missing_fields_across_inserts(self) -> None:
        source = (
            "CREATE TABLE people (`id` bigint, `name` varchar(255), `city` varchar(255));\n"
            "INSERT INTO people (`id`, `name`) VALUES (1, 'One'), (2, 'Two');\n"
            "INSERT INTO people (`city`, `id`) VALUES ('Moscow', 3);\n"
        ).encode("utf-8")

        imported = self.store.ingest(io.BytesIO(source), "people.sql")

        self.assertEqual(imported.records_count, 3)
        records = list(self.store.iter_current_records())
        self.assertEqual(records[0]["fields"]["city"]["presence"], Presence.MISSING.value)
        self.assertEqual(records[1]["fields"]["name"]["raw"], "Two")
        self.assertEqual(records[2]["fields"]["id"]["raw"], "3")
        self.assertEqual(records[2]["fields"]["city"]["raw"], "Moscow")
        self.assertEqual(
            records[2]["fields"]["name"]["presence"],
            Presence.MISSING.value,
        )

    def test_mysql_sql_dump_rejects_width_mismatch_without_shifting_values(self) -> None:
        source = (
            "CREATE TABLE people (`id` bigint, `name` varchar(255), `city` varchar(255));\n"
            "INSERT INTO people (`id`, `name`, `city`) VALUES\n"
            "(1, 'accepted', 'Moscow'),\n"
            "(2, 'too short'),\n"
            "(3, 'too long', 'London', 'extra');\n"
        ).encode("utf-8")

        imported = self.store.ingest(io.BytesIO(source), "people.sql")

        self.assertEqual(imported.records_count, 1)
        self.assertEqual(imported.rejected_count, 2)
        record = list(self.store.iter_current_records())[0]
        self.assertEqual(record["fields"]["name"]["raw"], "accepted")
        self.assertEqual(record["fields"]["city"]["raw"], "Moscow")

    def test_mysql_sql_dump_fails_closed_on_unsupported_insert_form(self) -> None:
        source = b"INSERT INTO people (`id`) SELECT 1;\n"

        with self.assertRaises(IngestError) as raised:
            self.store.ingest(io.BytesIO(source), "people.sql")

        self.assertEqual(raised.exception.code, "unsupported_sql_insert")

    def test_mysql_sql_dump_fails_closed_on_trailing_values_comma(self) -> None:
        source = (
            "CREATE TABLE people (`id` bigint);\n"
            "INSERT INTO people (`id`) VALUES (1),;\n"
        ).encode("utf-8")

        with self.assertRaises(IngestError) as raised:
            self.store.ingest(io.BytesIO(source), "people.sql")

        self.assertEqual(raised.exception.code, "invalid_sql")

    def test_mysql_sql_dump_fails_closed_on_unexpected_insert_prefix(self) -> None:
        source = (
            "CREATE TABLE people (`id` bigint);\n"
            "INSERT INTO people unexpected VALUES (1);\n"
        ).encode("utf-8")

        with self.assertRaises(IngestError) as raised:
            self.store.ingest(io.BytesIO(source), "people.sql")

        self.assertEqual(raised.exception.code, "unsupported_sql_insert")

    def test_mysql_sql_dump_fails_closed_on_unsupported_on_duplicate_tail(self) -> None:
        source = (
            "CREATE TABLE people (`id` bigint);\n"
            "INSERT INTO people (`id`) VALUES (1) ON garbage;\n"
        ).encode("utf-8")

        with self.assertRaises(IngestError) as raised:
            self.store.ingest(io.BytesIO(source), "people.sql")

        self.assertEqual(raised.exception.code, "unsupported_sql_insert")

    def test_mysql_sql_dump_fails_closed_on_malformed_or_expression_values(self) -> None:
        source = (
            "CREATE TABLE people (`id` bigint, `name` varchar(255));\n"
            "INSERT INTO people (`id`, `name`) VALUES (1, 'ok' junk);\n"
        ).encode("utf-8")

        with self.assertRaises(IngestError) as raised:
            self.store.ingest(io.BytesIO(source), "people.sql")

        self.assertEqual(raised.exception.code, "invalid_sql")

    def test_mysql_sql_dump_rejects_nondeterministic_values_and_modifiers(self) -> None:
        for statement in (
            "REPLACE IGNORE INTO people (`id`) VALUES (1);",
            "INSERT IGNORE IGNORE INTO people (`id`) VALUES (1);",
            "INSERT INTO people (`id`) VALUES (CURRENT_TIMESTAMP);",
        ):
            source = (
                "CREATE TABLE people (`id` bigint);\n"
                f"{statement}\n"
            ).encode("utf-8")
            with self.subTest(statement=statement):
                with self.assertRaises(IngestError) as raised:
                    self.store.ingest(io.BytesIO(source), "people.sql")
                self.assertIn(
                    raised.exception.code,
                    {"invalid_sql", "unsupported_sql_value"},
                )

    def test_zip_routes_supported_members_without_merging_identity(self) -> None:
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as handle:
            handle.writestr("one.csv", "email,name\none@example.test,One\n")
            handle.writestr(
                "nested/two.jsonl",
                '{"email":"two@example.test","name":"Two"}\n',
            )

        imported = self.store.ingest(
            io.BytesIO(archive.getvalue()),
            "bundle.zip",
        )

        self.assertEqual(imported.records_count, 2)
        members = self.store.verify()["manifest"]["imports"][0]["members"]
        self.assertEqual(
            {item["logical_path"] for item in members},
            {"nested/two.jsonl", "one.csv"},
        )
        records = list(self.store.iter_current_records())
        self.assertEqual(
            len({item["provenance"]["source_member_id"] for item in records}),
            2,
        )

    def test_gzip_routes_the_inner_format(self) -> None:
        source = gzip.compress(b"email,name\none@example.test,One\n")

        imported = self.store.ingest(io.BytesIO(source), "leads.csv.gz")

        self.assertEqual(imported.records_count, 1)
        member = self.store.verify()["manifest"]["imports"][0]["members"][0]
        self.assertEqual(member["format"], "csv")
        self.assertEqual(member["container"], "gzip")

    def test_archive_path_traversal_fails_closed(self) -> None:
        archive = io.BytesIO()
        with zipfile.ZipFile(archive, "w") as handle:
            handle.writestr("../escape.csv", "email\nbad@example.test\n")

        with self.assertRaises(IngestError) as raised:
            self.store.ingest(io.BytesIO(archive.getvalue()), "unsafe.zip")

        self.assertEqual(raised.exception.code, "unsafe_archive_member")

class JsonKeyFidelityTests(unittest.TestCase):
    def test_json_keys_differing_only_by_case_are_preserved(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "case.json"
            source.write_text(
                '[{"Name":"A","name":"B"}]',
                encoding="utf-8",
            )
            with Phase1Store(root / "db", storage_format="segments-v2") as store:
                with source.open("rb") as handle:
                    imported = store.ingest(handle, source.name)
                self.assertEqual(imported.records_count, 1)
                manifest = store.verify()["manifest"]
                fields = next(iter(manifest["schemas"].values()))["fields"]
                self.assertEqual(
                    [field["name"] for field in fields],
                    ["Name", "name #2"],
                )
                result = store.search(
                    QueryRequest(query="A", mode=SearchMode.TOKEN, fields=("Name",))
                )
                self.assertEqual(result.total, 1)

    def test_json_duplicate_object_keys_are_preserved_deterministically(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "duplicate.json"
            source.write_text(
                '[{"name":"A","name":"B"}]',
                encoding="utf-8",
            )
            with Phase1Store(root / "db", storage_format="segments-v2") as store:
                with source.open("rb") as handle:
                    store.ingest(handle, source.name)
                manifest = store.verify()["manifest"]
                fields = next(iter(manifest["schemas"].values()))["fields"]
                self.assertEqual(
                    [field["name"] for field in fields],
                    ["name", "name #2"],
                )
                self.assertEqual(
                    store.search(
                        QueryRequest(
                            query="B",
                            mode=SearchMode.TOKEN,
                            fields=("name #2",),
                        )
                    ).total,
                    1,
                )
                result = store.search(
                    QueryRequest(query="B", mode=SearchMode.TOKEN, fields=("name #2",))
                )
                self.assertEqual(result.total, 1)
