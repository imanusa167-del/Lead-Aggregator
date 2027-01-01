from __future__ import annotations

import io
import json
import sqlite3
import struct
import tempfile
import unittest
from pathlib import Path

from phase0.contract import PrefixClause, QueryRequest, SearchMode, TextClause
from phase1.errors import IntegrityError
from phase1.generation import GenerationReader, sha256_file
from phase1.ids import canonical_json
from phase1.lcr import MAGIC, MAGIC2, LCRReader, LCRWriter
from phase1.store import Phase1Store


def _frame(record: dict) -> bytes:
    body = canonical_json(record).encode("utf-8")
    return struct.pack(">Q", len(body)) + body


class CompressedPayloadTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.path = Path(self.temp_dir.name) / "payload.lcr"

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def _records(self, count: int) -> list[dict]:
        return [
            {
                "occurrence_id": f"occ-{index:04d}",
                "import_id": "import-1",
                "row_ordinal": index,
                "fields": {
                    "name": {"presence": "value", "raw": f"Иван Иванов {index % 7}"},
                    "city": {"presence": "value", "raw": "Москва"},
                },
            }
            for index in range(count)
        ]

    def test_compressed_payload_round_trips_with_random_access(self) -> None:
        records = self._records(60)
        locations = []
        with LCRWriter(self.path, block_target=256) as writer:
            for record in records:
                locations.append(writer.append(record))

        offsets = [offset for offset, _ in locations]
        self.assertEqual(offsets, sorted(offsets))
        self.assertEqual(len(set(offsets)), len(records))

        frame_bytes = sum(length for _, length in locations)
        file_bytes = self.path.stat().st_size
        self.assertLess(
            file_bytes,
            frame_bytes // 2,
            "repetitive canonical records must compress well below their raw size",
        )

        with LCRReader(self.path) as reader:
            iterated = list(reader.iter_records())
            self.assertEqual(
                [offset for offset, _, _ in iterated],
                offsets,
                "iteration must yield logical offsets identical to append-time offsets",
            )
            self.assertEqual([r for _, _, r in iterated], records)
            for (offset, _), expected in zip(locations, records):
                _, actual = reader.read_at(offset)
                self.assertEqual(actual, expected)

    def test_empty_payload_round_trips(self) -> None:
        with LCRWriter(self.path) as writer:
            pass
        with LCRReader(self.path) as reader:
            self.assertEqual(list(reader.iter_records()), [])
            with self.assertRaises(IntegrityError):
                reader.read_at(0)

    def test_compressed_block_corruption_fails_closed(self) -> None:
        records = self._records(30)
        locations = []
        with LCRWriter(self.path, block_target=128) as writer:
            for record in records:
                locations.append(writer.append(record))

        data = bytearray(self.path.read_bytes())
        corrupt = bytearray(data)
        # Flip a byte inside the first compressed block body (after magic + header).
        corrupt[len(MAGIC2) + 8 + 3] ^= 0xFF
        self.path.write_bytes(corrupt)
        with LCRReader(self.path) as reader:
            with self.assertRaises(IntegrityError):
                reader.read_at(locations[0][0])

        truncated = data[: len(data) // 2]
        self.path.write_bytes(truncated)
        with self.assertRaises(IntegrityError):
            LCRReader(self.path)

        footer_broken = bytearray(data)
        footer_broken[-1] ^= 0x01
        self.path.write_bytes(footer_broken)
        with self.assertRaises(IntegrityError):
            LCRReader(self.path)

        self.path.write_bytes(data)
        with LCRReader(self.path) as reader:
            self.assertEqual([r for _, _, r in reader.iter_records()], records)

    def test_reader_detects_legacy_v1_payload(self) -> None:
        records = self._records(5)
        with self.path.open("wb") as handle:
            handle.write(MAGIC)
            for record in records:
                handle.write(_frame(record))
        offsets = []
        position = len(MAGIC)
        for record in records:
            offsets.append(position)
            position += len(_frame(record))
        with LCRReader(self.path) as reader:
            self.assertEqual([r for _, _, r in reader.iter_records()], records)
            for offset, expected in zip(offsets, records):
                _, actual = reader.read_at(offset)
                self.assertEqual(actual, expected)


class CompactIndexTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.store = Phase1Store(self.temp_dir.name)

    def tearDown(self) -> None:
        self.store.close()
        self.temp_dir.cleanup()

    def _current_generation_dir(self) -> Path:
        pointer = json.loads(
            (Path(self.temp_dir.name) / "CURRENT").read_text(encoding="utf-8")
        )
        return (
            Path(self.temp_dir.name) / "generations" / pointer["generation_id"]
        )

    def test_tokens_are_interned_and_search_is_unchanged(self) -> None:
        rows = ["name,city,note"]
        for index in range(200):
            rows.append(f"Иван Иванов {index % 10},Москва,повторяющийся текст")
        source = "\n".join(rows).encode("utf-8")
        imported = self.store.ingest(io.BytesIO(source), "people.csv")
        self.assertEqual(imported.records_count, 200)

        generation_dir = self._current_generation_dir()
        manifest = json.loads(
            (generation_dir / "manifest.json").read_text(encoding="utf-8")
        )
        self.assertEqual(manifest["index_format"], "sqlite-sidecar-v3")
        self.assertEqual(manifest["payload_format"], "lcr2-blocked-zlib")

        index_path = (
            Path(self.temp_dir.name)
            / manifest["segments"][0]["files"][1]["path"]
        )
        index = sqlite3.connect(index_path)
        try:
            dictionary_size = index.execute(
                "SELECT COUNT(*) FROM tokens"
            ).fetchone()[0]
            postings = index.execute("SELECT COUNT(*) FROM token").fetchone()[0]
        finally:
            index.close()
        self.assertGreater(dictionary_size, 0)
        self.assertLess(
            dictionary_size,
            postings,
            "repeated tokens must be interned once in the dictionary",
        )

        token_hits = self.store.search(
            QueryRequest(query="иванов", mode=SearchMode.TOKEN, limit=500)
        )
        self.assertEqual(len(token_hits.results), 200)
        prefix_hits = self.store.search(
            QueryRequest(query="иван", mode=SearchMode.PREFIX, limit=500)
        )
        self.assertEqual(len(prefix_hits.results), 200)
        auto_hits = self.store.search(QueryRequest(query="Москва", limit=500))
        self.assertEqual(len(auto_hits.results), 200)

    def test_new_segments_use_reduced_sqlite_sidecar_v3(self) -> None:
        first = self.store.ingest(
            io.BytesIO(b"name,city\nFirst,Moscow\n"),
            "first.csv",
        )
        second = self.store.ingest(
            io.BytesIO(b"name,city\nSecond,Moscow\n"),
            "second.csv",
        )

        generation_dir = self._current_generation_dir()
        manifest = json.loads(
            (generation_dir / "manifest.json").read_text(encoding="utf-8")
        )
        self.assertEqual(manifest["index_format"], "sqlite-sidecar-v3")

        index_paths = [
            Path(self.temp_dir.name) / item["path"]
            for segment in manifest["segments"]
            for item in segment["files"]
            if item["path"].endswith("/index.sqlite3")
        ]
        self.assertEqual(len(index_paths), 2)
        for index_path in index_paths:
            connection = sqlite3.connect(index_path)
            try:
                record_columns = {
                    str(row[1])
                    for row in connection.execute("PRAGMA table_info(records)")
                }
                record_indexes = [
                    str(row[1])
                    for row in connection.execute("PRAGMA index_list(records)")
                ]
                indexed_columns = {
                    str(column[2])
                    for index_name in record_indexes
                    for column in connection.execute(
                        f'PRAGMA index_info("{index_name}")'
                    )
                }
            finally:
                connection.close()
            self.assertNotIn("sequence", record_columns)
            self.assertNotIn("idx_records_order", record_indexes)
            self.assertNotIn("idx_records_import", record_indexes)
            self.assertNotIn("occurrence_id", indexed_columns)

        response = self.store.search(
            QueryRequest(query="Moscow", mode=SearchMode.TOKEN, limit=10)
        )
        self.assertEqual(
            [item.import_id for item in response.results],
            [first.import_id, second.import_id],
        )
        self.assertEqual(
            [item.row_ordinal for item in response.results],
            [0, 0],
        )

    def test_legacy_segment_manifest_is_not_reused_as_v3(self) -> None:
        self.assertFalse(
            self.store._can_reuse_segments(
                {
                    "storage_format": "segments-v1",
                    "index_format": "sqlite-sidecar-v2",
                    "payload_format": "lcr2-blocked-zlib",
                    "postings_format": "postings-v2-binary-lexicon-v1",
                }
            )
        )
        self.assertTrue(
            self.store._can_reuse_segments(
                {
                    "storage_format": "segments-v1",
                    "index_format": "sqlite-sidecar-v3",
                    "payload_format": "lcr2-blocked-zlib",
                    "postings_format": "postings-v2-binary-lexicon-v1",
                }
            )
        )

    def test_v1_generation_remains_readable(self) -> None:
        source = "name\nИван\n".encode("utf-8")
        self.store.ingest(io.BytesIO(source), "seed.csv")
        seed_manifest = json.loads(
            (self._current_generation_dir() / "manifest.json").read_text(encoding="utf-8")
        )

        legacy_dir = Path(self.temp_dir.name) / "generations" / "legacy-v1"
        legacy_dir.mkdir(parents=True)
        records = [
            {"fields": {"name": {"presence": "value", "raw": "Иван"}}},
            {"fields": {"name": {"presence": "value", "raw": "Пётр"}}},
        ]
        offsets = []
        with (legacy_dir / "payload.lcr").open("wb") as handle:
            handle.write(MAGIC)
            for record in records:
                offsets.append(handle.tell())
                handle.write(_frame(record))

        index = sqlite3.connect(legacy_dir / "index.sqlite3")
        index.executescript(
            """
            CREATE TABLE records(
                occ_key INTEGER PRIMARY KEY,
                occurrence_id TEXT NOT NULL UNIQUE,
                import_id TEXT NOT NULL,
                sequence INTEGER NOT NULL,
                row_ordinal INTEGER NOT NULL,
                schema_fp TEXT NOT NULL,
                canonical_record_id TEXT NOT NULL,
                payload_offset INTEGER NOT NULL,
                payload_length INTEGER NOT NULL
            ) WITHOUT ROWID;
            CREATE TABLE fields(
                field_id INTEGER PRIMARY KEY,
                field_name TEXT NOT NULL UNIQUE
            );
            CREATE TABLE exact(
                profile TEXT NOT NULL,
                field_id INTEGER NOT NULL,
                key TEXT NOT NULL,
                occ_key INTEGER NOT NULL,
                PRIMARY KEY(profile, field_id, key, occ_key)
            ) WITHOUT ROWID;
            CREATE TABLE token(
                field_id INTEGER NOT NULL,
                token TEXT NOT NULL,
                occ_key INTEGER NOT NULL,
                PRIMARY KEY(field_id, token, occ_key)
            ) WITHOUT ROWID;
            """
        )
        index.execute("INSERT INTO fields(field_id, field_name) VALUES (1, 'name')")
        for occ_key, (offset, record) in enumerate(zip(offsets, records), start=1):
            index.execute(
                """
                INSERT INTO records(
                    occ_key, occurrence_id, import_id, sequence, row_ordinal,
                    schema_fp, canonical_record_id, payload_offset, payload_length
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    occ_key,
                    f"legacy-occ-{occ_key}",
                    "legacy-import",
                    0,
                    occ_key - 1,
                    next(iter(seed_manifest["schemas"])),
                    f"legacy-canonical-{occ_key}",
                    offset,
                    len(_frame(record)),
                ),
            )
        index.execute("INSERT INTO token(field_id, token, occ_key) VALUES (1, 'иван', 1)")
        index.execute("INSERT INTO token(field_id, token, occ_key) VALUES (1, 'пётр', 2)")
        index.commit()
        index.close()

        artifacts = []
        for relative in ("payload.lcr", "index.sqlite3"):
            length, digest = sha256_file(legacy_dir / relative)
            artifacts.append({"path": relative, "byte_length": length, "sha256": digest})
        manifest = {
            "format": "lead-aggregator-generation-v1",
            "status": "READY",
            "generation_id": "legacy-v1",
            "parent_generation_id": None,
            "created_at": seed_manifest["created_at"],
            "row_count": len(records),
            "index_format": "sqlite-sidecar-v1",
            "normalizer_version": seed_manifest["normalizer_version"],
            "schemas": seed_manifest["schemas"],
            "imports": [],
            "files": artifacts,
        }
        (legacy_dir / "manifest.json").write_bytes(
            (canonical_json(manifest) + "\n").encode("utf-8")
        )

        with GenerationReader(legacy_dir) as reader:
            token_ids = reader._ids_for_clause(
                TextClause(terms=("иван",), fields=("name",))
            )
            self.assertEqual(token_ids, {1})
            prefix_ids = reader._ids_for_clause(
                PrefixClause(fields=("name",), prefix="пёт")
            )
            self.assertEqual(prefix_ids, {2})
            first = reader.read_at(offsets[0])
            self.assertEqual(first["fields"]["name"]["raw"], "Иван")
            self.assertEqual(
                [record for record in reader.iter_records()],
                records,
            )


if __name__ == "__main__":
    unittest.main()
