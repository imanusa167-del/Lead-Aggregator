from __future__ import annotations

import hashlib
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from phase1.errors import IntegrityError, StorageError
from phase1.postings import (
    build_postings,
    verify_postings_completeness,
    CompressedPostingsReader,
)


class CompressedPostingsTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.index = self.root / "index.sqlite3"
        connection = sqlite3.connect(self.index)
        connection.executescript(
            """
            CREATE TABLE fields(
                field_id INTEGER PRIMARY KEY,
                field_name TEXT NOT NULL UNIQUE
            );
            CREATE TABLE tokens(
                token_id INTEGER PRIMARY KEY,
                token TEXT NOT NULL UNIQUE
            );
            CREATE TABLE token(
                field_id INTEGER NOT NULL,
                token_id INTEGER NOT NULL,
                occ_key INTEGER NOT NULL,
                PRIMARY KEY(field_id, token_id, occ_key)
            ) WITHOUT ROWID;
            INSERT INTO fields(field_id, field_name) VALUES
                (1, 'name'),
                (2, 'city');
            INSERT INTO tokens(token_id, token) VALUES
                (1, 'иван'),
                (2, 'москва'),
                (3, 'иванова');
            INSERT INTO token(field_id, token_id, occ_key) VALUES
                (1, 1, 2),
                (1, 1, 7),
                (1, 2, 3),
                (1, 3, 9),
                (2, 2, 4);
            """
        )
        connection.commit()
        connection.close()
        self.postings = self.root / "postings.bin"
        self.lexicon = self.root / "postings.lexicon.json"

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def test_delta_postings_round_trip_and_prefix_lookup(self) -> None:
        result = build_postings(
            self.index,
            self.postings,
            self.lexicon,
            segment_id="segment-test",
        )
        self.assertEqual(result.entry_count, 4)
        self.assertEqual(result.posting_count, 5)
        with CompressedPostingsReader(
            self.postings,
            self.lexicon,
            expected_segment_id="segment-test",
        ) as reader:
            self.assertEqual(reader.postings_for(1, "иван"), (2, 7))
            self.assertEqual(reader.postings_for(2, "москва"), (4,))
            self.assertEqual(
                set(reader.tokens_with_prefix(1, "иван")),
                {"иван", "иванова"},
            )
            self.assertEqual(reader.postings_for(1, "missing"), ())
        proof = verify_postings_completeness(
            self.index,
            self.postings,
            self.lexicon,
            segment_id="segment-test",
        )
        self.assertEqual(proof["status"], "verified")
        self.assertEqual(proof["entry_count"], 4)
        self.assertEqual(proof["posting_count"], 5)

    def test_crc_corruption_fails_closed(self) -> None:
        build_postings(
            self.index,
            self.postings,
            self.lexicon,
            segment_id="segment-test",
        )
        lexicon = json.loads(self.lexicon.read_text(encoding="utf-8"))
        offset = int(lexicon["entries"][0]["offset"])
        corrupted = bytearray(self.postings.read_bytes())
        corrupted[offset] ^= 0x01
        self.postings.write_bytes(bytes(corrupted))
        lexicon["body_sha256"] = hashlib.sha256(
            self.postings.read_bytes()
        ).hexdigest()
        self.lexicon.write_text(
            json.dumps(lexicon),
            encoding="utf-8",
        )
        with CompressedPostingsReader(
            self.postings,
            self.lexicon,
            expected_segment_id="segment-test",
        ) as reader:
            with self.assertRaises(IntegrityError) as raised:
                reader.postings_for(
                    int(lexicon["entries"][0]["field_id"]),
                    str(lexicon["entries"][0]["token"]),
                )
        self.assertEqual(raised.exception.code, "postings_crc_mismatch")

    def test_missing_sqlite_posting_fails_completeness_gate(self) -> None:
        build_postings(
            self.index,
            self.postings,
            self.lexicon,
            segment_id="segment-test",
        )
        connection = sqlite3.connect(self.index)
        connection.execute(
            "INSERT INTO token(field_id, token_id, occ_key) VALUES (1, 2, 100)"
        )
        connection.commit()
        connection.close()
        with self.assertRaises(StorageError) as raised:
            verify_postings_completeness(
                self.index,
                self.postings,
                self.lexicon,
                segment_id="segment-test",
            )
        self.assertEqual(raised.exception.code, "postings_incomplete")
