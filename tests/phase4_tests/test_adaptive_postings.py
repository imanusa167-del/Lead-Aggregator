from __future__ import annotations

import io
import sqlite3
import tempfile
import unittest
from pathlib import Path

from phase1.adaptive_postings import (
    ADAPTIVE_POSTINGS_FORMAT,
    AdaptivePostingsReader,
    BlockPackedCodec,
    DeltaUvarintCodec,
    EliasFanoCodec,
    RoaringCodec,
    build_adaptive_postings,
    choose_posting_codec,
    verify_adaptive_postings,
)
from phase1.errors import IntegrityError, StorageError
from phase1.postings import (
    BinaryCompressedPostingsReader,
)
from phase1.schema import SchemaDescriptor
from phase1.store import Phase1Store


class AdaptiveCodecRoundTripTests(unittest.TestCase):
    def test_each_codec_round_trips_its_wire_values(self) -> None:
        cases = (
            (DeltaUvarintCodec(), (1, 2, 7, 10000)),
            (BlockPackedCodec(), tuple(range(1, 513))),
            (
                RoaringCodec(),
                tuple(range(1, 5001)) + (65536, 65537, 131072),
            ),
            (EliasFanoCodec(), (1, 4, 9, 100, 1000, 10000)),
        )
        for codec, values in cases:
            encoded = codec.encode(values)
            self.assertEqual(codec.decode(encoded, len(values)), values)

    def test_cost_selection_is_exact_and_deterministic(self) -> None:
        values = tuple(range(1, 5001))
        first = choose_posting_codec(values)
        second = choose_posting_codec(values)
        self.assertEqual(first.codec_id, second.codec_id)
        self.assertEqual(first.encoded, second.encoded)
        self.assertEqual(first.sizes, second.sizes)
        self.assertEqual(
            len(first.encoded),
            min(first.sizes.values()),
        )

    def test_codec_corruption_fails_closed(self) -> None:
        codec = BlockPackedCodec()
        encoded = bytearray(codec.encode(tuple(range(1, 300))))
        encoded[-1] ^= 0x01
        with self.assertRaises(IntegrityError):
            codec.decode(bytes(encoded), 299)


class AdaptivePostingsBuildTests(unittest.TestCase):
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
                (1, 'dense'),
                (2, 'sparse'),
                (3, 'mосква');
            INSERT INTO token(field_id, token_id, occ_key) VALUES
                (1, 2, 7),
                (1, 2, 1000),
                (1, 2, 4999),
                (2, 3, 2),
                (2, 3, 7);
            """
        )
        connection.executemany(
            "INSERT INTO token(field_id, token_id, occ_key) VALUES (1, 1, ?)",
            ((value,) for value in range(1, 5001)),
        )
        connection.commit()
        connection.close()

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def test_build_reader_and_payload_oracle_are_equal(self) -> None:
        source = io.BytesIO(
            (
                "name,city\n"
                + "".join(
                    f"dense Москва\n" if number % 2 else "dense Сочи\n"
                    for number in range(1, 5001)
                )
            ).encode("utf-8")
        )
        with Phase1Store(self.root / "store") as store:
            store.ingest(source, "adaptive.csv")
            manifest = store.verify()["manifest"]
            segment = manifest["segments"][0]
            payload = self.root / "store" / segment["files"][0]["path"]
            index = self.root / "store" / segment["files"][1]["path"]
            schemas = {
                key: SchemaDescriptor.from_json(value)
                for key, value in manifest["schemas"].items()
            }
            postings = self.root / "adaptive.postings.bin"
            lexicon = self.root / "adaptive.lexicon.bin"
            result = build_adaptive_postings(
                index,
                payload,
                postings,
                lexicon,
                segment_id=segment["segment_id"],
                schemas=schemas,
            )
            self.assertEqual(result.proof["status"], "verified")
            self.assertEqual(
                result.proof["method"],
                "canonical-payload-adaptive-differential-v1",
            )
            self.assertEqual(
                result.proof["format"],
                ADAPTIVE_POSTINGS_FORMAT,
            )
            with AdaptivePostingsReader(
                postings,
                lexicon,
                expected_segment_id=segment["segment_id"],
            ) as reader:
                self.assertGreater(reader.entry_count, 0)
                self.assertEqual(
                    reader.codec_counts,
                    result.proof["codec_counts"],
                )
            self.assertEqual(
                verify_adaptive_postings(
                    index,
                    payload,
                    postings,
                    lexicon,
                    segment_id=segment["segment_id"],
                    schemas=schemas,
                ),
                result.proof,
            )

    def test_adaptive_and_legacy_v2_results_match(self) -> None:
        with Phase1Store(self.root / "store") as store:
            store.ingest(
                io.BytesIO(b"name,city\nalpha,moscow\nbeta,sochi\n"),
                "small.csv",
            )
            manifest = store.verify()["manifest"]
            segment = manifest["segments"][0]
            root = self.root / "store"
            payload = root / segment["files"][0]["path"]
            index = root / segment["files"][1]["path"]
            schemas = {
                key: SchemaDescriptor.from_json(value)
                for key, value in manifest["schemas"].items()
            }
            adaptive_postings = self.root / "adaptive.bin"
            adaptive_lexicon = self.root / "adaptive.lexicon.bin"
            build_adaptive_postings(
                index,
                payload,
                adaptive_postings,
                adaptive_lexicon,
                segment_id=segment["segment_id"],
                schemas=schemas,
            )
            legacy_postings = root / segment["files"][2]["path"]
            legacy_lexicon = root / segment["files"][3]["path"]
            with (
                AdaptivePostingsReader(
                    adaptive_postings,
                    adaptive_lexicon,
                    expected_segment_id=segment["segment_id"],
                ) as adaptive,
                BinaryCompressedPostingsReader(
                    legacy_postings,
                    legacy_lexicon,
                    expected_segment_id=segment["segment_id"],
                ) as legacy,
            ):
                self.assertEqual(
                    list(adaptive.iter_entries()),
                    list(legacy.iter_entries()),
                )

    def test_corrupt_body_is_not_reported_as_empty(self) -> None:
        with Phase1Store(self.root / "store") as store:
            store.ingest(io.BytesIO(b"name\nalpha\nbeta\n"), "small.csv")
            manifest = store.verify()["manifest"]
            segment = manifest["segments"][0]
            root = self.root / "store"
            payload = root / segment["files"][0]["path"]
            index = root / segment["files"][1]["path"]
            schemas = {
                key: SchemaDescriptor.from_json(value)
                for key, value in manifest["schemas"].items()
            }
            postings = self.root / "adaptive.bin"
            lexicon = self.root / "adaptive.lexicon.bin"
            build_adaptive_postings(
                index,
                payload,
                postings,
                lexicon,
                segment_id=segment["segment_id"],
                schemas=schemas,
            )
            corrupted = bytearray(postings.read_bytes())
            corrupted[0] ^= 0x01
            postings.write_bytes(bytes(corrupted))
            with self.assertRaises(IntegrityError):
                AdaptivePostingsReader(
                    postings,
                    lexicon,
                    expected_segment_id=segment["segment_id"],
                )

    def test_missing_source_posting_fails_independent_gate(self) -> None:
        with Phase1Store(self.root / "store") as store:
            store.ingest(io.BytesIO(b"name\nalpha\nbeta\n"), "small.csv")
            manifest = store.verify()["manifest"]
            segment = manifest["segments"][0]
            root = self.root / "store"
            payload = root / segment["files"][0]["path"]
            index = root / segment["files"][1]["path"]
            schemas = {
                key: SchemaDescriptor.from_json(value)
                for key, value in manifest["schemas"].items()
            }
            postings = self.root / "adaptive.bin"
            lexicon = self.root / "adaptive.lexicon.bin"
            connection = sqlite3.connect(index)
            token_id = connection.execute(
                "SELECT token_id FROM tokens WHERE token = 'alpha'"
            ).fetchone()[0]
            connection.execute(
                "INSERT INTO token(field_id, token_id, occ_key) VALUES (1, ?, 99)",
                (token_id,),
            )
            connection.commit()
            connection.close()
            # Build from the now-corrupted projection. The independent
            # canonical payload oracle must reject the extra occurrence.
            with self.assertRaises(StorageError) as raised:
                build_adaptive_postings(
                    index,
                    payload,
                    postings,
                    lexicon,
                    segment_id=segment["segment_id"],
                    schemas=schemas,
                )
            self.assertEqual(raised.exception.code, "postings_incomplete")
