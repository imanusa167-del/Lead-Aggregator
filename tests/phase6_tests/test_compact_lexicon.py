from __future__ import annotations

import json
import tempfile
import unittest
import zlib
from pathlib import Path

from phase1.errors import IntegrityError
from phase1.postings import (
    BinaryPostingsLexiconReader,
    build_binary_lexicon,
)


class CompactLexiconTests(unittest.TestCase):
    def test_binary_lexicon_round_trip_and_prefix_range(self) -> None:
        entries = [
            {
                "field_id": 1,
                "token": "alex",
                "offset": 0,
                "byte_length": 1,
                "count": 1,
                "crc32": f"{zlib.crc32(b'\x01') & 0xFFFFFFFF:08x}",
            },
            {
                "field_id": 1,
                "token": "alexandr",
                "offset": 1,
                "byte_length": 2,
                "count": 2,
                "crc32": f"{zlib.crc32(b'\x02\x01') & 0xFFFFFFFF:08x}",
            },
            {
                "field_id": 1,
                "token": "алекс",
                "offset": 3,
                "byte_length": 1,
                "count": 1,
                "crc32": f"{zlib.crc32(b'\x03') & 0xFFFFFFFF:08x}",
            },
            {
                "field_id": 2,
                "token": "alex",
                "offset": 4,
                "byte_length": 1,
                "count": 1,
                "crc32": f"{zlib.crc32(b'\x04') & 0xFFFFFFFF:08x}",
            },
        ]
        postings = b"\x01\x02\x01\x03\x04"
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "postings.lexicon.bin"
            built = build_binary_lexicon(
                entries,
                path,
                segment_id="segment-test",
                body_sha256="0" * 64,
                body_byte_length=len(postings),
            )
            self.assertLess(
                path.stat().st_size,
                len(json.dumps({"entries": entries}, ensure_ascii=False)),
            )
            self.assertEqual(built["entry_count"], 4)

            with BinaryPostingsLexiconReader(
                path,
                expected_segment_id="segment-test",
            ) as reader:
                self.assertEqual(reader.body_sha256, "0" * 64)
                self.assertEqual(reader.body_byte_length, len(postings))
                self.assertEqual(reader.entry(1, "alex")["count"], 1)
                self.assertEqual(
                    [token for token in reader.tokens_with_prefix(1, "alex")],
                    ["alex", "alexandr"],
                )
                self.assertEqual(
                    [token for token in reader.tokens_with_prefix(1, "ал")],
                    ["алекс"],
                )

    def test_binary_lexicon_tampering_fails_closed(self) -> None:
        entries = [
            {
                "field_id": 1,
                "token": "alex",
                "offset": 0,
                "byte_length": 1,
                "count": 1,
                "crc32": f"{zlib.crc32(b'\x01') & 0xFFFFFFFF:08x}",
            }
        ]
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "postings.lexicon.bin"
            build_binary_lexicon(
                entries,
                path,
                segment_id="segment-test",
                body_sha256="0" * 64,
                body_byte_length=1,
            )
            data = bytearray(path.read_bytes())
            data[len(data) // 2] ^= 1
            path.write_bytes(data)
            with self.assertRaises(IntegrityError):
                BinaryPostingsLexiconReader(
                    path,
                    expected_segment_id="segment-test",
                )


class CompactLexiconIntegrationTests(unittest.TestCase):
    def test_new_segments_use_binary_lexicon_and_search_is_unchanged(self) -> None:
        import io

        from phase0.contract import QueryRequest, SearchMode
        from phase1.store import Phase1Store

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root) as store:
                store.ingest(
                    io.BytesIO(
                        "email,name,city\n"
                        "alex@example.test,Алекс,Москва\n"
                        "ivan@example.test,Иван,Сочи\n".encode("utf-8")
                    ),
                    "people.csv",
                )
                manifest = store.verify()["manifest"]
                segment = manifest["segments"][0]
                names = {
                    item["path"].rsplit("/", 1)[-1]
                    for item in segment["files"]
                }
                self.assertIn("postings.lexicon.bin", names)
                self.assertNotIn("postings.lexicon.json", names)
                self.assertEqual(
                    manifest["postings_format"],
                    "postings-v2-binary-lexicon-v1",
                )
                self.assertEqual(
                    segment["postings_completeness"]["method"],
                    "canonical-payload-differential-v1",
                )

                exact = store.search(
                    QueryRequest(
                        query="alex@example.test",
                        mode=SearchMode.EXACT,
                        fields=("email",),
                    )
                )
                self.assertEqual(len(exact.results), 1)
                token = store.search(
                    QueryRequest(
                        query="алекс",
                        mode=SearchMode.TOKEN,
                        fields=("name",),
                    )
                )
                self.assertEqual(len(token.results), 1)
                prefix = store.search(
                    QueryRequest(
                        query="алекс*",
                        mode=SearchMode.PREFIX,
                        fields=("name",),
                    )
                )
                self.assertEqual(len(prefix.results), 1)
