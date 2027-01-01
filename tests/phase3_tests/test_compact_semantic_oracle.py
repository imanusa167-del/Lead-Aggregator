from __future__ import annotations

import io
import json
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from phase0.contract import QueryRequest, SearchMode
from phase1.compact import CompactIndexReader
from phase1.compact_oracle import verify_compact_index_semantics
from phase1.errors import IntegrityError, StorageError
from phase1.store import Phase1Store


class CompactSemanticOracleTests(unittest.TestCase):
    def test_token_posting_after_first_oracle_batch_is_verified(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            source = io.BytesIO(
                (
                    "name\n"
                    + ("common\n" * 32769)
                    + "late_token\n"
                ).encode("utf-8")
            )
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                imported = store.ingest(source, "late-token.csv")
                self.assertEqual(imported.records_count, 32770)
                result = store.search(
                    QueryRequest(
                        query="late_token",
                        mode=SearchMode.TOKEN,
                        fields=("name",),
                    )
                )
                self.assertTrue(result.complete)
                self.assertEqual(
                    [item.row_ordinal for item in result.results],
                    [32769],
                )

    def test_ingest_runs_semantic_oracle_once_before_trusted_publication(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            from phase1 import compact_oracle

            with mock.patch(
                "phase1.compact_oracle.verify_compact_index_semantics",
                side_effect=AssertionError(
                    "production build must not replay the payload a second time"
                ),
            ):
                with Phase1Store(root, storage_format="segments-v2") as store:
                    store.ingest(
                        io.BytesIO(b"email,name\nalex@example.test,Alex Person\n"),
                        "people.csv",
                    )

    def test_new_compact_segments_publish_semantic_completeness_proof(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root, storage_format="segments-v2") as store:
                imported = store.ingest(
                    io.BytesIO(
                        (
                            "email,name,city,birth_year\n"
                            "alex@example.test,Алекс Тимур,Москва,1927\n"
                            "ivan@example.test,Иван,Сочи,1980\n"
                            "alex@example.test,Другой,Москва,1990\n"
                        ).encode("utf-8")
                    ),
                    "people.csv",
                )
                manifest = store.verify()["manifest"]
                segment = manifest["segments"][0]
                proof = segment["semantic_completeness"]
                self.assertEqual(proof["status"], "verified")
                self.assertEqual(
                    proof["method"],
                    "compact-payload-semantic-differential-v1",
                )
                self.assertEqual(proof["row_count"], imported.records_count)
                self.assertGreater(proof["exact_entry_count"], 0)
                self.assertGreater(proof["token_entry_count"], 0)

    def test_oracle_detects_a_missing_token_posting_before_publication(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root, storage_format="segments-v2") as store:
                store.ingest(
                    io.BytesIO(
                        b"email,name\nalex@example.test,Alex Person\n"
                    ),
                    "people.csv",
                )
                pointer = json.loads(
                    (root / "CURRENT").read_text(encoding="utf-8")
                )
                generation_dir = root / "generations" / pointer["generation_id"]
                manifest = json.loads(
                    (generation_dir / "manifest.json").read_text(encoding="utf-8")
                )
                segment = manifest["segments"][0]
                payload_path = root / segment["files"][0]["path"]
                index_path = root / segment["files"][1]["path"]
                index = CompactIndexReader(index_path)
                try:
                    row_count = index.row_count
                    field_names = tuple(index.field_names)
                finally:
                    index.close()

                # Rewrite a valid-looking payload with a row whose token set
                # differs, then ask the independent semantic seam to compare
                # it against the existing sidecar.
                from phase1.lcr import LCRWriter

                replacement = root / "replacement.lcr"
                with LCRWriter(replacement) as writer:
                    writer.append(
                        {
                            "occurrence_id": "occ-corrupt",
                            "canonical_record_id": "record-corrupt",
                            "import_id": manifest["imports"][0]["import_id"],
                            "row_ordinal": 0,
                            "schema_fp": manifest["imports"][0]["schema_fp"],
                            "fields": {
                                "email": {
                                    "presence": "value",
                                    "raw": "alex@example.test",
                                },
                                "name": {
                                    "presence": "value",
                                    "raw": "Different",
                                },
                            },
                        }
                    )
                schemas = {
                    key: store.manager.validated_manifest["schemas"][key]
                    for key in store.manager.validated_manifest["schemas"]
                }
                with self.assertRaises(StorageError) as raised:
                    verify_compact_index_semantics(
                        replacement,
                        index_path,
                        schemas=schemas,
                        segment_id=segment["segment_id"],
                    )
                self.assertEqual(raised.exception.code, "compact_index_incomplete")
                self.assertEqual(row_count, 1)
                self.assertIn("name", field_names)

                corrupt_index = root / "corrupt.c4"
                corrupt_index.write_bytes(index_path.read_bytes())
                data = bytearray(corrupt_index.read_bytes())
                data[len(data) // 2] ^= 0x01
                corrupt_index.write_bytes(data)
                with self.assertRaises(IntegrityError):
                    verify_compact_index_semantics(
                        payload_path,
                        corrupt_index,
                        schemas=schemas,
                        segment_id=segment["segment_id"],
                    )

    def test_proofless_historical_compact_segment_is_rebuilt_not_reused(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                self.assertFalse(
                    store._can_reuse_segments(
                        {
                            "storage_format": "segments-v2",
                            "index_format": "compact-sidecar-v2",
                            "payload_format": "lcr2-blocked-zlib",
                            "postings_format": None,
                            "segments": [
                                {
                                    "semantic_completeness": {
                                        "status": "not-present"
                                    }
                                }
                            ],
                        }
                    )
                )

    def test_prefix_and_exact_queries_remain_unchanged_after_oracle_gate(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                store.ingest(
                    io.BytesIO(
                        b"email,name\nalex@example.test,Alex Person\n"
                    ),
                    "people.csv",
                )
                exact = store.search(
                    QueryRequest(
                        query="alex@example.test",
                        mode=SearchMode.EXACT,
                        fields=("email",),
                    )
                )
                prefix = store.search(
                    QueryRequest(
                        query="ale*",
                        mode=SearchMode.PREFIX,
                        fields=("name",),
                    )
                )
                self.assertTrue(exact.complete)
                self.assertTrue(prefix.complete)
                self.assertEqual(len(exact.results), 1)
                self.assertEqual(len(prefix.results), 1)


if __name__ == "__main__":
    unittest.main()
