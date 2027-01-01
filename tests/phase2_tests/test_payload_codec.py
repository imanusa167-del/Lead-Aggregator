from __future__ import annotations

import hashlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from phase1.errors import IntegrityError, StorageError
from phase1.lcr import LCRWriter
from phase1.payload_codec import (
    LCR3Codec,
    LCR3Reader,
    LCR3Writer,
    PayloadLimits,
    differential_compare,
)


def _records() -> list[dict]:
    return [
        {
            "occurrence_id": "occ-1",
            "canonical_record_id": "record-1",
            "import_id": "import-1",
            "row_ordinal": 0,
            "schema_fp": "schema-1",
            "fields": {
                "name": {"presence": "value", "raw": "Иван Иванов"},
                "empty": {"presence": "empty", "raw": ""},
                "explicit_null": {"presence": "null"},
                "literal_null": {"presence": "literal_null", "raw": "null"},
                "invalid": {
                    "presence": "invalid",
                    "raw": "opaque",
                    "diagnostic": "bad phone",
                },
            },
            "provenance": {
                "source_member_id": "member-1",
                "source_row_ordinal": 0,
            },
            "typed_probe": {
                "negative": -127,
                "large": 2**80,
                "negative_zero": -0.0,
                "binary": b"\x00\xff\x80",
            },
        },
        {
            "occurrence_id": "occ-2",
            "canonical_record_id": "record-2",
            "import_id": "import-1",
            "row_ordinal": 1,
            "schema_fp": "schema-1",
            "fields": {
                "name": {"presence": "value", "raw": "東京"},
            },
            "provenance": {
                "source_member_id": "member-1",
                "source_row_ordinal": 1,
            },
        },
    ]


class LCR3PayloadCodecTests(unittest.TestCase):
    def test_constructor_write_failure_is_typed_and_cleans_partial_artifact(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "payload.lcr3"
            with patch(
                "phase1.payload_codec.write_all",
                side_effect=StorageError("short_write", "injected"),
            ):
                with self.assertRaises(StorageError):
                    LCR3Writer(path)
            self.assertFalse(path.exists())

    def test_differential_check_cannot_be_disabled_inside_shadow_mode(self) -> None:
        with patch.dict(
            "os.environ",
            {
                "LEAD_AGGREGATOR_LCR3_SHADOW_WRITE": "1",
                "LEAD_AGGREGATOR_LCR3_DIFFERENTIAL_CHECK": "0",
            },
            clear=False,
        ):
            with self.assertRaises(StorageError) as raised:
                from phase1.payload_codec import ShadowWriteConfig

                ShadowWriteConfig.from_environment()
        self.assertEqual(raised.exception.code, "shadow_validation_disabled")

    def test_round_trip_preserves_state_provenance_binary_and_random_access(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "payload.lcr3"
            artifact = LCR3Codec().write_segment(
                _records(),
                path=path,
                manifest={
                    "schema_fps": ["schema-1"],
                    "normalizer_version": "phase0-planner-v1",
                },
                block_target=128,
            )

            self.assertEqual(artifact.format_id, "lcr3-shadow-zlib-v1")
            self.assertEqual(artifact.row_count, 2)
            self.assertGreaterEqual(artifact.block_count, 1)
            with LCR3Reader(path) as reader:
                self.assertEqual(list(reader.iter_records()), list(enumerate(_records())))
                self.assertEqual(reader.read_at(1), _records()[1])
                self.assertEqual(
                    reader.read_occurrence("occ-1"),
                    _records()[0],
                )
                report = reader.verify()
            self.assertEqual(report.status, "PASS")
            self.assertEqual(report.row_count, 2)
            self.assertEqual(report.metadata["schema_fps"], ["schema-1"])

    def test_lcr2_and_lcr3_decode_to_identical_canonical_rows(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            lcr2_path = root / "payload.lcr"
            lcr3_path = root / "payload.lcr3"
            json_records = [
                {
                    key: value
                    for key, value in record.items()
                    if key != "typed_probe"
                }
                for record in _records()
            ]
            with LCRWriter(lcr2_path) as writer:
                for record in json_records:
                    writer.append(record)
            LCR3Codec().write_segment(
                json_records,
                path=lcr3_path,
                block_target=128,
            )
            report = differential_compare(lcr2_path, lcr3_path)
            self.assertEqual(report["status"], "PASS")
            self.assertEqual(report["rows"], 2)
            self.assertEqual(len(report["canonical_digest"]), 64)

    def test_corruption_truncation_and_expansion_limit_fail_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "payload.lcr3"
            LCR3Codec().write_segment(
                [
                    {
                        "occurrence_id": f"occ-{index}",
                        "value": "repeat-" * 200,
                    }
                    for index in range(10)
                ],
                path=path,
                block_target=512,
            )

            with LCR3Reader(path) as reader:
                block = reader._blocks[0]  # format corruption probe, not serving API
                physical = int(block[1])
            corrupted = bytearray(path.read_bytes())
            corrupted[physical] ^= 0x01
            path.write_bytes(corrupted)
            with self.assertRaises(IntegrityError) as corruption:
                with LCR3Reader(path) as reader:
                    reader.verify()
            self.assertEqual(corruption.exception.code, "payload_checksum_mismatch")

            original = bytes(corrupted)
            path.write_bytes(original[:-7])
            with self.assertRaises(IntegrityError):
                LCR3Reader(path)

            path.write_bytes(
                LCR3Codec().write_segment(
                    [{"occurrence_id": "occ", "value": "x" * 2000}],
                    path=path,
                ).path.read_bytes()
            )
            with LCR3Reader(
                path,
                limits=PayloadLimits(max_expansion_ratio=1),
            ) as reader:
                with self.assertRaises(IntegrityError) as expansion:
                    reader.verify()
            self.assertEqual(expansion.exception.code, "payload_expansion_limit")


class ShadowIngestionTests(unittest.TestCase):
    def test_staged_import_runs_lcr3_differential_gate_and_removes_shadow_artifact(
        self,
    ) -> None:
        from phase1.ingest import build_staged_import

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "contacts.csv"
            source_bytes = b"name,email\nIvan,ivan@example.test\n"
            source.write_bytes(source_bytes)
            staging = root / "staging"
            staged = build_staged_import(
                source,
                source_digest=hashlib.sha256(source_bytes).hexdigest(),
                source_bytes=len(source_bytes),
                source_label="contacts.csv",
                import_id="import-shadow",
                staging_dir=staging,
            )
            self.assertIsNotNone(staged.payload_shadow_report)
            self.assertEqual(staged.payload_shadow_report["status"], "PASS")
            self.assertEqual(staged.payload_shadow_report["rows"], 1)
            self.assertFalse(any(staging.glob("*.lcr3")))

    def test_shadow_lane_can_be_disabled_without_changing_lcr2_staging(self) -> None:
        from phase1.ingest import build_staged_import
        from unittest.mock import patch

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "contacts.csv"
            source_bytes = b"name,email\nIvan,ivan@example.test\n"
            source.write_bytes(source_bytes)
            with patch.dict(
                "os.environ",
                {
                    "LEAD_AGGREGATOR_LCR3_SHADOW_WRITE": "0",
                },
                clear=False,
            ):
                staged = build_staged_import(
                    source,
                    source_digest=hashlib.sha256(source_bytes).hexdigest(),
                    source_bytes=len(source_bytes),
                    source_label="contacts.csv",
                    import_id="import-no-shadow",
                    staging_dir=root / "staging",
                )
            self.assertIsNone(staged.payload_shadow_report)
            self.assertTrue(staged.payload_path.is_file())


if __name__ == "__main__":
    unittest.main()
