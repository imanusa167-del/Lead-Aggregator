from __future__ import annotations

import hashlib
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from phase1.errors import IngestError, IntegrityError, StorageError
from phase1.ingest import build_staged_import
from phase1.lcr import LCRWriter
from phase1.schema import SchemaDescriptor
from phase1.schema_payload import (
    SCHEMA_PAYLOAD_FORMAT_ID,
    SchemaPayloadCodec,
    SchemaPayloadReader,
    SchemaPayloadWriter,
    SchemaShadowWriteConfig,
    schema_payload_differential_compare,
)


def _schema() -> SchemaDescriptor:
    return SchemaDescriptor.from_headers(
        ("name", "email", "email"),
        parser_profile="csv-rfc4180-v1",
        encoding="utf-8",
        delimiter=",",
    )


def _record(schema: SchemaDescriptor) -> dict[str, object]:
    fields = {
        schema.view.fields[0].name: {
            "presence": "value",
            "raw": "Иван",
            "display": "Иван",
        },
        schema.view.fields[1].name: {
            "presence": "literal_null",
            "raw": "null",
            "display": "null",
        },
        schema.view.fields[2].name: {
            "presence": "invalid",
            "raw": "opaque",
            "display": "opaque",
            "diagnostic": "invalid_email",
            "extra": {"source_byte": b"\x00\xff"},
        },
    }
    return {
        "occurrence_id": "occ-import-0",
        "canonical_record_id": "record-deadbeef",
        "import_id": "import-0",
        "row_ordinal": 0,
        "schema_fp": schema.schema_fp,
        "fields": fields,
        "provenance": {
            "source_member": "contacts.csv",
            "raw_bytes": b"\x00\xff",
            "nested": [None, True, 7],
        },
        "extra_top_level": {"kept": "exactly"},
    }


class SchemaPayloadCodecTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.schema = _schema()
        self.record = _record(self.schema)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def test_schema_aware_round_trip_preserves_fields_states_and_opaque_bytes(self) -> None:
        path = self.root / "payload.lcr4"
        artifact = SchemaPayloadCodec().write_segment(
            [self.record],
            path=path,
            schema=self.schema,
            manifest={"normalizer_version": "phase0-planner-v1"},
            block_target=128,
        )
        self.assertEqual(artifact.format_id, SCHEMA_PAYLOAD_FORMAT_ID)
        with SchemaPayloadReader(path) as reader:
            self.assertEqual(list(reader.iter_records()), [(0, self.record)])
            self.assertEqual(reader.read_at(0), self.record)
            self.assertEqual(
                reader.read_occurrence("occ-import-0"),
                self.record,
            )
            report = reader.verify()
        self.assertEqual(report["status"], "PASS")
        self.assertEqual(report["row_count"], 1)

    def test_differential_compare_matches_lcr2_canonical_rows(self) -> None:
        lcr2 = self.root / "payload.lcr"
        lcr4 = self.root / "payload.lcr4"
        json_record = {
            **self.record,
            "provenance": {
                "source_member": "contacts.csv",
                "nested": [None, True, 7],
            },
        }
        json_record["fields"] = {
            key: {
                name: value
                for name, value in field.items()
                if not isinstance(value, bytes)
                and name != "extra"
            }
            for key, field in self.record["fields"].items()
        }
        with LCRWriter(lcr2) as writer:
            writer.append(json_record)
        SchemaPayloadWriter(
            lcr4,
            schema=self.schema,
            block_target=128,
        ).write_records([json_record])
        result = schema_payload_differential_compare(lcr2, lcr4)
        self.assertEqual(result["status"], "PASS")
        self.assertEqual(result["rows"], 1)

    def test_truncation_and_corruption_fail_closed(self) -> None:
        path = self.root / "payload.lcr4"
        SchemaPayloadCodec().write_segment(
            [self.record, {**self.record, "row_ordinal": 1, "occurrence_id": "occ-1"}],
            path=path,
            schema=self.schema,
            block_target=128,
        )
        corrupted = bytearray(path.read_bytes())
        corrupted[-1] ^= 0x01
        path.write_bytes(bytes(corrupted))
        with self.assertRaises(IntegrityError):
            SchemaPayloadReader(path)

    def test_metadata_tampering_fails_closed(self) -> None:
        path = self.root / "payload.lcr4"
        SchemaPayloadCodec().write_segment(
            [self.record],
            path=path,
            schema=self.schema,
            manifest={"normalizer_version": "phase0-planner-v1"},
        )
        raw = path.read_bytes()
        self.assertIn(b"phase0-planner-v1", raw)
        path.write_bytes(raw.replace(b"phase0-planner-v1", b"phase0-planner-v2", 1))
        with self.assertRaises(IntegrityError) as raised:
            SchemaPayloadReader(path)
        self.assertEqual(raised.exception.code, "payload_checksum_mismatch")

    def test_large_integer_and_empty_import_cleanup_are_bounded(self) -> None:
        path = self.root / "large-int.lcr4"
        with self.assertRaises(IntegrityError) as raised:
            SchemaPayloadCodec().write_segment(
                [{**self.record, "large": 2**200}],
                path=path,
                schema=self.schema,
            )
        self.assertEqual(raised.exception.code, "payload_integer_limit")
        self.assertFalse(path.exists())

        source = self.root / "empty.csv"
        source.write_bytes(b"name,email\n")
        with self.assertRaises(IngestError):
            build_staged_import(
                source,
                source_digest=hashlib.sha256(source.read_bytes()).hexdigest(),
                source_bytes=source.stat().st_size,
                source_label="empty.csv",
                import_id="import-empty",
                staging_dir=self.root / "empty-staging",
            )
        staging = self.root / "empty-staging"
        self.assertFalse(any(staging.glob("*.lcr")))
        self.assertFalse(any(staging.glob("*.lcr3")))
        self.assertFalse(any(staging.glob("*.lcr4")))

    def test_shadow_config_requires_differential_check(self) -> None:
        with patch.dict(
            os.environ,
            {
                "LEAD_AGGREGATOR_LCR4_SHADOW_WRITE": "1",
                "LEAD_AGGREGATOR_LCR4_DIFFERENTIAL_CHECK": "0",
            },
            clear=False,
        ):
            with self.assertRaises(StorageError) as raised:
                SchemaShadowWriteConfig.from_environment()
        self.assertEqual(raised.exception.code, "schema_shadow_validation_disabled")

    def test_ingestion_runs_schema_shadow_and_removes_artifact(self) -> None:
        source = self.root / "contacts.csv"
        source_bytes = b"name,email\nIvan,ivan@example.test\n"
        source.write_bytes(source_bytes)
        staged = build_staged_import(
            source,
            source_digest=hashlib.sha256(source_bytes).hexdigest(),
            source_bytes=len(source_bytes),
            source_label="contacts.csv",
            import_id="import-schema-shadow",
            staging_dir=self.root / "staging",
        )
        self.assertIsNotNone(staged.schema_payload_shadow_report)
        self.assertEqual(staged.schema_payload_shadow_report["status"], "PASS")
        self.assertEqual(staged.schema_payload_shadow_report["rows"], 1)
        self.assertFalse(any((self.root / "staging").glob("*.lcr4")))


if __name__ == "__main__":
    unittest.main()
