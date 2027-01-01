from __future__ import annotations

import argparse
import hashlib
import io
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase0.contract import QueryRequest, SearchMode
from phase1.errors import IntegrityError
from phase1.ingest import build_staged_import
from phase1.lcr import LCRWriter
from phase1.schema import SchemaDescriptor
from phase1.schema_payload import (
    SCHEMA_PAYLOAD_FORMAT_ID,
    SCHEMA_PAYLOAD_BLOCK_HEADER_BYTES,
    SCHEMA_PAYLOAD_BLOCK_MAGIC,
    SchemaPayloadCodec,
    SchemaPayloadReader,
    SchemaPayloadWriter,
    schema_payload_differential_compare,
)
from phase1.store import Phase1Store


def _schema() -> SchemaDescriptor:
    return SchemaDescriptor.from_headers(
        ("name", "email", "email", "city", "phone", "notes"),
        parser_profile="csv-rfc4180-v1",
        encoding="utf-8",
        delimiter=",",
    )


def _record(
    schema: SchemaDescriptor,
    *,
    row_ordinal: int,
    occurrence_id: str,
    json_safe: bool = False,
) -> dict[str, Any]:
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
        },
        schema.view.fields[3].name: {
            "presence": "empty",
            "raw": "",
            "display": "",
        },
        schema.view.fields[4].name: {
            "presence": "null",
        },
    }
    provenance: dict[str, Any] = {
        "source_member": "contacts.csv",
        "nested": [None, True, 7],
    }
    if not json_safe:
        fields[schema.view.fields[2].name]["opaque"] = b"\x00\xff"
        provenance["raw_bytes"] = b"\x00\xff"
    return {
        "occurrence_id": occurrence_id,
        "canonical_record_id": f"record-{row_ordinal:032x}",
        "import_id": "import-evidence",
        "row_ordinal": row_ordinal,
        "schema_fp": schema.schema_fp,
        "fields": fields,
        "provenance": provenance,
        "extra_top_level": {"kept": "exactly"},
    }


def _corruption_fails_closed(
    path: Path,
    schema: SchemaDescriptor,
) -> bool:
    SchemaPayloadCodec().write_segment(
        [_record(schema, row_ordinal=0, occurrence_id="occ-0")],
        path=path,
        schema=schema,
        block_target=128,
    )
    raw = bytearray(path.read_bytes())
    block_offset = raw.find(SCHEMA_PAYLOAD_BLOCK_MAGIC)
    if block_offset < 0:
        return False
    payload_offset = block_offset + SCHEMA_PAYLOAD_BLOCK_HEADER_BYTES
    raw[payload_offset] ^= 0x01
    path.write_bytes(bytes(raw))
    try:
        with SchemaPayloadReader(path) as reader:
            reader.verify()
    except IntegrityError:
        return True
    return False


def collect() -> dict[str, Any]:
    checks: dict[str, bool] = {
        "schema_aware_round_trip": False,
        "presence_and_duplicate_header_preservation": False,
        "opaque_bytes_round_trip": False,
        "lcr2_differential": False,
        "corruption_fails_closed": False,
        "decoder_limits_fail_closed": False,
        "ingestion_shadow_gate": False,
        "serving_format_unchanged": False,
        "no_shadow_artifact_in_serving_root": False,
    }
    observed: dict[str, Any] = {}
    with tempfile.TemporaryDirectory(prefix="lead-aggregator-phase5-") as temporary:
        root = Path(temporary)
        schema = _schema()
        candidate = root / "schema-aware.lcr4"
        records = [
            _record(schema, row_ordinal=0, occurrence_id="occ-0"),
            _record(schema, row_ordinal=1, occurrence_id="occ-1"),
        ]
        artifact = SchemaPayloadCodec().write_segment(
            records,
            path=candidate,
            schema=schema,
            manifest={"normalizer_version": "phase0-planner-v1"},
            block_target=128,
        )
        with SchemaPayloadReader(candidate) as reader:
            decoded = list(reader.iter_records())
            report = reader.verify()
        checks["schema_aware_round_trip"] = (
            [record for _, record in decoded] == records
            and report["status"] == "PASS"
            and artifact.format_id == SCHEMA_PAYLOAD_FORMAT_ID
        )
        checks["presence_and_duplicate_header_preservation"] = (
            schema.view.fields[1].name == "email"
            and schema.view.fields[2].name == "email #2"
            and schema.view.fields[0].name in decoded[0][1]["fields"]
            and decoded[0][1]["fields"][schema.view.fields[1].name]["presence"]
            == "literal_null"
            and decoded[0][1]["fields"][schema.view.fields[2].name]["presence"]
            == "invalid"
            and decoded[0][1]["fields"][schema.view.fields[3].name]["presence"]
            == "empty"
            and decoded[0][1]["fields"][schema.view.fields[4].name]["presence"]
            == "null"
            and schema.view.fields[5].name not in decoded[0][1]["fields"]
        )
        checks["opaque_bytes_round_trip"] = (
            decoded[0][1]["provenance"]["raw_bytes"] == b"\x00\xff"
            and decoded[0][1]["fields"][schema.view.fields[2].name]["opaque"]
            == b"\x00\xff"
        )

        lcr2 = root / "canonical.lcr"
        lcr4 = root / "canonical.lcr4"
        json_record = _record(
            schema,
            row_ordinal=0,
            occurrence_id="occ-json",
            json_safe=True,
        )
        with LCRWriter(lcr2) as writer:
            writer.append(json_record)
        SchemaPayloadWriter(
            lcr4,
            schema=schema,
            block_target=128,
        ).write_records([json_record])
        checks["lcr2_differential"] = (
            schema_payload_differential_compare(lcr2, lcr4)["status"] == "PASS"
        )

        checks["corruption_fails_closed"] = _corruption_fails_closed(
            root / "corrupt.lcr4",
            schema,
        )
        try:
            SchemaPayloadReader(
                candidate,
                max_decoded_block_bytes=1,
            )
        except IntegrityError:
            checks["decoder_limits_fail_closed"] = True

        source = root / "contacts.csv"
        source_bytes = b"name,email\nIvan,ivan@example.test\n"
        source.write_bytes(source_bytes)
        staged = build_staged_import(
            source,
            source_digest=hashlib.sha256(source_bytes).hexdigest(),
            source_bytes=len(source_bytes),
            source_label="contacts.csv",
            import_id="import-evidence",
            staging_dir=root / "staging",
        )
        checks["ingestion_shadow_gate"] = (
            staged.schema_payload_shadow_report is not None
            and staged.schema_payload_shadow_report.get("status") == "PASS"
            and staged.schema_payload_shadow_report.get("rows") == 1
            and not any((root / "staging").glob("*.lcr4"))
        )

        serving_root = root / "serving"
        with Phase1Store(serving_root, storage_format="segments-v2") as store:
            imported = store.ingest(
                io.BytesIO(b"name,email\nIvan,ivan@example.test\n"),
                "serving.csv",
            )
            manifest = store.verify()["manifest"]
            result = store.search(
                QueryRequest(
                    query="ivan@example.test",
                    mode=SearchMode.EXACT,
                    fields=("email",),
                    limit=10,
                )
            )
            checks["serving_format_unchanged"] = (
                imported.records_count == 1
                and manifest["storage_format"] == "segments-v2"
                and manifest["payload_format"] in {
                    "lcr2-blocked-zlib",
                    "lcrb-blocked-brotli",
                    "lcrx-columnar-brotli",
                    "lcr-mixed-v1",
                }
                and result.total == 1
                and all(
                    not item["path"].endswith("/payload.lcr4")
                    for item in manifest["files"]
                )
            )
        checks["no_shadow_artifact_in_serving_root"] = not any(
            path.suffix == ".lcr4"
            for path in serving_root.rglob("*")
        )
        observed = {
            "schema_fp": schema.schema_fp,
            "schema_fields": [field.name for field in schema.view.fields],
            "rows": len(records),
            "candidate_bytes": candidate.stat().st_size,
            "candidate_report": report,
            "format": SCHEMA_PAYLOAD_FORMAT_ID,
        }
    return {
        "schema_version": "slice4-schema-aware-payload-1",
        "phase": "slice4-schema-aware-payload",
        "status": "PASS" if all(checks.values()) else "FAIL",
        "checks": checks,
        "observed": observed,
        "serving_format": "LOSSLESS_BLOCKED_CURRENT",
        "candidate_format": SCHEMA_PAYLOAD_FORMAT_ID,
        "promotion": "NO_GO",
        "certificate": "UNISSUED",
        "limitations": [
            "The schema-aware payload is shadow-only; CURRENT and serving readers remain on LCR2.",
            "This slice proves canonical differential equality and bounded decoding, not a capacity certificate.",
            "R-RED, Windows native allocation, latency confidence intervals, crash/power-loss and migration gates remain open.",
        ],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    parser.add_argument("--pretty", action="store_true")
    args = parser.parse_args()
    value = collect()
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        json.dumps(
            value,
            ensure_ascii=False,
            indent=2 if args.pretty else None,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    print(json.dumps({"status": value["status"], "output": str(output)}))
    return 0 if value["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
