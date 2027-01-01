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

from phase1.errors import IntegrityError
from phase1.lcr import LCRWriter
from phase1.payload_codec import (
    LCR3Codec,
    LCR3Reader,
    PayloadLimits,
    differential_compare,
)


def _records() -> list[dict[str, Any]]:
    return [
        {
            "occurrence_id": f"occ-{index}",
            "canonical_record_id": f"record-{index}",
            "import_id": "import-phase2",
            "row_ordinal": index,
            "schema_fp": "schema-phase2",
            "fields": {
                "name": {
                    "presence": "value",
                    "raw": f"Иван Иванов {index % 5}",
                },
                "city": {
                    "presence": "value",
                    "raw": "Москва" if index % 2 else "東京",
                },
                "empty": {"presence": "empty", "raw": ""},
                "null": {"presence": "null"},
                "literal_null": {
                    "presence": "literal_null",
                    "raw": "null",
                },
            },
            "provenance": {
                "source_member_id": "member-phase2",
                "source_row_ordinal": index,
            },
        }
        for index in range(32)
    ]


def collect() -> dict[str, Any]:
    checks: dict[str, bool] = {}
    observed: dict[str, Any] = {}
    with tempfile.TemporaryDirectory(prefix="lead-aggregator-phase2-") as temporary:
        root = Path(temporary)
        records = _records()
        lcr2_path = root / "payload.lcr"
        lcr3_path = root / "payload.lcr3"
        with LCRWriter(lcr2_path) as writer:
            for record in records:
                writer.append(record)
        artifact = LCR3Codec().write_segment(
            records,
            path=lcr3_path,
            manifest={
                "schema_fps": ["schema-phase2"],
                "normalizer_version": "phase0-planner-v1",
            },
            block_target=512,
        )
        differential = differential_compare(lcr2_path, lcr3_path)
        checks["lcr2_lcr3_differential"] = (
            differential["status"] == "PASS"
            and differential["rows"] == len(records)
        )

        with LCR3Reader(lcr3_path) as reader:
            round_trip = list(reader.iter_records())
            verified = reader.verify()
        checks["canonical_round_trip"] = (
            [record for _, record in round_trip] == records
            and verified.status == "PASS"
            and verified.row_count == len(records)
        )
        checks["random_access"] = (
            LCR3Codec().read_occurrence(lcr3_path, "occ-17")["row_ordinal"] == 17
        )

        corrupt_path = root / "corrupt.lcr3"
        corrupt_path.write_bytes(lcr3_path.read_bytes())
        with LCR3Reader(corrupt_path) as reader:
            physical = int(reader._blocks[0][1])
        corrupted = bytearray(corrupt_path.read_bytes())
        corrupted[physical] ^= 0x01
        corrupt_path.write_bytes(corrupted)
        actual_error = None
        try:
            with LCR3Reader(corrupt_path) as reader:
                reader.verify()
        except IntegrityError as exc:
            actual_error = exc.code
        checks["corruption_fails_closed"] = actual_error == "payload_checksum_mismatch"

        with LCR3Reader(lcr3_path, limits=PayloadLimits(max_expansion_ratio=1)) as reader:
            actual_limit_error = None
            try:
                reader.verify()
            except IntegrityError as exc:
                actual_limit_error = exc.code
        checks["expansion_limit_fails_closed"] = (
            actual_limit_error == "payload_expansion_limit"
        )
        observed = {
            "rows": len(records),
            "blocks": artifact.block_count,
            "lcr2_bytes": lcr2_path.stat().st_size,
            "lcr3_bytes": lcr3_path.stat().st_size,
            "lcr3_sha256": artifact.sha256,
            "differential_digest": differential["canonical_digest"],
        }
    return {
        "schema_version": "slice1-lcr3-shadow-1",
        "phase": "slice1-lcr3-shadow",
        "status": "PASS" if all(checks.values()) else "FAIL",
        "checks": checks,
        "observed": observed,
        "publication": "DISABLED",
        "serving_format": "LCR2_UNCHANGED",
        "promotion": "NO_GO",
        "certificate": "UNISSUED",
        "limitations": [
            "The candidate currently uses independently framed zlib blocks.",
            "LCR3 is not in generation manifests or CURRENT.",
            "No capacity or latency certificate is issued by this evidence.",
            "R-RED, Windows native allocation and crash/power-loss gates remain open.",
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
