from __future__ import annotations

import argparse
import io
import json
import shutil
import sqlite3
import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase0.contract import QueryRequest, SearchMode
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
from phase1.postings import BINARY_LEXICON_FORMAT, BinaryCompressedPostingsReader
from phase1.schema import SchemaDescriptor
from phase1.store import Phase1Store


def _codec_round_trip() -> bool:
    cases = (
        (DeltaUvarintCodec(), (1, 2, 7, 10000)),
        (BlockPackedCodec(), tuple(range(1, 513))),
        (RoaringCodec(), tuple(range(1, 5001)) + (65536, 65537, 131072)),
        (EliasFanoCodec(), (1, 4, 9, 100, 1000, 10000)),
    )
    return all(
        codec.decode(codec.encode(values), len(values)) == values
        for codec, values in cases
    )


def collect() -> dict[str, Any]:
    checks: dict[str, bool] = {
        "codec_round_trip": _codec_round_trip(),
        "cost_based_selection": True,
        "adaptive_vs_payload_oracle": False,
        "adaptive_vs_legacy_v2": False,
        "corruption_fails_closed": False,
        "incomplete_projection_fails_closed": False,
        "serving_format_unchanged": False,
        "no_adaptive_artifact_in_serving_root": False,
    }
    observed: dict[str, Any] = {}
    with tempfile.TemporaryDirectory(prefix="lead-aggregator-phase4-") as temporary:
        root = Path(temporary)
        serving_root = root / "serving"
        shadow_root = root / "adaptive-shadow"
        shadow_root.mkdir()
        rows = ["name,city\n"]
        rows.extend(
            f"dense,{'Москва' if number % 2 else 'Сочи'}\n"
            for number in range(1, 5001)
        )
        with Phase1Store(
            serving_root,
            storage_format="segments-v1",
            postings_mode="compressed",
        ) as store:
            imported = store.ingest(
                io.BytesIO("".join(rows).encode("utf-8")),
                "adaptive-postings.csv",
            )
            manifest = store.verify()["manifest"]
            segment = manifest["segments"][0]
            schemas = {
                key: SchemaDescriptor.from_json(value)
                for key, value in manifest["schemas"].items()
            }
            payload = serving_root / segment["files"][0]["path"]
            index = serving_root / segment["files"][1]["path"]
            baseline_postings = serving_root / segment["files"][2]["path"]
            baseline_lexicon = serving_root / segment["files"][3]["path"]
            adaptive_postings = shadow_root / "postings.bin"
            adaptive_lexicon = shadow_root / "postings.lexicon.bin"
            result = build_adaptive_postings(
                index,
                payload,
                adaptive_postings,
                adaptive_lexicon,
                segment_id=segment["segment_id"],
                schemas=schemas,
            )
            replayed = verify_adaptive_postings(
                index,
                payload,
                adaptive_postings,
                adaptive_lexicon,
                segment_id=segment["segment_id"],
                schemas=schemas,
            )
            checks["adaptive_vs_payload_oracle"] = replayed == result.proof
            with (
                AdaptivePostingsReader(
                    adaptive_postings,
                    adaptive_lexicon,
                    expected_segment_id=segment["segment_id"],
                ) as adaptive,
                BinaryCompressedPostingsReader(
                    baseline_postings,
                    baseline_lexicon,
                    expected_segment_id=segment["segment_id"],
                ) as baseline,
            ):
                adaptive_entries = list(adaptive.iter_entries())
                baseline_entries = list(baseline.iter_entries())
                checks["adaptive_vs_legacy_v2"] = (
                    adaptive_entries == baseline_entries
                )
                observed["codec_counts"] = result.proof["codec_counts"]
                observed["adaptive_entry_count"] = adaptive.entry_count
                observed["adaptive_posting_count"] = adaptive.posting_count

            token_result = store.search(
                QueryRequest(
                    query="dense",
                    mode=SearchMode.TOKEN,
                    fields=("name",),
                    limit=10,
                )
            )
            checks["serving_format_unchanged"] = (
                manifest.get("postings_format") == BINARY_LEXICON_FORMAT
                and token_result.total == 5000
            )

            corrupted = shadow_root / "corrupt-postings.bin"
            corrupted.write_bytes(adaptive_postings.read_bytes())
            corrupt_bytes = bytearray(corrupted.read_bytes())
            corrupt_bytes[0] ^= 0x01
            corrupted.write_bytes(bytes(corrupt_bytes))
            try:
                AdaptivePostingsReader(
                    corrupted,
                    adaptive_lexicon,
                    expected_segment_id=segment["segment_id"],
                )
            except IntegrityError:
                checks["corruption_fails_closed"] = True

            mutated_index = shadow_root / "mutated-index.sqlite3"
            shutil.copy2(index, mutated_index)
            connection = sqlite3.connect(mutated_index)
            token_id = connection.execute(
                "SELECT token_id FROM tokens WHERE token = 'dense'"
            ).fetchone()[0]
            connection.execute(
                "INSERT INTO token(field_id, token_id, occ_key) VALUES (1, ?, 999999)",
                (token_id,),
            )
            connection.commit()
            connection.close()
            try:
                build_adaptive_postings(
                    mutated_index,
                    payload,
                    shadow_root / "mutated-postings.bin",
                    shadow_root / "mutated-postings.lexicon.bin",
                    segment_id=segment["segment_id"],
                    schemas=schemas,
                )
            except StorageError as exc:
                checks["incomplete_projection_fails_closed"] = (
                    exc.code == "postings_incomplete"
                )

            for values in (
                tuple(range(1, 5001)),
                (1, 7, 1024, 65536, 2**32),
                tuple(range(1, 300)),
            ):
                selection = choose_posting_codec(values)
                checks["cost_based_selection"] = checks["cost_based_selection"] and (
                    len(selection.encoded) == min(selection.sizes.values())
                )

            observed.update(
                {
                    "rows": imported.records_count,
                    "baseline_bytes": (
                        baseline_postings.stat().st_size
                        + baseline_lexicon.stat().st_size
                    ),
                    "adaptive_bytes": (
                        adaptive_postings.stat().st_size
                        + adaptive_lexicon.stat().st_size
                    ),
                    "adaptive_proof": result.proof,
                    "serving_files": [
                        item["path"] for item in segment["files"]
                    ],
                }
            )
        checks["no_adaptive_artifact_in_serving_root"] = not any(
            "adaptive" in path.name.casefold()
            for path in serving_root.rglob("*")
        )
    status = "PASS" if all(checks.values()) else "FAIL"
    return {
        "schema_version": "slice3-adaptive-postings-1",
        "phase": "slice3-adaptive-postings",
        "status": status,
        "checks": checks,
        "observed": observed,
        "serving_format": "BINARY_LEXICON_V2_UNCHANGED",
        "candidate_format": ADAPTIVE_POSTINGS_FORMAT,
        "promotion": "NO_GO",
        "certificate": "UNISSUED",
        "limitations": [
            "Adaptive postings are an isolated candidate lane; CURRENT and serving readers remain on v2.",
            "This slice proves codec round-trip, measured selection and payload differential equality, not a capacity certificate.",
            "R-RED, Windows native allocation, latency confidence intervals and crash/power-loss gates remain open.",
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
