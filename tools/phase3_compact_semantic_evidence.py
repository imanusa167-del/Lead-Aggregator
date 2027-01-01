from __future__ import annotations

import argparse
import io
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase0.contract import QueryRequest, SearchMode
from phase1.compact_oracle import verify_compact_index_semantics
from phase1.store import Phase1Store


def collect() -> dict[str, Any]:
    checks: dict[str, bool] = {}
    observed: dict[str, Any] = {}
    with tempfile.TemporaryDirectory(prefix="lead-aggregator-phase3-") as temporary:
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
                "semantic-oracle.csv",
            )
            manifest = store.verify()["manifest"]
            segment = manifest["segments"][0]
            proof = segment.get("semantic_completeness")
            checks["proof_present"] = (
                isinstance(proof, dict)
                and proof.get("status") == "verified"
                and proof.get("method")
                == "compact-payload-semantic-differential-v1"
            )
            payload_item = next(
                item for item in segment["files"]
                if item["path"].endswith("/payload.lcr")
            )
            index_item = next(
                item for item in segment["files"]
                if item["path"].endswith("/index.c4")
            )
            replayed = verify_compact_index_semantics(
                root / payload_item["path"],
                root / index_item["path"],
                schemas=manifest["schemas"],
                segment_id=segment["segment_id"],
                payload_sha256=payload_item["sha256"],
                payload_byte_length=payload_item["byte_length"],
                index_sha256=index_item["sha256"],
                index_byte_length=index_item["byte_length"],
            )
            checks["independent_replay"] = replayed == proof
            checks["query_semantics_unchanged"] = (
                store.search(
                    QueryRequest(
                        query="alex@example.test",
                        mode=SearchMode.EXACT,
                        fields=("email",),
                    )
                ).total
                == 2
                and store.search(
                    QueryRequest(
                        query="ал*",
                        mode=SearchMode.PREFIX,
                        fields=("name",),
                    )
                ).total
                == 1
            )
            checks["no_shadow_artifact_in_serving_root"] = not any(
                root.rglob("*.lcr3")
            )
            observed = {
                "rows": imported.records_count,
                "semantic_proof": proof,
                "index_format": manifest["index_format"],
                "files": [item["path"] for item in segment["files"]],
            }
    return {
        "schema_version": "slice2-compact-semantic-oracle-1",
        "phase": "slice2-compact-semantic-oracle",
        "status": "PASS" if all(checks.values()) else "FAIL",
        "checks": checks,
        "observed": observed,
        "serving_format": "COMPACT_SIDEcar_UNCHANGED",
        "promotion": "NO_GO",
        "certificate": "UNISSUED",
        "limitations": [
            "The oracle proves compact exact/token postings only for declared payload semantics.",
            "No adaptive posting codec or capacity certificate is issued here.",
            "R-RED, crash/power-loss and Windows native allocation gates remain open.",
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
