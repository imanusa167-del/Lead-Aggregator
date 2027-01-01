from __future__ import annotations

import argparse
import importlib.util
import io
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase0.contract import QueryRequest, SearchMode
from phase1.derived_lane import (
    compare_derived_oracle,
    export_derived_bundle,
    verify_derived_bundle,
)
from phase1.errors import IntegrityError, StorageError
from phase1.store import Phase1Store


def _queries() -> tuple[QueryRequest, ...]:
    return (
        QueryRequest(
            query="alex@example.test",
            mode=SearchMode.EXACT,
            fields=("email",),
            limit=500,
        ),
        QueryRequest(
            query="алекс",
            mode=SearchMode.TOKEN,
            fields=("name",),
            limit=500,
        ),
        QueryRequest(
            query="ал*",
            mode=SearchMode.PREFIX,
            fields=("name",),
            limit=500,
        ),
        QueryRequest(query="Алекс 1927 Москва", limit=500),
    )


def collect() -> dict[str, Any]:
    checks: dict[str, bool] = {
        "portable_round_trip": False,
        "serving_current_unchanged": False,
        "independent_oracle": False,
        "tamper_fails_closed": False,
        "destination_isolation": False,
        "optional_backend_contract": False,
    }
    observed: dict[str, Any] = {}
    with tempfile.TemporaryDirectory(prefix="lead-aggregator-phase7-") as temporary:
        root = Path(temporary)
        store_root = root / "store"
        portable_root = root / "portable"
        with Phase1Store(store_root, storage_format="segments-v2") as store:
            store.ingest(
                io.BytesIO(
                    (
                        "email,name,city,birth_year\n"
                        "alex@example.test,Алекс Тимур,Москва,1927\n"
                        "ivan@example.test,Иван,Сочи,1980\n"
                        "alex@example.test,Другой,London,1990\n"
                    ).encode("utf-8")
                ),
                "derived-canary.csv",
            )
            before = store.verify()
            before_binding = store.manager.current_binding()
            receipt = export_derived_bundle(
                store,
                portable_root,
                backend="portable",
            )
            verified = verify_derived_bundle(portable_root)
            checks["portable_round_trip"] = (
                receipt.status == "PASS"
                and verified["status"] == "PASS"
                and verified["row_count"] == 3
                and verified["canonical_sha256"] == receipt.canonical_sha256
            )
            checks["serving_current_unchanged"] = (
                store.manager.current_binding() == before_binding
                and store.verify()["manifest"] == before["manifest"]
            )
            oracle = compare_derived_oracle(store, portable_root, _queries())
            checks["independent_oracle"] = (
                oracle["status"] == "PASS"
                and oracle["queries_checked"] == len(_queries())
            )

            tampered_root = root / "tampered"
            export_derived_bundle(store, tampered_root, backend="portable")
            records_path = tampered_root / "records.jsonl"
            records_path.write_bytes(records_path.read_bytes() + b"tampered\n")
            try:
                verify_derived_bundle(tampered_root)
            except IntegrityError as exc:
                checks["tamper_fails_closed"] = (
                    exc.code == "derived_artifact_hash_mismatch"
                )

            try:
                export_derived_bundle(
                    store,
                    store_root / "derived",
                    backend="portable",
                )
            except StorageError as exc:
                checks["destination_isolation"] = (
                    exc.code == "derived_destination_inside_serving_root"
                )

            has_pyarrow = importlib.util.find_spec("pyarrow") is not None
            has_duckdb = importlib.util.find_spec("duckdb") is not None
            if has_pyarrow:
                parquet_root = root / "parquet"
                parquet_receipt = export_derived_bundle(
                    store,
                    parquet_root,
                    backend="parquet",
                    build_duckdb=has_duckdb,
                )
                parquet_verified = verify_derived_bundle(parquet_root)
                checks["optional_backend_contract"] = (
                    parquet_receipt.status == "PASS"
                    and parquet_verified["status"] == "PASS"
                    and parquet_verified["backend"] == "parquet"
                    and parquet_verified["duckdb_status"]
                    == ("PASS" if has_duckdb else "not_requested")
                )
                observed["parquet"] = "PASS"
                observed["duckdb"] = "PASS" if has_duckdb else "not_installed"
            else:
                try:
                    export_derived_bundle(
                        store,
                        root / "parquet-unavailable",
                        backend="parquet",
                    )
                except StorageError as exc:
                    checks["optional_backend_contract"] = (
                        exc.code == "derived_backend_unavailable"
                    )
                observed["parquet"] = "not_installed"
                observed["duckdb"] = "not_checked"
            observed.update(
                {
                    "rows": receipt.row_count,
                    "fields": receipt.field_count,
                    "generation_id": receipt.generation_id,
                    "source_manifest_sha256": receipt.source_manifest_sha256,
                    "portable_artifacts": list(receipt.artifact_names),
                }
            )

    return {
        "schema_version": "step7-derived-lane-1",
        "phase": "step7-derived-lane",
        "status": "PASS" if all(checks.values()) else "FAIL",
        "checks": checks,
        "observed": observed,
        "serving_format": "LCR2_CURRENT_UNCHANGED",
        "derived_format": "portable-canonical-envelope-plus-optional-parquet",
        "promotion": "NO_GO",
        "certificate": "UNISSUED",
        "limitations": [
            "The derived bundle is read-only analytical/oracle output and never becomes online serving truth.",
            "Parquet and DuckDB are optional dependencies; the portable canonical envelope remains the dependency-free evidence path.",
            "This evidence is not a named-corpus capacity, latency, native Windows allocation or power-loss certificate.",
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
