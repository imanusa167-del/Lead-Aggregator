from __future__ import annotations

import io
import json
import sqlite3
import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase0.contract import QueryRequest, SearchMode
from phase1.backup import create_backup, restore_backup
from phase1.store import Phase1Store


CORPUS_ID = "phase6-synthetic-3905-cp1251-v1"
STORAGE_TARGET_BYTES = 6_000_000


def _source() -> bytes:
    rows = ["name,city,email,birth_year"]
    rows.extend(
        f"Иван Иванов {index % 100},Москва,user{index}@example.test,{1920 + index % 80}"
        for index in range(3905)
    )
    return ("\n".join(rows) + "\n").encode("cp1251")


def _ids(response: Any) -> list[str]:
    return [str(item.occurrence_id) for item in response.results]


def _sidecar_checks(root: Path, manifest: dict[str, Any]) -> dict[str, bool]:
    checks = {
        "format_is_v3": manifest.get("index_format") == "sqlite-sidecar-v3",
        "sequence_not_persisted": True,
        "redundant_order_indexes_removed": True,
        "occurrence_unique_index_removed": True,
    }
    for segment in manifest.get("segments", []):
        index_item = next(
            item for item in segment["files"] if item["path"].endswith("/index.sqlite3")
        )
        connection = sqlite3.connect(root / index_item["path"])
        try:
            columns = {
                str(row[1]) for row in connection.execute("PRAGMA table_info(records)")
            }
            indexes = [
                str(row[1])
                for row in connection.execute("PRAGMA index_list(records)")
            ]
            indexed_columns = {
                str(column[2])
                for index_name in indexes
                for column in connection.execute(
                    f'PRAGMA index_info("{index_name}")'
                )
            }
        finally:
            connection.close()
        checks["sequence_not_persisted"] &= "sequence" not in columns
        checks["redundant_order_indexes_removed"] &= not {
            "idx_records_order",
            "idx_records_import",
        }.intersection(indexes)
        checks["occurrence_unique_index_removed"] &= "occurrence_id" not in indexed_columns
    return checks


def collect() -> dict[str, Any]:
    checks: dict[str, bool] = {}
    observed: dict[str, Any] = {"corpus_id": CORPUS_ID}
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary) / "source"
        source = Phase1Store(root)
        imported = source.ingest(
            io.BytesIO(_source()),
            "phase6-synthetic-3905.csv",
            encoding="cp1251",
        )
        verified = source.verify()
        manifest = verified["manifest"]
        checks.update(_sidecar_checks(root, manifest))
        checks["row_count"] = imported.records_count == 3905

        auto_request = QueryRequest(query="Иван 1927", mode=SearchMode.AUTO, limit=10)
        auto = source.search(auto_request)
        checks["auto_explain"] = (
            auto.complete
            and auto.results
            and auto.results[0].match_tier == "typed_exact"
            and "birth_year" in auto.results[0].matched_fields
            and auto.plan_evidence is not None
            and "Иван" not in json.dumps(auto.plan_evidence, ensure_ascii=False)
        )

        parity_request = QueryRequest(
            query="Москва",
            mode=SearchMode.TOKEN,
            fields=("city",),
            limit=25,
        )
        sqlite_store = Phase1Store(root, postings_mode="sqlite")
        compressed_store = Phase1Store(root, postings_mode="compressed")
        sqlite_response = sqlite_store.search(parity_request)
        compressed_response = compressed_store.search(parity_request)
        checks["sqlite_compressed_parity"] = (
            sqlite_response.complete
            and compressed_response.complete
            and sqlite_response.total == compressed_response.total
            and _ids(sqlite_response) == _ids(compressed_response)
        )

        ledger = verified["ledger"]
        checks["named_storage_target"] = (
            ledger["total_allocated_bytes"] <= STORAGE_TARGET_BYTES
            and {"payload", "sqlite", "postings_body", "lexicon"}.issubset(
                ledger["by_category"]
            )
        )
        observed["row_count"] = verified["row_count"]
        observed["source_bytes"] = len(_source())
        observed["allocated_bytes"] = ledger["total_allocated_bytes"]
        observed["ledger_by_category"] = ledger["by_category"]
        observed["index_format"] = manifest["index_format"]
        observed["auto_match_tier"] = auto.results[0].match_tier if auto.results else None
        observed["auto_matched_fields"] = (
            list(auto.results[0].matched_fields) if auto.results else []
        )

        backup_path = Path(temporary) / "phase6.lagb"
        backup_result = create_backup(root, backup_path)
        restored_root = Path(temporary) / "restored"
        restore_result = restore_backup(backup_path, restored_root)
        restored = Phase1Store(restored_root)
        try:
            restored_response = restored.search(parity_request)
            checks["v3_backup_restore"] = (
                restored_response.complete
                and restored_response.total == sqlite_response.total
                and _ids(restored_response) == _ids(sqlite_response)
                and restored.verify()["manifest"] == verified["manifest"]
                and restore_result.current_generation_id
                == backup_result.current_generation_id
            )
        finally:
            restored.close()
            source.close()
            sqlite_store.close()
            compressed_store.close()
        observed["backup_bytes"] = backup_result.byte_count
        observed["restored_generation_id"] = restore_result.current_generation_id

    checks["capacity_certificate_not_issued"] = True
    checks["windows_allocation_certificate_not_issued"] = True
    return {
        "status": "PASS" if all(checks.values()) else "FAIL",
        "phase": "6-storage-search-quality",
        "checks": checks,
        "observed": observed,
        "limits": {
            "named_storage_target_bytes": STORAGE_TARGET_BYTES,
            "capacity_certificate": "UNISSUED",
            "one_billion_row_claim": "NOT_ISSUED",
            "native_windows_allocation": "NOT_QUALIFIED",
        },
    }


def main() -> int:
    import argparse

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
