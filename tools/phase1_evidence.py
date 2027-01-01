from __future__ import annotations

import argparse
import io
import json
import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase0.contract import QueryRequest, SearchMode
from phase1.errors import Phase1Error
from phase1.store import Phase1Store


def run_evidence(data_root: str | Path) -> dict[str, object]:
    store = Phase1Store(data_root)
    try:
        checks: dict[str, bool] = {}
        first = store.ingest(
            io.BytesIO(
                "external_id,email,name,city,birth_year\n"
                "00127,duplicate@example.test,Тимур Васильевич,Moscow,1927\n"
                "00128,duplicate@example.test,Other Person,London,1980\n"
                "00129,ivan@example.test,Иван,Москва,1990\n".encode("utf-8")
            ),
            "same.csv",
        )
        second = store.ingest(
            io.BytesIO(b"email,notes\nivan@example.test,second schema\n"),
            "same.csv",
        )
        checks["imported_two_schemas"] = first.schema_fp != second.schema_fp

        exact = store.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=1,
            )
        )
        second_page = store.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=1,
                cursor=exact.next_cursor,
            )
        )
        checks["exact_duplicate_pagination"] = (
            exact.complete
            and second_page.complete
            and len(exact.results) == 1
            and len(second_page.results) == 1
            and exact.results[0].occurrence_id
            != second_page.results[0].occurrence_id
        )

        auto = store.search(QueryRequest(query="Тимур 1927"))
        prefix = store.search(
            QueryRequest(query="dupl*", mode=SearchMode.PREFIX, fields=("email",))
        )
        checks["auto_and_prefix"] = (
            auto.complete
            and [item.row_ordinal for item in auto.results] == [0]
            and len(prefix.results) == 2
        )

        old_generation = second.generation_id
        store.delete_import(first.import_id)
        current = store.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=10,
            )
        )
        old = store.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                generation_id=old_generation,
                limit=10,
            )
        )
        checks["delete_scope_and_old_snapshot"] = (
            current.complete and len(current.results) == 0 and len(old.results) == 2
        )

        approximate = store.search(
            QueryRequest(query="timur", mode=SearchMode.APPROXIMATE)
        )
        checks["approximate_disabled"] = (
            not approximate.complete and approximate.error_code == "unsupported_mode"
        )

        verified = store.verify()
        checks["manifest_and_ledger"] = (
            verified["status"] == "PASS"
            and verified["ledger"]["total_allocated_bytes"] <= 50_000_000_000
        )
        checks["readiness"] = store.readiness().get("status") == "ready"
        return {
            "status": "PASS" if all(checks.values()) else "FAIL",
            "checks": checks,
            "imports": 2,
            "query_cases": 5,
            "query_failures": sum(1 for value in checks.values() if not value),
            "capacity_certificate": "UNISSUED",
            "one_billion_row_claim": "NOT_ISSUED",
            "ai": "DISABLED_BY_DEFAULT",
            "generation_id": verified["generation_id"],
            "limitations": [
                "The Phase 1 slice rebuilds complete snapshots for mutation.",
                "No 50 GB capacity certificate or 1B-row claim is issued.",
                "Windows power-loss and native allocation-size qualification remain open.",
            ],
        }
    finally:
        store.close()


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-root")
    parser.add_argument("--output", required=True)
    parser.add_argument("--pretty", action="store_true")
    args = parser.parse_args()
    if args.data_root:
        value = run_evidence(args.data_root)
    else:
        with tempfile.TemporaryDirectory() as temp_dir:
            value = run_evidence(temp_dir)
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
