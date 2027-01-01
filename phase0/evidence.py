from __future__ import annotations

import ast
import hashlib
import json
import platform
import sys
from pathlib import Path
from typing import Any

from .contract import ContractError, QueryRequest, SearchMode
from .corpus import load_corpus, load_query_cases
from .manifest import ManifestError, validate_fixture_manifest
from .oracle import ReferenceOracle


def _query_hash(query: str) -> str:
    return hashlib.sha256(query.encode("utf-8")).hexdigest()


def _load_request(case: dict[str, Any]) -> QueryRequest:
    return QueryRequest(
        query=str(case.get("query", "")),
        mode=SearchMode(case.get("mode", "auto")),
        fields=tuple(case.get("fields", ())),
        limit=int(case.get("limit", 50)),
    )


def _oracle_is_independent() -> bool:
    source = Path(__file__).with_name("oracle.py")
    tree = ast.parse(source.read_text(encoding="utf-8"))
    forbidden = {
        "phase0.planner",
        "leads-search-standalone.server.database",
        "database",
        "file_parser",
    }
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            if any(alias.name in forbidden for alias in node.names):
                return False
        if isinstance(node, ast.ImportFrom):
            module = node.module or ""
            if module in forbidden or module.endswith(".planner"):
                return False
    return True


def oracle_is_independent() -> bool:
    """Public evidence seam for the independent-oracle gate."""

    return _oracle_is_independent()


def _run_query_cases(oracle: ReferenceOracle, cases: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], int]:
    results: list[dict[str, Any]] = []
    failures = 0
    for case in cases:
        case_id = str(case["id"])
        expected_error = case.get("expected_error")
        try:
            request = _load_request(case)
            first = oracle.search(request)
        except (ContractError, ValueError) as exc:
            first = None
            actual_error = getattr(exc, "code", type(exc).__name__)
        else:
            actual_error = first.error_code

        passed = True
        actual_ids: list[str] = []
        if expected_error is not None:
            passed = actual_error == expected_error
        elif first is None or not first.complete:
            passed = False
        else:
            pages = oracle.all_pages(request)
            actual_ids = [item.occurrence_id for item in pages]
            expected_ids = list(case.get("expected_occurrence_ids", ()))
            passed = actual_ids == expected_ids
            if len(actual_ids) != len(set(actual_ids)):
                passed = False
        if not passed:
            failures += 1
        results.append(
            {
                "id": case_id,
                "query_sha256": _query_hash(str(case.get("query", ""))),
                "mode": str(case.get("mode", "auto")),
                "passed": passed,
                "expected_error": expected_error,
                "actual_error": actual_error,
                "actual_occurrence_ids": actual_ids,
            }
        )
    return results, failures


def run_phase0_evidence(directory: str | Path) -> dict[str, Any]:
    root = Path(directory)
    checks: dict[str, bool] = {}
    failures: list[str] = []
    manifest_hash: str | None = None
    corpus_id: str | None = None
    query_results: list[dict[str, Any]] = []

    try:
        manifest = validate_fixture_manifest(root)
        manifest_hash = manifest.manifest_sha256
        checks["fixture_manifest_valid"] = True
    except ManifestError as exc:
        checks["fixture_manifest_valid"] = False
        failures.append(str(exc))
        return {
            "schema_version": 1,
            "phase": "phase0",
            "status": "FAIL",
            "checks": checks,
            "failures": failures,
            "limitations": [
                "No LCR implementation",
                "No immutable generation publisher",
                "No capacity certificate",
            ],
        }

    try:
        corpus = load_corpus(root)
        cases = load_query_cases(root)
        oracle = ReferenceOracle(corpus)
        corpus_id = corpus.corpus_id
        checks["corpus_loaded"] = True
    except (ContractError, ValueError, OSError, json.JSONDecodeError) as exc:
        checks["corpus_loaded"] = False
        failures.append(str(exc))
        return {
            "schema_version": 1,
            "phase": "phase0",
            "status": "FAIL",
            "corpus_id": corpus_id,
            "manifest_sha256": manifest_hash,
            "checks": checks,
            "failures": failures,
            "limitations": ["Oracle and query-case checks were not run"],
        }

    query_results, query_failures = _run_query_cases(oracle, cases)
    checks["golden_queries"] = query_failures == 0
    if query_failures:
        failures.append(f"{query_failures} golden query cases failed")

    source_labels = {}
    for item in corpus.imports:
        source_labels.setdefault(item.source_label, []).append(item)
    checks["same_label_schema_isolated"] = any(
        len(items) > 1 and len({item.schema_fp for item in items}) > 1
        for items in source_labels.values()
    )
    if not checks["same_label_schema_isolated"]:
        failures.append("fixture does not cover same-label/different-schema imports")

    states = {
        value.presence.value
        for record in corpus.records
        for _, value in record.fields
    }
    required_states = {"missing", "null", "empty", "literal_null", "value", "invalid"}
    checks["presence_states_covered"] = required_states.issubset(states)
    if not checks["presence_states_covered"]:
        failures.append("fixture does not cover every required presence state")

    duplicate_oracle = ReferenceOracle(corpus)
    duplicate_before = [
        item.occurrence_id
        for item in duplicate_oracle.all_pages(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=50,
            )
        )
    ]
    duplicate_oracle.delete_import("imp-duplicate-a")
    duplicate_after = [
        item.occurrence_id
        for item in duplicate_oracle.all_pages(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=50,
            )
        )
    ]
    checks["delete_is_import_scoped"] = (
        len(duplicate_before) == 2
        and len(duplicate_after) == 1
        and duplicate_after[0] != duplicate_before[0]
    )
    if not checks["delete_is_import_scoped"]:
        failures.append("delete did not preserve the duplicate from the other import")

    checks["oracle_independent"] = _oracle_is_independent()
    if not checks["oracle_independent"]:
        failures.append("oracle imports production planner/storage code")

    approximate = ReferenceOracle(corpus).search(
        QueryRequest(query="anything", mode=SearchMode.APPROXIMATE)
    )
    checks["ai_and_approximate_off"] = approximate.error_code == "unsupported_mode"
    if not checks["ai_and_approximate_off"]:
        failures.append("approximate mode is not explicitly disabled")

    status = "PASS" if not failures else "FAIL"
    return {
        "schema_version": 1,
        "phase": "phase0",
        "status": status,
        "corpus_id": corpus_id,
        "manifest_sha256": manifest_hash,
        "checks": checks,
        "query_cases": len(cases),
        "query_failures": query_failures,
        "query_results": query_results,
        "failures": failures,
        "runtime": {
            "python": platform.python_version(),
            "platform": sys.platform,
        },
        "limitations": [
            "No streaming ingest implementation",
            "No LCR payload implementation",
            "No generation manifest/CURRENT publisher",
            "No production exact sidecars or token index",
            "No capacity certificate or 1B-row support claim",
            "No real customer data is used in this corpus",
        ],
    }
