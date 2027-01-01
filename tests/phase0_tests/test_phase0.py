from __future__ import annotations

import json
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from phase0.app import Phase0Application
from phase0.contract import (
    Availability,
    CityClause,
    ExactClause,
    Presence,
    QueryRequest,
    SearchMode,
    TextClause,
    YearClause,
)
from phase0.corpus import load_corpus, load_query_cases
from phase0.evidence import run_phase0_evidence
from phase0.manifest import validate_fixture_manifest
from phase0.oracle import ReferenceOracle
from phase0.planner import QueryPlanner


ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "phase0"


class Phase0ContractTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.corpus = load_corpus(FIXTURES)

    def setUp(self) -> None:
        self.oracle = ReferenceOracle(self.corpus)

    def test_presence_states_are_distinct(self) -> None:
        states = {
            value.presence
            for record in self.corpus.records
            for _, value in record.fields
        }
        self.assertEqual(
            states,
            {
                Presence.MISSING,
                Presence.NULL,
                Presence.EMPTY,
                Presence.LITERAL_NULL,
                Presence.VALUE,
                Presence.INVALID,
            },
        )

    def test_manifest_is_content_addressed(self) -> None:
        report = validate_fixture_manifest(FIXTURES)
        self.assertEqual(len(report.artifacts), 3)
        self.assertTrue(report.manifest_sha256)

    def test_planner_is_schema_driven_for_the_example(self) -> None:
        plan = QueryPlanner(self.corpus.schema).plan(
            QueryRequest(
                query="Тимур Васильевич 1927 года Москва",
                mode=SearchMode.AUTO,
            )
        )
        self.assertTrue(any(isinstance(clause, TextClause) for clause in plan.clauses))
        self.assertTrue(any(isinstance(clause, YearClause) for clause in plan.clauses))
        self.assertTrue(any(isinstance(clause, CityClause) for clause in plan.clauses))
        self.assertFalse(any(isinstance(clause, ExactClause) for clause in plan.clauses))

    def test_exact_email_and_phone_are_typed(self) -> None:
        email = self.oracle.search(
            QueryRequest(
                query="ivan@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
            )
        )
        phone = self.oracle.search(
            QueryRequest(
                query="+7 (900) 000-00-01",
                mode=SearchMode.EXACT,
                fields=("phone",),
            )
        )
        self.assertTrue(email.complete)
        self.assertTrue(phone.complete)
        self.assertEqual([item.occurrence_id for item in email.results], ["occ-contacts-001"])
        self.assertEqual([item.occurrence_id for item in phone.results], ["occ-contacts-001"])

    def test_auto_query_is_not_hard_coded_to_one_string(self) -> None:
        response = self.oracle.search(
            QueryRequest(
                query="Тимур Васильевич 1927 года Москва",
                mode=SearchMode.AUTO,
                limit=1,
            )
        )
        self.assertTrue(response.complete)
        self.assertEqual([item.occurrence_id for item in response.results], ["occ-contacts-001"])
        self.assertEqual(response.total, 1)

    def test_auto_mode_handles_typed_values_with_punctuation(self) -> None:
        email = self.oracle.search(
            QueryRequest(query="ivan@example.test", mode=SearchMode.AUTO)
        )
        phone = self.oracle.search(
            QueryRequest(query="+7 (900) 000-00-01", mode=SearchMode.AUTO)
        )
        self.assertEqual([item.occurrence_id for item in email.results], ["occ-contacts-001"])
        self.assertEqual([item.occurrence_id for item in phone.results], ["occ-contacts-001"])

    def test_exact_query_preserves_leading_zero_identifier(self) -> None:
        response = self.oracle.search(
            QueryRequest(
                query="00127",
                mode=SearchMode.EXACT,
                fields=("external_id",),
            )
        )
        self.assertEqual([item.occurrence_id for item in response.results], ["occ-contacts-001"])
        no_match = self.oracle.search(
            QueryRequest(
                query="127",
                mode=SearchMode.EXACT,
                fields=("external_id",),
            )
        )
        self.assertEqual(no_match.results, ())

    def test_pagination_has_no_gaps_or_repeats(self) -> None:
        response = self.oracle.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=1,
            )
        )
        self.assertTrue(response.complete)
        self.assertTrue(response.has_more)
        second = self.oracle.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=1,
                cursor=response.next_cursor,
            )
        )
        ids = [item.occurrence_id for item in response.results + second.results]
        self.assertEqual(ids, ["occ-duplicate-a", "occ-duplicate-b"])
        self.assertEqual(len(ids), len(set(ids)))

    def test_cursor_is_bound_to_query_and_limit(self) -> None:
        response = self.oracle.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=1,
            )
        )
        mismatch = self.oracle.search(
            QueryRequest(
                query="ivan@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=1,
                cursor=response.next_cursor,
            )
        )
        self.assertFalse(mismatch.complete)
        self.assertEqual(mismatch.error_code, "cursor_mismatch")

    def test_old_generation_remains_queryable_after_delete(self) -> None:
        old_generation = self.oracle.current_generation
        self.oracle.delete_import("imp-duplicate-a")
        old_view = self.oracle.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                generation_id=old_generation,
            )
        )
        current_view = self.oracle.search(
            QueryRequest(
                query="duplicate@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
            )
        )
        self.assertEqual(len(old_view.results), 2)
        self.assertEqual([item.occurrence_id for item in current_view.results], ["occ-duplicate-b"])

    def test_approximate_mode_is_explicitly_disabled(self) -> None:
        response = self.oracle.search(
            QueryRequest(query="timur", mode=SearchMode.APPROXIMATE)
        )
        self.assertFalse(response.complete)
        self.assertEqual(response.error_code, "unsupported_mode")

    def test_app_separates_liveness_and_readiness(self) -> None:
        app = Phase0Application()
        self.assertEqual(app.health()["status"], "ok")
        ready, status = app.readiness()
        self.assertEqual(status, 503)
        self.assertEqual(ready["error"]["code"], "search_unavailable")

        ready_app = Phase0Application(ReferenceOracle(self.corpus))
        ready, status = ready_app.readiness()
        self.assertEqual(status, 200)
        self.assertEqual(ready["status"], "ready")


class Phase0EvidenceTests(unittest.TestCase):
    def test_evidence_gate_passes(self) -> None:
        report = run_phase0_evidence(FIXTURES)
        self.assertEqual(report["status"], "PASS", report)
        self.assertEqual(report["query_failures"], 0)
        self.assertTrue(all(report["checks"].values()), report["checks"])
        self.assertIn("No capacity certificate", " ".join(report["limitations"]))

    def test_cli_writes_machine_readable_evidence(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            output = Path(temp_dir) / "evidence.json"
            completed = subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "phase0.cli",
                    "--fixture-dir",
                    str(FIXTURES),
                    "--output",
                    str(output),
                ],
                cwd=ROOT,
                check=False,
                capture_output=True,
                text=True,
            )
            self.assertEqual(completed.returncode, 0, completed.stderr)
            value = json.loads(output.read_text(encoding="utf-8"))
            self.assertEqual(value["status"], "PASS")

    def test_query_cases_are_all_exercised(self) -> None:
        cases = load_query_cases(FIXTURES)
        report = run_phase0_evidence(FIXTURES)
        self.assertEqual(report["query_cases"], len(cases))
        self.assertEqual(len(report["query_results"]), len(cases))


if __name__ == "__main__":
    unittest.main()
