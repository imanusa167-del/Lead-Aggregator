from __future__ import annotations

import unittest


class Phase6EvidenceTests(unittest.TestCase):
    def test_phase6_evidence_gate_passes_without_capacity_claims(self) -> None:
        from tools.phase6_evidence import collect

        evidence = collect()

        self.assertEqual(evidence["status"], "PASS")
        self.assertTrue(all(evidence["checks"].values()))
        self.assertEqual(evidence["limits"]["capacity_certificate"], "UNISSUED")
        self.assertEqual(
            evidence["limits"]["one_billion_row_claim"],
            "NOT_ISSUED",
        )
