from __future__ import annotations

import unittest


class CompactSemanticEvidenceTests(unittest.TestCase):
    def test_compact_semantic_evidence_passes_without_promotion(self) -> None:
        from tools.phase3_compact_semantic_evidence import collect

        evidence = collect()
        self.assertEqual(evidence["status"], "PASS", evidence)
        self.assertTrue(all(evidence["checks"].values()), evidence["checks"])
        self.assertEqual(evidence["promotion"], "NO_GO")
        self.assertEqual(evidence["certificate"], "UNISSUED")


if __name__ == "__main__":
    unittest.main()
