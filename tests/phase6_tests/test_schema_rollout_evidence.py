from __future__ import annotations

import unittest


class SchemaRolloutEvidenceTests(unittest.TestCase):
    def test_schema_rollout_evidence_passes_without_promotion(self) -> None:
        from tools.phase6_schema_rollout_evidence import collect

        evidence = collect()
        self.assertEqual(evidence["status"], "PASS", evidence)
        self.assertTrue(all(evidence["checks"].values()), evidence["checks"])
        self.assertEqual(evidence["serving_format"], "LCR2_CURRENT_UNCHANGED")
        self.assertEqual(evidence["promotion"], "NO_GO")
        self.assertEqual(evidence["certificate"], "UNISSUED")


if __name__ == "__main__":
    unittest.main()
