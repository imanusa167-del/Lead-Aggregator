from __future__ import annotations

import unittest


class Phase2EvidenceTests(unittest.TestCase):
    def test_lcr3_shadow_evidence_passes_without_promotion(self) -> None:
        from tools.phase2_evidence import collect

        evidence = collect()
        self.assertEqual(evidence["status"], "PASS", evidence)
        self.assertTrue(all(evidence["checks"].values()), evidence["checks"])
        self.assertEqual(evidence["publication"], "DISABLED")
        self.assertEqual(evidence["promotion"], "NO_GO")
        self.assertEqual(evidence["certificate"], "UNISSUED")


if __name__ == "__main__":
    unittest.main()
