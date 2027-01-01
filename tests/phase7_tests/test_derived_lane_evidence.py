from __future__ import annotations

import unittest


class DerivedLaneEvidenceTests(unittest.TestCase):
    def test_derived_lane_evidence_passes_without_serving_promotion(self) -> None:
        from tools.phase7_derived_lane_evidence import collect

        evidence = collect()
        self.assertEqual(evidence["status"], "PASS", evidence)
        self.assertTrue(all(evidence["checks"].values()), evidence["checks"])
        self.assertEqual(evidence["serving_format"], "LCR2_CURRENT_UNCHANGED")
        self.assertEqual(evidence["promotion"], "NO_GO")
        self.assertEqual(evidence["certificate"], "UNISSUED")


if __name__ == "__main__":
    unittest.main()
