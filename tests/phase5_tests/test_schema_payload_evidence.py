from __future__ import annotations

import unittest


class SchemaPayloadEvidenceTests(unittest.TestCase):
    def test_schema_aware_payload_evidence_passes_without_promotion(self) -> None:
        from tools.phase5_schema_payload_evidence import collect

        evidence = collect()
        self.assertEqual(evidence["status"], "PASS", evidence)
        self.assertTrue(all(evidence["checks"].values()), evidence["checks"])
        self.assertEqual(
            evidence["serving_format"],
            "LOSSLESS_BLOCKED_CURRENT",
        )
        self.assertEqual(evidence["promotion"], "NO_GO")
        self.assertEqual(evidence["certificate"], "UNISSUED")


if __name__ == "__main__":
    unittest.main()
