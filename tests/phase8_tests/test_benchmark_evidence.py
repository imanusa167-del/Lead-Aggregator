from __future__ import annotations

import unittest


class BenchmarkEvidenceTests(unittest.TestCase):
    def test_step8_evidence_passes_without_issuing_a_certificate(self) -> None:
        from phase1.benchmark import BenchmarkConfig, run_benchmark_ladder

        report = run_benchmark_ladder(
            BenchmarkConfig(
                counts=(16, 32),
                profiles=("repetitive", "near_unique"),
                warm_iterations=2,
                storage_format="segments-v2",
            )
        )
        self.assertEqual(report["status"], "PASS", report)
        self.assertTrue(all(report["checks"].values()), report["checks"])
        self.assertEqual(report["phase"], "step8-benchmark-ladder")
        self.assertEqual(report["promotion"], "NO_GO")
        self.assertEqual(report["certificate"]["status"], "UNISSUED")


if __name__ == "__main__":
    unittest.main()
