from __future__ import annotations

import unittest

from phase0.baseline import HARD_LIMIT_BYTES
from phase1.benchmark import (
    BenchmarkConfig,
    _percentile,
    parse_counts,
    parse_profiles,
    run_benchmark_ladder,
)


class BenchmarkLadderTests(unittest.TestCase):
    def test_percentile_uses_deterministic_nearest_rank(self) -> None:
        self.assertEqual(_percentile([40, 10, 20, 30], 50), 20)
        self.assertEqual(_percentile([40, 10, 20, 30], 95), 40)
        self.assertIsNone(_percentile([], 99))

    def test_parser_rejects_invalid_ladder_inputs(self) -> None:
        self.assertEqual(parse_counts("16,32,64"), (16, 32, 64))
        self.assertEqual(parse_profiles("repetitive,near_unique"), ("repetitive", "near_unique"))
        with self.assertRaises(ValueError):
            parse_counts("32,16")
        with self.assertRaises(ValueError):
            parse_profiles("unknown")
        with self.assertRaises(ValueError):
            BenchmarkConfig(warm_iterations=1).validate()
        with self.assertRaises(ValueError):
            BenchmarkConfig(storage_format="segments-v1").validate()
        with self.assertRaises(ValueError):
            BenchmarkConfig(counts=(1.5,)).validate()  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            BenchmarkConfig(warm_iterations=2.5).validate()  # type: ignore[arg-type]

    def test_compact_benchmark_ladder_is_measurement_only(self) -> None:
        report = run_benchmark_ladder(
            BenchmarkConfig(
                counts=(16, 32),
                profiles=("repetitive",),
                warm_iterations=3,
                storage_format="segments-v2",
            )
        )
        self.assertEqual(report["status"], "PASS", report)
        self.assertTrue(all(report["checks"].values()), report["checks"])
        self.assertEqual(len(report["measurements"]), 2)
        self.assertEqual(report["promotion"], "NO_GO")
        self.assertEqual(report["certificate"]["status"], "UNISSUED")
        self.assertEqual(report["certificate"]["capacity_certificate"], "UNISSUED")
        self.assertEqual(report["certificate"]["latency_certificate"], "UNISSUED")
        self.assertTrue(report["checks"]["oracle_independent"])
        self.assertTrue(
            all(
                item["operational_high_water_bytes"] < HARD_LIMIT_BYTES
                for item in report["measurements"]
            )
        )
        for item in report["measurements"]:
            self.assertEqual(item["storage_format"], "segments-v2")
            self.assertEqual(item["latency"]["warm_samples_total"], 15)
            self.assertIsNotNone(item["latency"]["warm_ns"]["p95"])
            self.assertIsNotNone(item["latency"]["first_call_ns"]["p95"])

    def test_benchmark_never_touches_an_existing_serving_store(self) -> None:
        import io
        import tempfile
        from pathlib import Path

        from phase0.contract import QueryRequest, SearchMode
        from phase1.store import Phase1Store

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "store"
            with Phase1Store(root, storage_format="segments-v2") as store:
                store.ingest(
                    io.BytesIO(b"email,name\nexisting@example.test,Existing\n"),
                    "existing.csv",
                )
                before = store.verify()
                before_binding = store.manager.current_binding()
                before_ids = tuple(
                    item.occurrence_id
                    for item in store.search(
                        QueryRequest(
                            query="existing@example.test",
                            mode=SearchMode.EXACT,
                            fields=("email",),
                        )
                    ).results
                )
                report = run_benchmark_ladder(
                    BenchmarkConfig(
                        counts=(8,),
                        profiles=("repetitive",),
                        warm_iterations=2,
                    )
                )
                self.assertEqual(report["status"], "PASS", report)
                self.assertEqual(store.manager.current_binding(), before_binding)
                self.assertEqual(store.verify()["manifest"], before["manifest"])
                after_ids = tuple(
                    item.occurrence_id
                    for item in store.search(
                        QueryRequest(
                            query="existing@example.test",
                            mode=SearchMode.EXACT,
                            fields=("email",),
                        )
                    ).results
                )
                self.assertEqual(after_ids, before_ids)


if __name__ == "__main__":
    unittest.main()
