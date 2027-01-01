from __future__ import annotations

import json
import os
import shutil
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from phase0.baseline import (
    CATEGORY_NAMES,
    BaselineRunner,
    HighWaterTracer,
    measure_roots,
    runtime_metadata,
)


ROOT = Path(__file__).resolve().parents[2]
FIXTURES = ROOT / "tests" / "fixtures" / "phase0"


class Slice0LedgerTests(unittest.TestCase):
    def test_all_in_ledger_separates_categories_and_never_hides_unknown_files(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            files = {
                "catalog/catalog.sqlite3": b"catalog",
                "CURRENT": b"pointer",
                "segments/segment-1/payload.lcr": b"payload",
                "segments/segment-1/index.sqlite3": b"exact",
                "segments/segment-1/postings.bin": b"tokens",
                "backups/store.lagb": b"backup",
                "scratch/run.tmp": b"scratch",
                "unclassified.bin": b"must be visible",
            }
            for relative, content in files.items():
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)

            snapshot = measure_roots({"data": root})

            self.assertEqual(set(snapshot.by_category), set(CATEGORY_NAMES) - {"orphan"})
            self.assertGreater(snapshot.by_category["canonical_payload"], 0)
            self.assertGreater(snapshot.by_category["exact_index"], 0)
            self.assertGreater(snapshot.by_category["token_index"], 0)
            self.assertGreater(snapshot.by_category["backup"], 0)
            self.assertGreater(snapshot.unknown_allocated_bytes, 0)
            self.assertFalse(snapshot.complete)
            self.assertEqual(
                snapshot.total_allocated_bytes,
                sum(item.allocated_bytes for item in snapshot.files),
            )

    def test_high_water_tracer_records_named_phases(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            tracer = HighWaterTracer({"data": root}, sample_interval_seconds=0.001)
            tracer.sample("before")
            with tracer.phase("import"):
                target = root / "segments" / "payload.lcr"
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(b"x" * 4096)
            report = tracer.report()

            self.assertTrue(report["samples"])
            self.assertIn("import", report["phases"])
            self.assertGreater(report["operational_high_water_bytes"], 0)
            self.assertEqual(report["unclassified_allocated_bytes"], 0)

    def test_links_are_charged_and_block_complete_measurement(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            root = Path(temp_dir)
            original = root / "originals" / "source.bin"
            original.parent.mkdir(parents=True, exist_ok=True)
            original.write_bytes(b"x" * 4096)
            hard_link = root / "originals" / "source-copy.bin"
            os.link(original, hard_link)
            symlink = root / "originals" / "source-link.bin"
            try:
                symlink.symlink_to(original)
            except (OSError, NotImplementedError):
                self.skipTest("symlinks are unavailable in this environment")

            snapshot = measure_roots({"data": root})

            physical = [
                item for item in snapshot.files
                if item.path.endswith(("source.bin", "source-copy.bin"))
            ]
            self.assertEqual(sum(item.allocated_bytes for item in physical), 4096)
            self.assertGreater(
                sum(item.allocated_bytes for item in snapshot.files if item.is_link),
                0,
            )
            self.assertFalse(snapshot.complete)


class Slice0BaselineTests(unittest.TestCase):
    def test_runtime_metadata_has_non_posix_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            with (
                patch("phase0.baseline.os.statvfs", None, create=True),
                patch(
                    "phase0.baseline.shutil.disk_usage",
                    return_value=shutil._ntuple_diskusage(
                        total=100,
                        used=60,
                        free=40,
                    ),
                ),
            ):
                metadata = runtime_metadata(temp_dir)
            self.assertIn(
                metadata["filesystem"]["filesystem_measurement"],
                {"disk_usage_fallback", "windows_disk_usage"},
            )
            self.assertGreater(metadata["filesystem"]["bytes_total"], 0)

    def test_existing_root_mode_does_not_mutate_the_supplied_root(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            existing = Path(temp_dir) / "existing"
            existing.mkdir()
            marker = existing / "marker.bin"
            marker.write_bytes(b"do not touch")
            before = marker.stat()

            report = BaselineRunner(
                FIXTURES,
                sample_rows=4,
                warm_iterations=0,
            ).run(existing_data_root=existing)

            after = marker.stat()
            self.assertEqual(report["status"], "PASS", report)
            self.assertEqual(before.st_size, after.st_size)
            self.assertEqual(before.st_mtime_ns, after.st_mtime_ns)
            self.assertEqual(
                report["existing_data_root"]["status"],
                "MEASURED_FILESYSTEM_ONLY",
            )

    def test_baseline_runner_produces_evidence_without_issuing_capacity_certificate(self) -> None:
        with tempfile.TemporaryDirectory() as temp_dir:
            report = BaselineRunner(
                FIXTURES,
                sample_rows=12,
                warm_iterations=1,
            ).run()
            output = Path(temp_dir) / "slice0.json"
            output.write_text(
                json.dumps(report, ensure_ascii=False, sort_keys=True),
                encoding="utf-8",
            )

            self.assertEqual(report["status"], "PASS", report)
            self.assertTrue(all(report["checks"].values()), report["checks"])
            self.assertEqual(report["certificate"]["status"], "UNISSUED")
            self.assertEqual(
                report["certificate"]["one_billion_row_claim"],
                "NOT_ISSUED",
            )
            self.assertGreaterEqual(len(report["profiles"]), 2)
            self.assertTrue(output.is_file())

