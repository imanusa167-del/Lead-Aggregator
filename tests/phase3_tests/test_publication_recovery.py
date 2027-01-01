from __future__ import annotations
 
import base64
import io
import json
import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path

from phase0.contract import QueryRequest, SearchMode
from phase1.catalog import Catalog
from phase1.errors import RecoveryRequired, StorageError
from phase1.io import write_all
from phase1.store import Phase1Store
from tools.phase3_publication_evidence import run_evidence


class Phase3PublicationRecoveryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def _seed_old_generation(self) -> str:
        store = Phase1Store(self.root)
        try:
            imported = store.ingest(
                io.BytesIO(b"email,name\nold@example.test,Old\n"),
                "old.csv",
            )
            return imported.generation_id
        finally:
            store.close()

    def _run_killed_import(self, event: str) -> None:
        source = base64.b64encode(
            b"email,name\nnew@example.test,New\n"
        ).decode("ascii")
        project_root = Path(__file__).resolve().parents[2]
        script = """
import base64
import io
import os
import sys

from phase1.store import Phase1Store


def fault_hook(name):
    if name == sys.argv[2]:
        os._exit(137)


store = Phase1Store(sys.argv[1], fault_hook=fault_hook)
store.ingest(
    io.BytesIO(base64.b64decode(sys.argv[3])),
    "new.csv",
)
"""
        env = os.environ.copy()
        current_pythonpath = env.get("PYTHONPATH", "")
        env["PYTHONPATH"] = (
            str(project_root)
            if not current_pythonpath
            else str(project_root) + os.pathsep + current_pythonpath
        )
        completed = subprocess.run(
            [
                sys.executable,
                "-c",
                script,
                str(self.root),
                event,
                source,
            ],
            cwd=project_root,
            env=env,
            check=False,
        )
        self.assertNotEqual(completed.returncode, 0)

    def _search(self, store: Phase1Store, query: str):
        return store.search(
            QueryRequest(
                query=query,
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=10,
            )
        )

    def _generation_dirs(self) -> set[str]:
        generations = self.root / "generations"
        return {
            path.name
            for path in generations.iterdir()
            if path.is_dir() and not path.name.startswith(".")
        }

    def _segment_dirs(self) -> set[str]:
        segments = self.root / "segments"
        return {
            path.name
            for path in segments.iterdir()
            if path.is_dir() and not path.name.startswith(".")
        }

    def test_kill_after_current_replace_recovers_old_and_reconciles_crash_state(self) -> None:
        old_generation = self._seed_old_generation()
        initial_generations = self._generation_dirs()
        initial_segments = self._segment_dirs()

        self._run_killed_import("publish.after_current_replace")

        restarted = Phase1Store(self.root)
        pointer = json.loads((self.root / "CURRENT").read_text(encoding="utf-8"))

        self.assertEqual(pointer["generation_id"], old_generation)
        self.assertEqual(
            [item.row_ordinal for item in self._search(restarted, "old@example.test").results],
            [0],
        )
        self.assertEqual(self._search(restarted, "new@example.test").results, ())
        self.assertEqual(self._generation_dirs(), initial_generations)
        self.assertEqual(self._segment_dirs(), initial_segments)
        self.assertFalse(
            any(path.is_dir() for path in (self.root / "staging").iterdir())
        )

        imports = restarted.catalog.list_imports()
        crash_imports = [item for item in imports if item["source_label"] == "new.csv"]
        self.assertEqual(len(crash_imports), 1)
        self.assertEqual(crash_imports[0]["state"], "FAILED")
        restarted.close()

    def test_kill_after_catalog_commit_recovers_complete_new_generation(self) -> None:
        old_generation = self._seed_old_generation()
        initial_generations = self._generation_dirs()

        self._run_killed_import("publish.after_catalog_commit")

        restarted = Phase1Store(self.root)
        pointer = json.loads((self.root / "CURRENT").read_text(encoding="utf-8"))

        self.assertNotEqual(pointer["generation_id"], old_generation)
        self.assertEqual(self._search(restarted, "old@example.test").total, 1)
        self.assertEqual(self._search(restarted, "new@example.test").total, 1)
        self.assertGreaterEqual(
            len(self._generation_dirs()),
            len(initial_generations),
        )
        self.assertFalse(
            any(path.is_dir() for path in (self.root / "staging").iterdir())
        )

        imports = restarted.catalog.list_imports()
        crash_imports = [item for item in imports if item["source_label"] == "new.csv"]
        self.assertEqual(len(crash_imports), 1)
        self.assertEqual(crash_imports[0]["state"], "READY")
        restarted.close()

    def test_startup_removes_orphan_tmp_generation(self) -> None:
        self._seed_old_generation()
        orphan = self.root / "generations" / ".tmp-orphan"
        orphan.mkdir()
        (orphan / "partial").write_bytes(b"not a generation")

        store = Phase1Store(self.root)
        store.close()

        self.assertFalse(orphan.exists())

    def test_write_all_completes_short_writes_and_rejects_zero_writes(self) -> None:
        class ShortWriter:
            def __init__(self) -> None:
                self.data = bytearray()

            def write(self, value) -> int:
                chunk = bytes(value[:2])
                self.data.extend(chunk)
                return len(chunk)

        short = ShortWriter()
        write_all(short, b"abcdef")
        self.assertEqual(bytes(short.data), b"abcdef")

        class ZeroWriter:
            def write(self, value) -> int:
                return 0

        with self.assertRaises(StorageError) as raised:
            write_all(ZeroWriter(), b"x")
        self.assertEqual(raised.exception.code, "short_write")

    def test_cross_process_writer_lock_fences_concurrent_writer(self) -> None:
        self._seed_old_generation()
        project_root = Path(__file__).resolve().parents[2]
        marker = self.root / "writer-held"
        holder_script = """
import io
import sys
import time
from pathlib import Path

from phase1.store import Phase1Store


def fault_hook(name):
    if name == "publish.after_current_replace":
        Path(sys.argv[2]).write_text("held", encoding="utf-8")
        time.sleep(2.0)


store = Phase1Store(
    sys.argv[1],
    writer_lock_timeout_seconds=5.0,
    fault_hook=fault_hook,
)
store.ingest(
    io.BytesIO(b"email,name\\nheld@example.test,Held\\n"),
    "held.csv",
)
"""
        holder = subprocess.Popen(
            [
                sys.executable,
                "-c",
                holder_script,
                str(self.root),
                str(marker),
            ],
            cwd=project_root,
            env={
                **os.environ,
                "PYTHONPATH": (
                    str(project_root)
                    + os.pathsep
                    + os.environ.get("PYTHONPATH", "")
                ),
            },
        )
        deadline = time.monotonic() + 10
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertTrue(marker.exists(), "holder did not reach publication")

        contender_script = """
import io
import json
import sys

from phase1.errors import Phase1Error
from phase1.store import Phase1Store


try:
    Phase1Store(sys.argv[1], writer_lock_timeout_seconds=0.2).ingest(
        io.BytesIO(b"email,name\\nblocked@example.test,Blocked\\n"),
        "blocked.csv",
    )
except Phase1Error as exc:
    print(json.dumps({"code": exc.code}))
    raise SystemExit(0)
raise SystemExit(2)
"""
        contender = subprocess.run(
            [sys.executable, "-c", contender_script, str(self.root)],
            cwd=project_root,
            env={
                **os.environ,
                "PYTHONPATH": (
                    str(project_root)
                    + os.pathsep
                    + os.environ.get("PYTHONPATH", "")
                ),
            },
            capture_output=True,
            text=True,
            check=False,
        )
        holder.wait(timeout=15)
        self.assertEqual(holder.returncode, 0)
        self.assertEqual(contender.returncode, 0, contender.stderr)
        self.assertEqual(json.loads(contender.stdout)["code"], "writer_busy")

    def test_catalog_compare_and_swap_rejects_stale_parent(self) -> None:
        catalog = Catalog(self.root / "cas")
        first_epoch = catalog.begin_writer_epoch()
        catalog.register_generation(
            generation_id="gen-first",
            parent_generation_id=None,
            manifest_hash="a" * 64,
            row_count=0,
        )
        catalog.publish_generation(
            generation_id="gen-first",
            manifest_hash="a" * 64,
            visible_import_ids=[],
            expected_parent_generation_id=None,
            writer_epoch=first_epoch,
        )

        second_epoch = catalog.begin_writer_epoch()
        catalog.register_generation(
            generation_id="gen-stale",
            parent_generation_id="gen-not-current",
            manifest_hash="b" * 64,
            row_count=0,
        )
        with self.assertRaises(StorageError) as raised:
            catalog.publish_generation(
                generation_id="gen-stale",
                manifest_hash="b" * 64,
                visible_import_ids=[],
                expected_parent_generation_id="gen-not-current",
                writer_epoch=second_epoch,
            )
        self.assertEqual(raised.exception.code, "stale_writer")

    def test_durable_reader_lease_blocks_cross_process_reclamation(self) -> None:
        store = Phase1Store(self.root)
        imported = store.ingest(
            io.BytesIO(b"email,name\nheld@example.test,Held\n"),
            "held.csv",
        )
        generation_dir = self.root / "generations" / imported.generation_id
        marker = self.root / "reader-held"
        project_root = Path(__file__).resolve().parents[2]
        holder_script = """
import sys
import time
from pathlib import Path

from phase1.store import Phase1Store


store = Phase1Store(sys.argv[1], lease_ttl_seconds=5.0)
reader = store.manager.open(sys.argv[2])
Path(sys.argv[3]).write_text("held", encoding="utf-8")
time.sleep(2.0)
reader.close()
"""
        holder = subprocess.Popen(
            [
                sys.executable,
                "-c",
                holder_script,
                str(self.root),
                imported.generation_id,
                str(marker),
            ],
            cwd=project_root,
            env={
                **os.environ,
                "PYTHONPATH": (
                    str(project_root)
                    + os.pathsep
                    + os.environ.get("PYTHONPATH", "")
                ),
            },
        )
        deadline = time.monotonic() + 10
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        self.assertTrue(marker.exists(), "reader did not acquire its lease")

        store.delete_import(imported.import_id)
        self.assertTrue(generation_dir.exists())

        holder.wait(timeout=15)
        self.assertEqual(holder.returncode, 0)
        reclaimer = Phase1Store(self.root)
        try:
            reclaimer.manager.reclaim_unreferenced_generations()
        finally:
            reclaimer.close()
        self.assertFalse(generation_dir.exists())
        store.close()

    def test_expired_reader_fails_with_snapshot_expired(self) -> None:
        store = Phase1Store(self.root, lease_ttl_seconds=0.2)
        imported = store.ingest(
            io.BytesIO(b"email,name\nexpired@example.test,Expired\n"),
            "expired.csv",
        )
        reader = store.manager.open()
        try:
            time.sleep(0.5)
            with self.assertRaises(RecoveryRequired) as raised:
                list(reader.iter_records())
            self.assertEqual(raised.exception.code, "snapshot_expired")
        finally:
            reader.close()

        store.delete_import(imported.import_id)
        response = store.search(
            QueryRequest(
                query="expired@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                generation_id=imported.generation_id,
            )
        )
        self.assertFalse(response.complete)
        self.assertEqual(response.error_code, "snapshot_expired")
        store.close()

    def test_combined_evidence_reports_phase_3c_and_current_open_limits(self) -> None:
        evidence = run_evidence()

        self.assertEqual(
            evidence["phase"],
            "3A-publication-recovery"
            "+3B-manifest-validation"
            "+3C-concurrency"
            "+3D-compressed-postings",
        )
        self.assertNotIn(
            "Cross-process writer and durable lease safety remain open.",
            evidence["limitations"],
        )
        self.assertNotIn(
            "Cross-process writer fencing and durable reader leases remain open.",
            evidence["manifest_validation"]["limitations"],
        )
        self.assertIn(
            "Process-level concurrency evidence does not establish power-loss durability.",
            evidence["limitations"],
        )
        self.assertTrue(evidence["checks"]["compressed_postings"])
        self.assertTrue(
            evidence["compressed_postings"]["checks"]["differential_completeness"]
        )
        self.assertTrue(
            evidence["compressed_postings"]["checks"]["compressed_matches_sqlite"]
        )
