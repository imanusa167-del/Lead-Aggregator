from __future__ import annotations

import argparse
import io
import json
import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any, Callable

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase1.catalog import Catalog
from phase1.errors import IntegrityError, Phase1Error, RecoveryRequired, StorageError
from phase1.generation import sha256_file, validate_generation
from phase1.ids import canonical_json
from phase1.store import Phase1Store


def _seed(root: Path) -> Path:
    store = Phase1Store(root)
    try:
        store.ingest(
            io.BytesIO(b"email,name\nfirst@example.test,first\n"),
            "first.csv",
        )
        store.ingest(
            io.BytesIO(b"email,name\nsecond@example.test,second\n"),
            "second.csv",
        )
        pointer = json.loads((root / "CURRENT").read_text(encoding="utf-8"))
        return root / "generations" / pointer["generation_id"]
    finally:
        store.close()


def _load_manifest(generation_dir: Path) -> dict[str, Any]:
    return json.loads(
        (generation_dir / "manifest.json").read_text(encoding="utf-8")
    )


def _write_manifest(generation_dir: Path, manifest: dict[str, Any]) -> None:
    (generation_dir / "manifest.json").write_bytes(
        (canonical_json(manifest) + "\n").encode("utf-8")
    )


def _swap_index_bytes(root: Path, manifest: dict[str, Any]) -> None:
    first, second = manifest["segments"]
    first_item = next(
        item for item in first["files"] if item["path"].endswith("/index.sqlite3")
    )
    second_item = next(
        item for item in second["files"] if item["path"].endswith("/index.sqlite3")
    )
    first_path = root / first_item["path"]
    second_path = root / second_item["path"]
    first_bytes = first_path.read_bytes()
    second_bytes = second_path.read_bytes()
    first_path.write_bytes(second_bytes)
    second_path.write_bytes(first_bytes)
    for item in [
        *manifest["files"],
        *first["files"],
        *second["files"],
    ]:
        item_path = root / item["path"]
        item["byte_length"], item["sha256"] = sha256_file(item_path)


def _run_case(
    name: str,
    mutator: Callable[[Path, dict[str, Any]], None],
    expected_code: str,
) -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        generation_dir = _seed(root)
        manifest = _load_manifest(generation_dir)
        mutator(root, manifest)
        _write_manifest(generation_dir, manifest)
        actual_code = "NO_ERROR"
        try:
            validate_generation(generation_dir, storage_root=root)
        except IntegrityError as exc:
            actual_code = exc.code
        return {
            "case": name,
            "expected_code": expected_code,
            "actual_code": actual_code,
            "passed": actual_code == expected_code,
        }


def _build_evidence() -> dict[str, Any]:
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        generation_dir = _seed(root)
        baseline = True
        try:
            validate_generation(generation_dir, storage_root=root)
        except IntegrityError:
            baseline = False

    cases = [
        _run_case(
            "unknown-storage-format",
            lambda _root, manifest: manifest.__setitem__(
                "storage_format", "future-format"
            ),
            "invalid_manifest",
        ),
        _run_case(
            "malformed-nested-count",
            lambda _root, manifest: manifest.__setitem__(
                "row_count", {"not": "an integer"}
            ),
            "invalid_manifest",
        ),
        _run_case(
            "duplicate-artifact-path",
            lambda _root, manifest: manifest["files"][1].__setitem__(
                "path", manifest["files"][0]["path"]
            ),
            "invalid_manifest",
        ),
        _run_case(
            "per-import-count-mismatch",
            lambda _root, manifest: (
                manifest["imports"][0].__setitem__("row_count", 2),
                manifest["imports"][1].__setitem__("row_count", 0),
            ),
            "row_count_mismatch",
        ),
        _run_case(
            "schema-fingerprint-mismatch",
            lambda _root, manifest: (
                manifest["schemas"][
                    next(iter(manifest["schemas"]))
                ]["fields"][0].__setitem__("name", "tampered-name")
            ),
            "invalid_manifest",
        ),
        _run_case(
            "payload-index-swap",
            _swap_index_bytes,
            "index_payload_mismatch",
        ),
    ]
    passed = baseline and all(case["passed"] for case in cases)
    return {
        "phase": "3B-manifest-validation",
        "status": "PASS" if passed else "FAIL",
        "baseline_validated": baseline,
        "cases": cases,
        "checks": {
            "typed_manifest_rejection": all(
                case["actual_code"] == "invalid_manifest"
                for case in cases
                if case["expected_code"] == "invalid_manifest"
            ),
            "per_import_completeness": next(
                case["passed"]
                for case in cases
                if case["case"] == "per-import-count-mismatch"
            ),
            "logical_payload_index_binding": next(
                case["passed"]
                for case in cases
                if case["case"] == "payload-index-swap"
            ),
        },
        "limitations": [
            "This evidence validates process-level manifest and artifact checks only.",
            "Cross-process writer fencing and durable reader leases are covered by the combined Phase 3 concurrency evidence.",
            "Power-loss, native Windows durability, backup/restore, and capacity certificates remain unissued.",
        ],
    }


def _subprocess_environment(project_root: Path) -> dict[str, str]:
    current_pythonpath = os.environ.get("PYTHONPATH", "")
    return {
        **os.environ,
        "PYTHONPATH": (
            str(project_root)
            if not current_pythonpath
            else str(project_root) + os.pathsep + current_pythonpath
        ),
    }


def _build_concurrency_evidence() -> dict[str, Any]:
    project_root = Path(__file__).resolve().parents[1]
    cases: list[dict[str, Any]] = []

    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        seed_store = Phase1Store(root)
        seed_store.ingest(
            io.BytesIO(b"email,name\nold@example.test,Old\n"),
            "old.csv",
        )
        seed_store.close()
        marker = root / "writer-held"
        holder_script = """
import io
import sys
import time
from pathlib import Path

from phase1.store import Phase1Store


def fault_hook(name):
    if name == "publish.after_current_replace":
        Path(sys.argv[2]).write_text("held", encoding="utf-8")
        time.sleep(1.2)


Phase1Store(
    sys.argv[1],
    writer_lock_timeout_seconds=5.0,
    fault_hook=fault_hook,
).ingest(
    io.BytesIO(b"email,name\\nheld@example.test,Held\\n"),
    "held.csv",
)
"""
        holder = subprocess.Popen(
            [sys.executable, "-c", holder_script, str(root), str(marker)],
            cwd=project_root,
            env=_subprocess_environment(project_root),
        )
        deadline = time.monotonic() + 10
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        contender_script = """
import io
import json
import sys

from phase1.errors import Phase1Error
from phase1.store import Phase1Store


try:
    Phase1Store(sys.argv[1], writer_lock_timeout_seconds=0.1).ingest(
        io.BytesIO(b"email,name\\nblocked@example.test,Blocked\\n"),
        "blocked.csv",
    )
except Phase1Error as exc:
    print(json.dumps({"code": exc.code}))
    raise SystemExit(0)
raise SystemExit(2)
"""
        contender = subprocess.run(
            [sys.executable, "-c", contender_script, str(root)],
            cwd=project_root,
            env=_subprocess_environment(project_root),
            capture_output=True,
            text=True,
            check=False,
        )
        holder.wait(timeout=15)
        contender_code = "no-error"
        try:
            contender_code = json.loads(contender.stdout)["code"]
        except (json.JSONDecodeError, KeyError):
            pass
        cases.append(
            {
                "case": "cross-process-writer-lock",
                "holder_exit": holder.returncode,
                "contender_exit": contender.returncode,
                "contender_code": contender_code,
                "passed": (
                    holder.returncode == 0
                    and contender.returncode == 0
                    and contender_code == "writer_busy"
                ),
            }
        )

    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        catalog = Catalog(root / "cas")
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
        actual_code = "no-error"
        try:
            catalog.publish_generation(
                generation_id="gen-stale",
                manifest_hash="b" * 64,
                visible_import_ids=[],
                expected_parent_generation_id="gen-not-current",
                writer_epoch=second_epoch,
            )
        except StorageError as exc:
            actual_code = exc.code
        cases.append(
            {
                "case": "parent-generation-cas",
                "actual_code": actual_code,
                "passed": actual_code == "stale_writer",
            }
        )

    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        store = Phase1Store(root)
        imported = store.ingest(
            io.BytesIO(b"email,name\nheld@example.test,Held\n"),
            "held.csv",
        )
        generation_dir = root / "generations" / imported.generation_id
        marker = root / "reader-held"
        holder_script = """
import sys
import time
from pathlib import Path

from phase1.store import Phase1Store


store = Phase1Store(sys.argv[1], lease_ttl_seconds=5.0)
reader = store.manager.open(sys.argv[2])
Path(sys.argv[3]).write_text("held", encoding="utf-8")
time.sleep(1.2)
reader.close()
"""
        holder = subprocess.Popen(
            [
                sys.executable,
                "-c",
                holder_script,
                str(root),
                imported.generation_id,
                str(marker),
            ],
            cwd=project_root,
            env=_subprocess_environment(project_root),
        )
        deadline = time.monotonic() + 10
        while not marker.exists() and time.monotonic() < deadline:
            time.sleep(0.02)
        store.delete_import(imported.import_id)
        protected_while_held = generation_dir.exists()
        holder.wait(timeout=15)
        reclaimer = Phase1Store(root)
        try:
            reclaimer.manager.reclaim_unreferenced_generations()
        finally:
            reclaimer.close()
        store.close()
        reclaimed_after_close = not generation_dir.exists()
        cases.append(
            {
                "case": "durable-reader-lease",
                "holder_exit": holder.returncode,
                "protected_while_held": protected_while_held,
                "reclaimed_after_close": reclaimed_after_close,
                "passed": (
                    holder.returncode == 0
                    and protected_while_held
                    and reclaimed_after_close
                ),
            }
        )

    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory)
        store = Phase1Store(root, lease_ttl_seconds=0.1)
        store.ingest(
            io.BytesIO(b"email,name\nexpired@example.test,Expired\n"),
            "expired.csv",
        )
        reader = store.manager.open()
        time.sleep(0.25)
        actual_code = "no-error"
        try:
            list(reader.iter_records())
        except RecoveryRequired as exc:
            actual_code = exc.code
        finally:
            reader.close()
            store.close()
        cases.append(
            {
                "case": "expired-reader",
                "actual_code": actual_code,
                "passed": actual_code == "snapshot_expired",
            }
        )

    passed = all(case["passed"] for case in cases)
    return {
        "phase": "3C-concurrency",
        "status": "PASS" if passed else "FAIL",
        "cases": cases,
        "checks": {
            "cross_process_writer_lock": next(
                case["passed"]
                for case in cases
                if case["case"] == "cross-process-writer-lock"
            ),
            "parent_generation_cas": next(
                case["passed"]
                for case in cases
                if case["case"] == "parent-generation-cas"
            ),
            "durable_reader_lease": next(
                case["passed"]
                for case in cases
                if case["case"] == "durable-reader-lease"
            ),
            "snapshot_expiry": next(
                case["passed"]
                for case in cases
                if case["case"] == "expired-reader"
            ),
        },
        "limitations": [
            "This evidence covers process concurrency and lease expiry, not power loss.",
            "Native Windows replacement/allocation durability, backup/restore, and capacity certificates remain unissued.",
        ],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--pretty", action="store_true")
    args = parser.parse_args()
    evidence = _build_evidence()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(
            evidence,
            ensure_ascii=False,
            indent=2 if args.pretty else None,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    print(json.dumps({"status": evidence["status"], "output": str(args.output)}))
    return 0 if evidence["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
