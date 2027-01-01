from __future__ import annotations

import contextlib
import csv
import hashlib
import io
import json
import os
import platform
import shutil
import subprocess
import sys
import tempfile
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable, Iterator, Mapping, Sequence

from .contract import (
    Corpus,
    FieldSpec,
    FieldValue,
    ImportBundle,
    Presence,
    QueryRequest,
    Record,
    SchemaView,
    SearchMode,
    SearchResponse,
    canonical_json,
)
from .corpus import load_corpus, load_query_cases
from .evidence import run_phase0_evidence
from .manifest import validate_fixture_manifest
from .oracle import ReferenceOracle


HARD_LIMIT_BYTES = 50_000_000_000
SLICE0_SCHEMA_VERSION = "slice0-baseline-1"

CATEGORY_NAMES = (
    "originals",
    "provenance",
    "canonical_payload",
    "catalog_metadata",
    "exact_index",
    "token_index",
    "prefix_index",
    "tombstone",
    "scratch",
    "wal_journal_shm",
    "backup",
    "package_runtime",
    "orphan",
    "unclassified",
)


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _sha256_json(value: Any) -> str:
    return _sha256_bytes((canonical_json(value) + "\n").encode("utf-8"))


def _windows_allocation_bytes(path: Path) -> int | None:
    """Return NTFS allocation size when the native API is available.

    The fallback is deliberately explicit. A logical-size fallback is useful
    for diagnostics, but it must not silently become a capacity certificate.
    """

    if os.name != "nt":
        return None
    try:
        import ctypes
        from ctypes import wintypes

        class FileStandardInfo(ctypes.Structure):
            _fields_ = [
                ("allocation_size", ctypes.c_longlong),
                ("end_of_file", ctypes.c_longlong),
                ("number_of_links", wintypes.DWORD),
                ("delete_pending", wintypes.BOOL),
                ("directory", wintypes.BOOL),
            ]

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        create_file = kernel32.CreateFileW
        create_file.argtypes = [
            wintypes.LPCWSTR,
            wintypes.DWORD,
            wintypes.DWORD,
            ctypes.c_void_p,
            wintypes.DWORD,
            wintypes.DWORD,
            wintypes.HANDLE,
        ]
        create_file.restype = wintypes.HANDLE
        get_info = kernel32.GetFileInformationByHandleEx
        get_info.argtypes = [
            wintypes.HANDLE,
            wintypes.INT,
            ctypes.c_void_p,
            wintypes.DWORD,
        ]
        get_info.restype = wintypes.BOOL
        close_handle = kernel32.CloseHandle
        close_handle.argtypes = [wintypes.HANDLE]
        close_handle.restype = wintypes.BOOL

        handle = create_file(
            str(path),
            0x80000000,  # GENERIC_READ
            0x00000001 | 0x00000002 | 0x00000004,  # share read/write/delete
            None,
            3,  # OPEN_EXISTING
            0x00000080,  # FILE_ATTRIBUTE_NORMAL
            None,
        )
        invalid = wintypes.HANDLE(-1).value
        if handle == invalid:
            return None
        try:
            info = FileStandardInfo()
            ok = get_info(
                handle,
                1,  # FileStandardInfo
                ctypes.byref(info),
                ctypes.sizeof(info),
            )
            if not ok:
                return None
            return max(0, int(info.allocation_size))
        finally:
            close_handle(handle)
    except (AttributeError, OSError, TypeError, ValueError):
        return None


def _allocated_bytes(path: Path, stat_result: os.stat_result) -> tuple[int, str]:
    native = _windows_allocation_bytes(path)
    if native is not None:
        return native, "windows-native"
    blocks = getattr(stat_result, "st_blocks", 0)
    if blocks:
        return int(blocks) * 512, "posix-st_blocks"
    if os.name != "nt" and int(stat_result.st_size) == 0:
        return 0, "posix-st_blocks"
    if os.name == "nt":
        cluster = 4096
        size = int(stat_result.st_size)
        return ((size + cluster - 1) // cluster) * cluster, "logical-fallback"
    return int(stat_result.st_size), "logical-fallback"


def _classify_path(relative: Path, root_label: str, *, is_link: bool = False) -> str:
    if is_link:
        return "orphan"
    if root_label == "backup":
        return "backup"
    if root_label == "restore":
        return "scratch"

    parts = tuple(part.casefold() for part in relative.parts)
    name = relative.name.casefold()
    suffix = relative.suffix.casefold()

    if name.endswith(("-wal", "-shm", "-journal")) or any(
        marker in name for marker in ("-wal.", "-shm.", "-journal.")
    ):
        return "wal_journal_shm"
    if "tombstone" in name or "tombstones" in parts:
        return "tombstone"
    if "backups" in parts or "backup" in parts:
        return "backup"
    if "provenance" in parts or "provenance" in name:
        return "provenance"
    if name in {"current", "cursor.key", "manifest.json"} or "catalog" in parts:
        return "catalog_metadata"
    if "locks" in parts or "leases" in parts or "validation-certs" in parts:
        return "catalog_metadata"
    if "logs" in parts or "cache" in parts or "runtime" in parts:
        return "package_runtime"
    if "scratch" in parts or "compaction" in parts or "sort-runs" in parts:
        return "scratch"
    if "staging" in parts:
        if name.startswith("source-") or suffix in {
            ".csv",
            ".tsv",
            ".txt",
            ".json",
            ".jsonl",
            ".xlsx",
            ".xls",
            ".sql",
            ".db",
            ".sqlite",
            ".sqlite3",
            ".zip",
            ".tar",
            ".gz",
        }:
            return "originals"
        return "scratch"
    if "orphan" in parts or name.startswith("orphan-"):
        return "orphan"
    if name.startswith(".") or suffix in {".tmp", ".partial", ".part"}:
        return "scratch"
    if suffix == ".lcr" or "payload" in name:
        return "canonical_payload"
    if "postings" in name or "token" in parts or "fts" in name:
        return "token_index"
    if suffix in {".c4", ".sqlite3"} or "exact" in parts or "index" in name:
        return "exact_index"
    if "prefix" in parts or "prefix" in name:
        return "prefix_index"
    if "original" in parts or name.startswith("source-"):
        return "originals"
    return "unclassified"


@dataclass(frozen=True, slots=True)
class LedgerFile:
    path: str
    category: str
    logical_bytes: int
    allocated_bytes: int
    allocation_mode: str
    root_label: str
    is_link: bool = False


@dataclass(frozen=True, slots=True)
class LedgerSnapshot:
    files: tuple[LedgerFile, ...]
    total_logical_bytes: int
    total_allocated_bytes: int
    unknown_allocated_bytes: int
    orphan_allocated_bytes: int
    allocation_modes: tuple[str, ...]
    complete: bool
    captured_at: str
    volume: dict[str, dict[str, int]]
    volume_delta_bytes: int | None = None
    physical_high_water_bytes: int | None = None
    racy_paths: int = 0

    @property
    def by_category(self) -> dict[str, int]:
        values = {category: 0 for category in CATEGORY_NAMES if category != "orphan"}
        for item in self.files:
            values[item.category] = values.get(item.category, 0) + item.allocated_bytes
        if self.orphan_allocated_bytes:
            values["orphan"] = self.orphan_allocated_bytes
        return values

    def to_json(self) -> dict[str, Any]:
        return {
            "captured_at": self.captured_at,
            "total_logical_bytes": self.total_logical_bytes,
            "total_allocated_bytes": self.total_allocated_bytes,
            "physical_high_water_bytes": (
                self.physical_high_water_bytes
                if self.physical_high_water_bytes is not None
                else self.total_allocated_bytes
            ),
            "volume_delta_bytes": self.volume_delta_bytes,
            "unknown_allocated_bytes": self.unknown_allocated_bytes,
            "orphan_allocated_bytes": self.orphan_allocated_bytes,
            "allocation_modes": list(self.allocation_modes),
            "measurement_complete": self.complete,
            "racy_paths": self.racy_paths,
            "by_category": self.by_category,
            "volume": self.volume,
            "files": [
                {
                    "path": item.path,
                    "root_label": item.root_label,
                    "category": item.category,
                    "logical_bytes": item.logical_bytes,
                    "allocated_bytes": item.allocated_bytes,
                    "allocation_mode": item.allocation_mode,
                    "is_link": item.is_link,
                }
                for item in self.files
            ],
        }


def _iter_files(root: Path) -> Iterator[tuple[Path, bool]]:
    if not root.exists():
        return

    def raise_walk_error(error: OSError) -> None:
        raise error

    for current, directories, files in os.walk(
        root,
        topdown=True,
        onerror=raise_walk_error,
        followlinks=False,
    ):
        current_path = Path(current)
        kept_directories: list[str] = []
        for directory in sorted(directories):
            candidate = current_path / directory
            if candidate.is_symlink():
                yield candidate, True
            else:
                kept_directories.append(directory)
        directories[:] = kept_directories
        for filename in sorted(files):
            candidate = current_path / filename
            yield candidate, candidate.is_symlink()


def measure_roots(
    roots: Mapping[str, str | Path],
    *,
    volume_baselines: Mapping[str, int] | None = None,
) -> LedgerSnapshot:
    """Measure every application-owned file without following links.

    `roots` lets the high-water tracer include data, backup and restore
    volumes in one snapshot. Unknown and orphan objects remain charged and
    make the measurement incomplete instead of being silently ignored.
    """

    measurements: list[LedgerFile] = []
    volume: dict[str, dict[str, int]] = {}
    modes: set[str] = set()
    physical_allocations: set[tuple[int, int]] = set()
    racy_paths = 0
    for root_label, raw_root in roots.items():
        root = Path(raw_root)
        if root.exists():
            try:
                usage = shutil.disk_usage(root)
                volume[root_label] = {
                    "total_bytes": int(usage.total),
                    "used_bytes": int(usage.used),
                    "free_bytes": int(usage.free),
                }
            except OSError:
                pass
        if not root.exists():
            continue
        try:
            paths = _iter_files(root)
            for path, is_link in paths:
                try:
                    stat_result = path.lstat()
                except FileNotFoundError:
                    # A writer may seal/rename/delete a temporary file between
                    # directory enumeration and lstat. It is not an unknown
                    # object; the next sample observes the durable state.
                    racy_paths += 1
                    continue
                except OSError:
                    measurements.append(
                        LedgerFile(
                            path=f"{root_label}/{path.relative_to(root).as_posix()}",
                            category="unclassified",
                            logical_bytes=0,
                            allocated_bytes=0,
                            allocation_mode="unreadable",
                            root_label=root_label,
                        )
                    )
                    modes.add("unreadable")
                    continue
                relative = path.relative_to(root)
                if is_link:
                    allocated, mode = _allocated_bytes(path, stat_result)
                    logical = int(stat_result.st_size)
                else:
                    allocated, mode = _allocated_bytes(path, stat_result)
                    logical = int(stat_result.st_size)
                    physical_key = (
                        int(getattr(stat_result, "st_dev", 0)),
                        int(getattr(stat_result, "st_ino", 0)),
                    )
                    if int(getattr(stat_result, "st_nlink", 1)) > 1:
                        if physical_key in physical_allocations:
                            allocated = 0
                            mode = f"{mode}-shared"
                        else:
                            physical_allocations.add(physical_key)
                modes.add(mode)
                category = _classify_path(relative, root_label, is_link=is_link)
                display_path = f"{root_label}/{relative.as_posix()}"
                measurements.append(
                    LedgerFile(
                        path=display_path,
                        category=category,
                        logical_bytes=logical,
                        allocated_bytes=allocated,
                        allocation_mode=mode,
                        root_label=root_label,
                        is_link=is_link,
                    )
                )
        except OSError as exc:
            measurements.append(
                LedgerFile(
                    path=f"{root_label}/<unreadable:{type(exc).__name__}>",
                    category="unclassified",
                    logical_bytes=0,
                    allocated_bytes=0,
                    allocation_mode="unreadable",
                    root_label=root_label,
                )
            )
            modes.add("unreadable")

    total_logical = sum(item.logical_bytes for item in measurements)
    total_allocated = sum(item.allocated_bytes for item in measurements)
    unknown = sum(
        item.allocated_bytes
        for item in measurements
        if item.category == "unclassified"
    )
    orphan = sum(
        item.allocated_bytes
        for item in measurements
        if item.category == "orphan"
    )
    has_links = any(item.is_link for item in measurements)
    volume_delta: int | None = None
    if volume_baselines is not None:
        deltas: list[int] = []
        for label, values in volume.items():
            baseline = volume_baselines.get(label)
            if baseline is not None:
                deltas.append(max(0, values["used_bytes"] - int(baseline)))
        volume_delta = sum(deltas)
    physical = total_allocated
    if volume_delta is not None:
        physical = max(physical, volume_delta)
    complete = (
        unknown == 0
        and orphan == 0
        and not has_links
        and "logical-fallback" not in modes
        and "unreadable" not in modes
        and "symlink" not in modes
        and racy_paths == 0
    )
    return LedgerSnapshot(
        files=tuple(sorted(measurements, key=lambda item: item.path)),
        total_logical_bytes=total_logical,
        total_allocated_bytes=total_allocated,
        unknown_allocated_bytes=unknown,
        orphan_allocated_bytes=orphan,
        allocation_modes=tuple(sorted(modes)),
        complete=complete,
        captured_at=_utc_now(),
        volume=volume,
        volume_delta_bytes=volume_delta,
        physical_high_water_bytes=physical,
        racy_paths=racy_paths,
    )


class HighWaterTracer:
    """Sample application-owned storage while a named operation is running."""

    def __init__(
        self,
        roots: Mapping[str, str | Path],
        *,
        sample_interval_seconds: float = 0.02,
        volume_baselines: Mapping[str, int] | None = None,
    ):
        if sample_interval_seconds <= 0:
            raise ValueError("sample_interval_seconds must be positive")
        self.roots = dict(roots)
        self.sample_interval_seconds = float(sample_interval_seconds)
        self.volume_baselines = dict(volume_baselines or {})
        self._samples: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._thread: threading.Thread | None = None
        self._stop = threading.Event()

    def sample(self, phase: str) -> LedgerSnapshot:
        snapshot = measure_roots(
            self.roots,
            volume_baselines=self.volume_baselines,
        )
        # A filesystem-only sample can race a writer that has just renamed
        # and removed a temporary file. Retry transient racy enumeration so
        # ordinary staging churn does not turn an otherwise complete receipt
        # into a flaky failure. Unknown, orphan and unreadable bytes remain
        # hard failures in the returned snapshot.
        for _ in range(2):
            if snapshot.complete or snapshot.racy_paths == 0:
                break
            time.sleep(min(0.005, self.sample_interval_seconds))
            snapshot = measure_roots(
                self.roots,
                volume_baselines=self.volume_baselines,
            )
        item = {
            "phase": str(phase),
            "captured_at": snapshot.captured_at,
            "physical_high_water_bytes": (
                snapshot.physical_high_water_bytes
                or snapshot.total_allocated_bytes
            ),
            "total_allocated_bytes": snapshot.total_allocated_bytes,
            "unknown_allocated_bytes": snapshot.unknown_allocated_bytes,
            "orphan_allocated_bytes": snapshot.orphan_allocated_bytes,
            "measurement_complete": snapshot.complete,
            "allocation_modes": list(snapshot.allocation_modes),
            "racy_paths": snapshot.racy_paths,
            "by_category": snapshot.by_category,
        }
        with self._lock:
            self._samples.append(item)
        return snapshot

    def _run_sampler(self, phase: str) -> None:
        while not self._stop.wait(self.sample_interval_seconds):
            try:
                self.sample(phase)
            except OSError:
                # The final sample records the state if a transient filesystem
                # race made one polling sample unavailable.
                continue

    @contextlib.contextmanager
    def phase(self, name: str) -> Iterator[None]:
        phase = str(name)
        self.sample(f"{phase}:start")
        self._stop.clear()
        self._thread = threading.Thread(
            target=self._run_sampler,
            args=(phase,),
            name=f"slice0-storage-{phase}",
            daemon=True,
        )
        self._thread.start()
        try:
            yield
        finally:
            self._stop.set()
            if self._thread is not None:
                # Do not let a filesystem walk escape into the next phase or
                # into TemporaryDirectory cleanup. A sampler that is still
                # walking owns live file handles and must finish first.
                self._thread.join()
            self._thread = None
            self.sample(f"{phase}:end")

    def report(self) -> dict[str, Any]:
        with self._lock:
            samples = list(self._samples)
        phases: dict[str, dict[str, Any]] = {}
        for sample in samples:
            phase = str(sample["phase"]).split(":", 1)[0]
            current = phases.setdefault(
                phase,
                {
                    "sample_count": 0,
                    "operational_high_water_bytes": 0,
                    "max_total_allocated_bytes": 0,
                    "max_unknown_allocated_bytes": 0,
                    "max_orphan_allocated_bytes": 0,
                    "measurement_complete": True,
                    "last_measurement_complete": False,
                    "last_allocation_modes": [],
                },
            )
            current["sample_count"] += 1
            current["operational_high_water_bytes"] = max(
                current["operational_high_water_bytes"],
                int(sample["physical_high_water_bytes"]),
            )
            current["max_total_allocated_bytes"] = max(
                current["max_total_allocated_bytes"],
                int(sample["total_allocated_bytes"]),
            )
            current["max_unknown_allocated_bytes"] = max(
                current["max_unknown_allocated_bytes"],
                int(sample["unknown_allocated_bytes"]),
            )
            current["max_orphan_allocated_bytes"] = max(
                current["max_orphan_allocated_bytes"],
                int(sample["orphan_allocated_bytes"]),
            )
            current["measurement_complete"] &= bool(
                sample["measurement_complete"]
            )
            current["last_measurement_complete"] = bool(
                sample["measurement_complete"]
            )
            current["last_allocation_modes"] = list(
                sample.get("allocation_modes", ())
            )
        global_high_water = max(
            (int(sample["physical_high_water_bytes"]) for sample in samples),
            default=0,
        )
        return {
            "sample_count": len(samples),
            "operational_high_water_bytes": global_high_water,
            "unclassified_allocated_bytes": max(
                (int(sample["unknown_allocated_bytes"]) for sample in samples),
                default=0,
            ),
            "orphan_allocated_bytes": max(
                (int(sample["orphan_allocated_bytes"]) for sample in samples),
                default=0,
            ),
            "racy_path_samples": sum(
                int(sample.get("racy_paths", 0)) for sample in samples
            ),
            "measurement_complete": all(
                bool(sample["measurement_complete"]) for sample in samples
            ),
            "stable_measurement_complete": all(
                bool(value["last_measurement_complete"])
                for value in phases.values()
            ),
            "stable_allocation_modes": sorted(
                {
                    mode
                    for value in phases.values()
                    for mode in value["last_allocation_modes"]
                }
            ),
            "phases": phases,
            "samples": samples,
        }


def _process_resource_snapshot() -> dict[str, Any]:
    result: dict[str, Any] = {
        "captured_at": _utc_now(),
        "process_time_seconds": time.process_time(),
        "rss_bytes": None,
        "minor_page_faults": None,
        "major_page_faults": None,
        "read_bytes": None,
        "write_bytes": None,
        "measurement_status": "PARTIAL",
    }
    try:
        import resource

        usage = resource.getrusage(resource.RUSAGE_SELF)
        rss = int(usage.ru_maxrss)
        if sys.platform == "darwin":
            rss_bytes = rss
        else:
            rss_bytes = rss * 1024
        result.update(
            {
                "rss_bytes": rss_bytes,
                "minor_page_faults": int(usage.ru_minflt),
                "major_page_faults": int(usage.ru_majflt),
            }
        )
    except (ImportError, OSError, AttributeError):
        pass
    proc_io = Path("/proc/self/io")
    if proc_io.is_file():
        try:
            values: dict[str, int] = {}
            for line in proc_io.read_text(encoding="utf-8").splitlines():
                key, _, raw = line.partition(":")
                if key in {"read_bytes", "write_bytes"}:
                    values[key] = int(raw.strip())
            result.update(values)
        except (OSError, ValueError):
            pass
    result["measurement_status"] = (
        "PASS"
        if result["rss_bytes"] is not None
        else "UNAVAILABLE"
    )
    return result


def _tree_digest(root: Path) -> str | None:
    if not root.is_dir():
        return None
    digest = hashlib.sha256()
    ignored_parts = {".git", "__pycache__", "artifacts", "coverage", "dist"}
    for path in sorted(root.rglob("*")):
        if not path.is_file() or any(part in ignored_parts for part in path.parts):
            continue
        if path.suffix in {".pyc", ".pyo"}:
            continue
        relative = path.relative_to(root).as_posix().encode("utf-8")
        digest.update(len(relative).to_bytes(8, "big"))
        digest.update(relative)
        try:
            with path.open("rb") as handle:
                while True:
                    chunk = handle.read(1024 * 1024)
                    if not chunk:
                        break
                    digest.update(chunk)
        except OSError:
            return None
    return digest.hexdigest()


def runtime_metadata(project_root: str | Path | None = None) -> dict[str, Any]:
    root = Path(project_root) if project_root is not None else None
    filesystem: dict[str, Any] = {}
    if root is not None:
        statvfs = getattr(os, "statvfs", None)
        if callable(statvfs):
            try:
                value = statvfs(root)
                filesystem = {
                    "block_size": int(value.f_frsize or value.f_bsize),
                    "fragment_size": int(value.f_frsize),
                    "blocks_total": int(value.f_blocks),
                    "blocks_available": int(value.f_bavail),
                    "filesystem_measurement": "posix_statvfs",
                }
            except OSError:
                filesystem = {"filesystem_measurement": "UNAVAILABLE"}
        else:
            # Windows has no os.statvfs. Keep the runtime evidence useful
            # without pretending that volume free space is per-file NTFS
            # allocation accounting. The ledger's native allocation adapter
            # remains the authority for file sizes.
            try:
                usage = shutil.disk_usage(root)
                filesystem = {
                    "bytes_total": int(usage.total),
                    "bytes_free": int(usage.free),
                    "bytes_available": int(usage.free),
                    "bytes_used": max(0, int(usage.total - usage.free)),
                    "filesystem_measurement": (
                        "windows_disk_usage"
                        if os.name == "nt"
                        else "disk_usage_fallback"
                    ),
                }
            except OSError:
                filesystem = {"filesystem_measurement": "UNAVAILABLE"}
    git_commit: str | None = None
    if root is not None and (root / ".git").exists():
        try:
            completed = subprocess.run(
                ["git", "rev-parse", "HEAD"],
                cwd=root,
                check=False,
                capture_output=True,
                text=True,
                timeout=2,
            )
            if completed.returncode == 0:
                git_commit = completed.stdout.strip() or None
        except (OSError, subprocess.SubprocessError):
            git_commit = None
    return {
        "captured_at": _utc_now(),
        "python": platform.python_version(),
        "python_implementation": platform.python_implementation(),
        "platform": platform.platform(),
        "system": platform.system(),
        "release": platform.release(),
        "machine": platform.machine(),
        "processor": platform.processor(),
        "hostname": platform.node(),
        "cpu_count": os.cpu_count(),
        "filesystem": filesystem,
        "project_tree_sha256": _tree_digest(root) if root is not None else None,
        "git_commit": git_commit,
    }


def _request_from_case(case: Mapping[str, Any]) -> QueryRequest:
    return QueryRequest(
        query=str(case.get("query", "")),
        mode=SearchMode(case.get("mode", "auto")),
        fields=tuple(str(item) for item in case.get("fields", ())),
        limit=int(case.get("limit", 50)),
    )


def _all_pages(
    search: Callable[[QueryRequest], SearchResponse],
    request: QueryRequest,
) -> tuple[SearchResponse, list[Any]]:
    first = search(request)
    if not first.complete:
        return first, []
    responses = [first]
    results = list(first.results)
    while responses[-1].next_cursor:
        previous = responses[-1]
        next_request = QueryRequest(
            query=request.query,
            mode=request.mode,
            fields=request.fields,
            limit=request.limit,
            cursor=previous.next_cursor,
            generation_id=request.generation_id,
        )
        next_response = search(next_request)
        responses.append(next_response)
        if not next_response.complete:
            return next_response, results
        results.extend(next_response.results)
    return responses[-1], results


def _semantic_signature(
    results: Sequence[Any],
    *,
    identity_resolver: Callable[[Any], str] | None = None,
) -> list[dict[str, Any]]:
    return [
        {
            "identity": (
                identity_resolver(item) if identity_resolver is not None else None
            ),
            "row_ordinal": int(item.row_ordinal),
            "display_values": [
                [str(name), str(value)] for name, value in item.display_values
            ],
        }
        for item in results
    ]


class QueryTraceRunner:
    """Differential query harness: reference oracle versus a search adapter."""

    def __init__(self, *, warm_iterations: int = 2):
        if warm_iterations < 0:
            raise ValueError("warm_iterations must be non-negative")
        self.warm_iterations = int(warm_iterations)

    def run_pair(
        self,
        oracle: ReferenceOracle,
        search: Callable[[QueryRequest], SearchResponse],
        cases: Sequence[Mapping[str, Any]],
        *,
        production_identity_resolver: Callable[[Any], str] | None = None,
    ) -> dict[str, Any]:
        traces: list[dict[str, Any]] = []
        for case in cases:
            request = _request_from_case(case)
            query_digest = _sha256_json(
                {
                    "query": request.query,
                    "mode": request.mode.value,
                    "fields": list(request.fields),
                    "limit": request.limit,
                }
            )

            oracle_start = time.perf_counter_ns()
            oracle_response, oracle_results = _all_pages(oracle.search, request)
            oracle_cold_ns = time.perf_counter_ns() - oracle_start
            oracle_warm_ns: list[int] = []
            for _ in range(self.warm_iterations):
                start = time.perf_counter_ns()
                _all_pages(oracle.search, request)
                oracle_warm_ns.append(time.perf_counter_ns() - start)

            production_start = time.perf_counter_ns()
            production_response, production_results = _all_pages(search, request)
            production_cold_ns = time.perf_counter_ns() - production_start
            production_warm_ns: list[int] = []
            for _ in range(self.warm_iterations):
                start = time.perf_counter_ns()
                _all_pages(search, request)
                production_warm_ns.append(time.perf_counter_ns() - start)

            expected_error = case.get("expected_error")
            if expected_error is not None:
                parity = (
                    oracle_response.error_code == expected_error
                    and production_response.error_code == expected_error
                )
            else:
                oracle_signature = _semantic_signature(
                    oracle_results,
                    identity_resolver=lambda item: (
                        f"{oracle.corpus.import_by_id(item.import_id).sequence}:"
                        f"{oracle.corpus.import_by_id(item.import_id).source_label}"
                    ),
                )
                production_signature = _semantic_signature(
                    production_results,
                    identity_resolver=(
                        production_identity_resolver
                        or (lambda item: item.source_label or item.import_id)
                    ),
                )
                expected_ids = list(case.get("expected_occurrence_ids", ()))
                expected_id_check = (
                    not expected_ids
                    or [item.occurrence_id for item in oracle_results] == expected_ids
                )
                parity = (
                    oracle_response.complete
                    and production_response.complete
                    and oracle_response.total == production_response.total
                    and oracle_signature == production_signature
                    and expected_id_check
                )
            oracle_payload = {
                "complete": oracle_response.complete,
                "error_code": oracle_response.error_code,
                "total": oracle_response.total,
                "signature": _semantic_signature(
                    oracle_results,
                    identity_resolver=lambda item: (
                        f"{oracle.corpus.import_by_id(item.import_id).sequence}:"
                        f"{oracle.corpus.import_by_id(item.import_id).source_label}"
                    ),
                ),
            }
            production_payload = {
                "complete": production_response.complete,
                "error_code": production_response.error_code,
                "total": production_response.total,
                "signature": _semantic_signature(
                    production_results,
                    identity_resolver=(
                        production_identity_resolver
                        or (lambda item: item.source_label or item.import_id)
                    ),
                ),
            }
            traces.append(
                {
                    "id": str(case.get("id", query_digest[:12])),
                    "query_sha256": _sha256_bytes(request.query.encode("utf-8")),
                    "mode": request.mode.value,
                    "limit": request.limit,
                    "oracle": {
                        "digest": _sha256_json(oracle_payload),
                        "cold_ns": oracle_cold_ns,
                        "warm_ns": oracle_warm_ns,
                        "payload": oracle_payload,
                    },
                    "production": {
                        "digest": _sha256_json(production_payload),
                        "cold_ns": production_cold_ns,
                        "warm_ns": production_warm_ns,
                        "payload": production_payload,
                    },
                    "parity": parity,
                }
            )
        return {
            "status": "PASS" if all(item["parity"] for item in traces) else "FAIL",
            "query_cases": len(traces),
            "query_failures": sum(1 for item in traces if not item["parity"]),
            "traces": traces,
        }


def _synthetic_profile(
    profile: str,
    count: int,
    *,
    query_limit: int | None = None,
) -> tuple[Corpus, bytes, list[dict[str, Any]]]:
    fields = (
        FieldSpec("field-name", "name", "name", searchable_modes=("token", "prefix")),
        FieldSpec(
            "field-email",
            "email",
            "email",
            exact_profile="email",
            searchable_modes=("exact", "token", "prefix"),
        ),
        FieldSpec(
            "field-phone",
            "phone",
            "phone",
            exact_profile="phone",
            searchable_modes=("exact",),
        ),
        FieldSpec(
            "field-city",
            "city",
            "city",
            exact_profile="city",
            searchable_modes=("exact", "token", "prefix"),
            city_aliases=(("Moscow", "geo:ru:moscow"), ("Москва", "geo:ru:moscow")),
        ),
        FieldSpec(
            "field-birth-year",
            "birth_year",
            "birth_year",
            exact_profile="year",
            searchable_modes=("exact", "token"),
        ),
        FieldSpec(
            "field-external-id",
            "external_id",
            "identifier",
            exact_profile="identifier",
            searchable_modes=("exact", "token", "prefix"),
        ),
        FieldSpec(
            "field-notes",
            "notes",
            "notes",
            searchable_modes=("token", "prefix"),
        ),
    )
    schema = SchemaView(fields)
    rows: list[dict[str, str]] = []
    records: list[Record] = []
    for index in range(count):
        if profile == "repetitive":
            row = {
                "name": ("Ivan Ivanov" if index % 3 == 0 else "Maria Li"),
                "email": f"repeat-{index % 8:02d}@example.test",
                "phone": f"+7900000{index % 8:04d}",
                "city": "Moscow" if index % 2 == 0 else "Berlin",
                "birth_year": str(1927 + index % 4),
                "external_id": f"REP-{index % 16:04d}",
                "notes": "repeat marker 東京",
            }
        else:
            row = {
                "name": f"Person {index:08d}",
                "email": f"unique-{index:08d}@example.test",
                "phone": f"+790{index:08d}",
                "city": "Moscow" if index % 2 == 0 else "Berlin",
                "birth_year": str(1927 + index % 70),
                "external_id": f"UNQ-{index:012d}",
                "notes": f"unique note {index:08d} 東京",
            }
        rows.append(row)
        records.append(
            Record(
                occurrence_id=f"occ-{profile}-{index}",
                canonical_record_id=f"rec-{profile}-{index}",
                import_id=f"imp-{profile}",
                row_ordinal=index,
                schema_fp=f"schema-{profile}-v1",
                fields=tuple(
                    (
                        field.name,
                        FieldValue(Presence.VALUE, raw=row[field.name], display=row[field.name]),
                    )
                    for field in fields
                ),
            )
        )
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=[field.name for field in fields], lineterminator="\n")
    writer.writeheader()
    writer.writerows(rows)
    source = output.getvalue().encode("utf-8")
    bundle = ImportBundle(
        import_id=f"imp-{profile}",
        source_id=f"src-{profile}",
        source_label=f"{profile}.csv",
        source_digest=f"sha256:{_sha256_bytes(source)}",
        schema_fp=f"schema-{profile}-v1",
        sequence=1,
        fields=schema,
        records=tuple(records),
    )
    corpus = Corpus(
        corpus_id=f"slice0-{profile}-v1",
        version="1.0.0",
        schema=schema,
        imports=(bundle,),
    )
    first = rows[0]
    name_prefix = first["name"].split()[0][:3] + "*"
    limit = int(query_limit) if query_limit is not None else 7
    if limit < 1:
        raise ValueError("query_limit must be positive")
    cases = [
        {
            "id": "exact-email",
            "mode": "exact",
            "query": first["email"],
            "fields": ["email"],
            "limit": limit,
        },
        {
            "id": "token-name",
            "mode": "token",
            "query": first["name"].split()[0],
            "fields": ["name"],
            "limit": limit,
        },
        {
            "id": "prefix-name",
            "mode": "prefix",
            "query": name_prefix,
            "fields": ["name"],
            "limit": limit,
        },
        {
            "id": "exact-identifier",
            "mode": "exact",
            "query": first["external_id"],
            "fields": ["external_id"],
            "limit": limit,
        },
        {
            "id": "auto-mixed",
            "mode": "auto",
            "query": f'{first["name"].split()[0]} {first["birth_year"]} {first["city"]}',
            "limit": limit,
        },
    ]
    return corpus, source, cases


def _adversarial_source_summary() -> dict[str, Any]:
    source = (
        b"Name,Name,,email,notes\n"
        b"A,Alias,,a@example.test,\"line\n"
        b"two\"\n"
        b"B,Alias,,b@example.test,\xff\n"
    )
    return {
        "profile": "adversarial-v1",
        "status": "PREPARED_NOT_IMPORTED",
        "raw_bytes": len(source),
        "raw_sha256": _sha256_bytes(source),
        "covered_cases": [
            "duplicate_headers",
            "empty_header",
            "quoted_newline",
            "invalid_utf8",
        ],
        "production_import": "NOT_RUN_IN_SLICE0",
    }


def run_production_profile(
    profile: str,
    *,
    count: int,
    warm_iterations: int,
    storage_format: str = "segments-v1",
    query_limit: int | None = None,
) -> dict[str, Any]:
    from phase1.backup import create_backup, restore_backup
    from phase1.store import Phase1Store

    if profile not in {"repetitive", "near_unique"}:
        raise ValueError(
            "profile must be repetitive or near_unique"
        )
    if count <= 0:
        raise ValueError("count must be positive")
    if warm_iterations < 0:
        raise ValueError("warm_iterations must be non-negative")
    if query_limit is not None and (
        not isinstance(query_limit, int)
        or isinstance(query_limit, bool)
        or query_limit < 1
        or query_limit > 500
    ):
        raise ValueError("query_limit must be an integer between 1 and 500")

    corpus, source, cases = _synthetic_profile(
        profile,
        count,
        query_limit=query_limit,
    )
    oracle = ReferenceOracle(corpus)
    with tempfile.TemporaryDirectory(prefix=f"lead-aggregator-slice0-{profile}-") as temp_dir:
        workspace = Path(temp_dir)
        data_root = workspace / "data"
        backup_root = workspace / "backup"
        restore_root = workspace / "restore"
        tracer = HighWaterTracer(
            {
                "data": data_root,
                "backup": backup_root,
                "restore": restore_root,
            }
        )
        tracer.sample("before")
        store: Any | None = None
        restored_store: Any | None = None
        imported: Any | None = None
        verified: dict[str, Any] | None = None
        try:
            with tracer.phase("import"):
                store = Phase1Store(
                    data_root,
                    storage_format=storage_format,
                )
                tracer.sample("index:start")
                imported = store.ingest(
                    io.BytesIO(source),
                    f"{profile}.csv",
                )
                tracer.sample("index:end")
            with tracer.phase("verify"):
                verified = store.verify()
            with tracer.phase("query"):
                query_trace = QueryTraceRunner(
                    warm_iterations=warm_iterations,
                ).run_pair(
                    oracle,
                    store.search,
                    cases,
                    production_identity_resolver=lambda item: (
                        f"1:{item.source_label or item.import_id}"
                    ),
                )
            store.close()
            store = None

            backup_path = backup_root / f"{profile}.lagb"
            with tracer.phase("backup"):
                backup = create_backup(data_root, backup_path)
            with tracer.phase("restore"):
                restored_result = restore_backup(backup_path, restore_root)
                restored_store = Phase1Store(
                    restore_root,
                    storage_format=storage_format,
                )
                restored_verify = restored_store.verify()
                restored_store.close()
                restored_store = None
            tracer.sample("after")
            high_water = tracer.report()
            final_ledger = measure_roots({"data": data_root})
            checks = {
                "row_count": imported is not None
                and int(imported.records_count) == count,
                "query_parity": query_trace["status"] == "PASS",
                "manifest_verified": verified is not None
                and verified.get("status") == "PASS",
                "ledger_complete": final_ledger.complete,
                "backup_restore": (
                    backup.current_generation_id
                    == restored_result.current_generation_id
                    and restored_verify.get("status") == "PASS"
                    and restored_verify.get("manifest")
                    == verified.get("manifest")
                ),
                "high_water_accounted": (
                    high_water["unclassified_allocated_bytes"] == 0
                    and high_water["orphan_allocated_bytes"] == 0
                    and high_water.get("stable_measurement_complete", False)
                    and not any(
                        "unreadable" in mode
                        for mode in high_water.get(
                            "stable_allocation_modes", ()
                        )
                    )
                ),
            }
            return {
                "profile": profile,
                "storage_format": storage_format,
                "status": "PASS" if all(checks.values()) else "FAIL",
                "checks": checks,
                "row_count": count,
                "source_bytes": len(source),
                "source_sha256": _sha256_bytes(source),
                "query_trace": query_trace,
                "final_serving_ledger": final_ledger.to_json(),
                "high_water": high_water,
                "operations": {
                    "import": "MEASURED",
                    "index": "MEASURED_WITH_IMPORT",
                    "verify": "MEASURED",
                    "query": "MEASURED",
                    "backup": "MEASURED",
                    "restore": "MEASURED",
                    "rebuild": "NOT_RUN",
                    "compaction": "NOT_RUN",
                    "gc": "NOT_RUN",
                },
            }
        finally:
            if store is not None:
                store.close()
            if restored_store is not None:
                restored_store.close()


class BaselineRunner:
    """Run the read-only Slice 0 evidence layer.

    The runner creates disposable measurement stores under temporary roots. It
    never opens or mutates a user-provided data root. A user data root can be
    measured separately through the CLI as filesystem-only evidence.
    """

    def __init__(
        self,
        fixture_dir: str | Path,
        *,
        project_root: str | Path | None = None,
        sample_rows: int = 64,
        warm_iterations: int = 2,
    ):
        if sample_rows <= 0:
            raise ValueError("sample_rows must be positive")
        self.fixture_dir = Path(fixture_dir)
        self.project_root = (
            Path(project_root)
            if project_root is not None
            else self.fixture_dir.parents[2]
        )
        self.sample_rows = int(sample_rows)
        self.warm_iterations = int(warm_iterations)

    def run(self, *, existing_data_root: str | Path | None = None) -> dict[str, Any]:
        checks: dict[str, bool] = {}
        failures: list[str] = []
        try:
            manifest = validate_fixture_manifest(self.fixture_dir)
            corpus = load_corpus(self.fixture_dir)
            cases = load_query_cases(self.fixture_dir)
            golden = run_phase0_evidence(self.fixture_dir)
            checks["fixture_manifest"] = True
            checks["oracle_independent"] = bool(
                golden["checks"].get("oracle_independent")
            )
            checks["golden_queries"] = golden["status"] == "PASS"
            checks["golden_query_count"] = golden["query_failures"] == 0
        except Exception as exc:
            manifest = None
            corpus = None
            cases = []
            golden = {"status": "FAIL", "error": str(exc)}
            checks.update(
                {
                    "fixture_manifest": False,
                    "oracle_independent": False,
                    "golden_queries": False,
                    "golden_query_count": False,
                }
            )
            failures.append(f"fixture/oracle setup failed: {type(exc).__name__}")

        profiles: list[dict[str, Any]] = []
        for profile in ("repetitive", "near_unique"):
            try:
                value = run_production_profile(
                    profile,
                    count=self.sample_rows,
                    warm_iterations=self.warm_iterations,
                )
            except Exception as exc:
                value = {
                    "profile": profile,
                    "status": "FAIL",
                    "checks": {"completed": False},
                    "error": {
                        "type": type(exc).__name__,
                        "message": str(exc),
                    },
                }
            profiles.append(value)

        checks["production_profiles"] = all(
            item["status"] == "PASS" for item in profiles
        )
        checks["production_parity"] = all(
            item.get("checks", {}).get("query_parity", False)
            for item in profiles
        )
        checks["profile_ledgers_complete"] = all(
            item.get("checks", {}).get("ledger_complete", False)
            for item in profiles
        )
        checks["profile_high_water_accounted"] = all(
            item.get("checks", {}).get("high_water_accounted", False)
            for item in profiles
        )
        checks["capacity_certificate_not_issued"] = True

        existing: dict[str, Any] | None = None
        if existing_data_root is not None:
            existing_snapshot = measure_roots({"existing_data_root": existing_data_root})
            existing = {
                "status": "MEASURED_FILESYSTEM_ONLY",
                "read_only": True,
                "query_trace": "NOT_RUN",
                "ledger": existing_snapshot.to_json(),
                "limitations": [
                    "The existing root was not opened by Phase1Store.",
                    "No query or mutation was performed against the supplied root.",
                ],
            }

        status = "PASS" if all(checks.values()) else "FAIL"
        if status == "FAIL":
            failures.append("one or more Slice 0 evidence checks failed")
        return {
            "schema_version": SLICE0_SCHEMA_VERSION,
            "phase": "slice0",
            "status": status,
            "checks": checks,
            "failures": failures,
            "runtime": runtime_metadata(self.project_root),
            "fixture": {
                "directory": str(self.fixture_dir),
                "corpus_id": corpus.corpus_id if corpus is not None else None,
                "manifest_sha256": (
                    manifest.manifest_sha256 if manifest is not None else None
                ),
                "golden_evidence": golden,
                "query_cases": len(cases),
            },
            "profiles": profiles,
            "adversarial": _adversarial_source_summary(),
            "existing_data_root": existing,
            "resource_snapshot": _process_resource_snapshot(),
            "certificate": {
                "status": "UNISSUED",
                "capacity_certificate": "UNISSUED",
                "one_billion_row_claim": "NOT_ISSUED",
                "hard_boundary_allocated_bytes": HARD_LIMIT_BYTES,
                "named_corpus": None,
                "reasons": [
                    "R-RED real-shape corpus was not supplied.",
                    "No physical one-billion-occurrence run was performed.",
                    "Rebuild, compaction and GC high-water were not exercised.",
                    "Native Windows allocation and power-loss evidence are open.",
                    "Slice 0 is an evidence gate, not a capacity certificate.",
                ],
            },
            "limitations": [
                "Synthetic profiles are smoke measurements, not a 1B-row extrapolation.",
                "The adversarial source is prepared but not imported in Slice 0.",
                "AI remains disabled and is not used by the evidence path.",
                "LCR3 is not implemented or promoted by this slice.",
            ],
        }


def write_evidence(
    report: Mapping[str, Any],
    output: str | Path,
    *,
    pretty: bool = True,
) -> str:
    path = Path(output)
    path.parent.mkdir(parents=True, exist_ok=True)
    raw = (
        json.dumps(
            report,
            ensure_ascii=False,
            sort_keys=True,
            indent=2 if pretty else None,
            separators=None if pretty else (",", ":"),
        )
        + "\n"
    ).encode("utf-8")
    temporary = path.with_name(f".{path.name}.tmp")
    with temporary.open("wb") as handle:
        handle.write(raw)
        handle.flush()
        os.fsync(handle.fileno())
    os.replace(temporary, path)
    digest = _sha256_bytes(raw)
    digest_path = path.with_suffix(path.suffix + ".sha256")
    digest_path.write_text(f"{digest}  {path.name}\n", encoding="ascii")
    return digest

