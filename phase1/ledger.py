from __future__ import annotations

import os
import stat
from dataclasses import dataclass
from pathlib import Path

from .errors import QuotaExceeded


HARD_LIMIT_BYTES = 50_000_000_000


@dataclass(frozen=True, slots=True)
class LedgerFile:
    path: str
    category: str
    logical_bytes: int
    allocated_bytes: int


@dataclass(frozen=True, slots=True)
class LedgerSnapshot:
    files: tuple[LedgerFile, ...]
    total_allocated_bytes: int
    unknown_bytes: int = 0

    @property
    def by_category(self) -> dict[str, int]:
        result: dict[str, int] = {}
        for item in self.files:
            result[item.category] = result.get(item.category, 0) + item.allocated_bytes
        if self.unknown_bytes:
            result["unclassified"] = self.unknown_bytes
        return result

    def to_json(self) -> dict[str, object]:
        return {
            "total_allocated_bytes": self.total_allocated_bytes,
            "unknown_bytes": self.unknown_bytes,
            "by_category": self.by_category,
            "files": [
                {
                    "path": item.path,
                    "category": item.category,
                    "logical_bytes": item.logical_bytes,
                    "allocated_bytes": item.allocated_bytes,
                }
                for item in self.files
            ],
        }


def _allocated_bytes(path: Path, st: os.stat_result) -> int:
    blocks = getattr(st, "st_blocks", 0)
    if blocks:
        return int(blocks) * 512
    if os.name == "nt":
        # A conservative fallback on Windows. The native allocation-size
        # adapter is intentionally isolated for a later Windows certificate.
        cluster = 4096
        return ((int(st.st_size) + cluster - 1) // cluster) * cluster
    return int(st.st_size)


def _category(relative: Path) -> str:
    parts = relative.parts
    if relative.name == "CURRENT":
        return "manifest"
    if "catalog" in parts:
        return "catalog"
    if "locks" in parts:
        return "locks"
    if "leases" in parts:
        return "leases"
    if "generations" in parts:
        if relative.name == "manifest.json":
            return "manifest"
        if relative.suffix == ".lcr":
            return "payload"
        if relative.suffix == ".c4":
            return "compact_index"
        if relative.suffix == ".sqlite3":
            return "sqlite"
        if relative.name == "postings.bin":
            return "postings_body"
        if relative.name.startswith("postings.lexicon."):
            return "lexicon"
        return "generation_other"
    if "segments" in parts:
        if relative.suffix == ".lcr":
            return "payload"
        if relative.suffix == ".c4" or relative.name == "index.c4.v3":
            return "compact_index"
        if relative.suffix == ".sqlite3":
            return "sqlite"
        if relative.name == "postings.bin":
            return "postings_body"
        if relative.name.startswith("postings.lexicon."):
            return "lexicon"
        return "segment_other"
    if "staging" in parts:
        return "staging"
    if "scratch" in parts:
        return "scratch"
    if "backups" in parts:
        return "backup"
    if "logs" in parts:
        return "runtime_cache"
    return "unclassified"


def measure(root: str | Path) -> LedgerSnapshot:
    root_path = Path(root)
    files: list[LedgerFile] = []
    for path in sorted(root_path.rglob("*")):
        try:
            st = path.stat()
        except (FileNotFoundError, PermissionError):
            continue
        if not stat.S_ISREG(st.st_mode):
            continue
        relative = path.relative_to(root_path)
        allocated = _allocated_bytes(path, st)
        files.append(
            LedgerFile(
                path=str(relative).replace("\\", "/"),
                category=_category(relative),
                logical_bytes=int(st.st_size),
                allocated_bytes=allocated,
            )
        )
    total = sum(item.allocated_bytes for item in files)
    unknown = sum(item.allocated_bytes for item in files if item.category == "unclassified")
    return LedgerSnapshot(tuple(files), total, unknown)


def assert_within(
    snapshot: LedgerSnapshot,
    *,
    limit_bytes: int = HARD_LIMIT_BYTES,
    projected_extra_bytes: int = 0,
    reserve_bytes: int = 0,
) -> None:
    projected = (
        snapshot.total_allocated_bytes
        + max(0, int(projected_extra_bytes))
        + max(0, int(reserve_bytes))
    )
    if projected > limit_bytes:
        raise QuotaExceeded(
            "quota_exceeded",
            f"projected allocated bytes {projected} exceed limit {limit_bytes}",
        )
