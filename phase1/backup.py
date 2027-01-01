from __future__ import annotations

import hashlib
import json
import os
import shutil
import sqlite3
import stat
import tempfile
import uuid
import zipfile
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any

from .catalog import utc_now
from .errors import Phase1Error
from .generation import validate_generation
from .ids import canonical_json
from .ledger import HARD_LIMIT_BYTES, measure


BACKUP_FORMAT = "lead-aggregator-backup-v1"
BACKUP_MANIFEST = "backup-manifest.json"


class BackupError(Phase1Error):
    """A backup archive or restore target failed a deterministic safety gate."""


@dataclass(frozen=True, slots=True)
class BackupResult:
    backup_path: str
    current_generation_id: str | None
    file_count: int
    byte_count: int
    manifest_sha256: str

    def to_json(self) -> dict[str, Any]:
        return {
            "status": "PASS",
            "backup_path": self.backup_path,
            "current_generation_id": self.current_generation_id,
            "file_count": self.file_count,
            "byte_count": self.byte_count,
            "manifest_sha256": self.manifest_sha256,
        }


@dataclass(frozen=True, slots=True)
class RestoreResult:
    target_root: str
    current_generation_id: str | None
    file_count: int
    byte_count: int
    manifest_sha256: str

    def to_json(self) -> dict[str, Any]:
        return {
            "status": "PASS",
            "target_root": self.target_root,
            "current_generation_id": self.current_generation_id,
            "file_count": self.file_count,
            "byte_count": self.byte_count,
            "manifest_sha256": self.manifest_sha256,
        }


@dataclass(frozen=True, slots=True)
class StorageSnapshotResult:
    staging_root: str
    current_generation_id: str | None
    current_manifest_sha256: str | None
    file_count: int
    byte_count: int
    manifest: dict[str, Any]


def _sha256_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    length = 0
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            length += len(chunk)
            digest.update(chunk)
    return length, digest.hexdigest()


def _sync_directory(path: Path) -> None:
    if os.name == "nt":
        return
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    try:
        descriptor = os.open(path, flags)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _safe_archive_path(value: Any) -> str:
    if not isinstance(value, str) or not value:
        raise BackupError("unsafe_backup_path", "backup path must be a non-empty string")
    if "\\" in value or "\x00" in value:
        raise BackupError("unsafe_backup_path", "backup paths must use safe POSIX separators")
    path = PurePosixPath(value)
    if path.is_absolute() or any(part in {"", ".", ".."} for part in path.parts):
        raise BackupError("unsafe_backup_path", "backup path escapes the restore root")
    if path.parts and ":" in path.parts[0]:
        raise BackupError("unsafe_backup_path", "drive-qualified backup paths are forbidden")
    normalized = path.as_posix()
    if normalized != value:
        raise BackupError("unsafe_backup_path", "backup path is not normalized")
    if value == BACKUP_MANIFEST:
        return value
    if value != "CURRENT" and not value.startswith(
        ("catalog/", "generations/", "segments/")
    ):
        raise BackupError("unexpected_backup_file", f"unsupported backup file: {value}")
    return value


def _manifest_bytes(value: dict[str, Any]) -> bytes:
    return (canonical_json(value) + "\n").encode("utf-8")


def _validate_backup_manifest(
    raw: bytes,
    *,
    max_bytes: int,
) -> tuple[dict[str, Any], dict[str, dict[str, Any]], str]:
    if len(raw) > 4 * 1024 * 1024:
        raise BackupError("backup_manifest_too_large", "backup manifest is too large")
    try:
        value = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise BackupError("invalid_backup_manifest", "backup manifest is not valid JSON") from exc
    if not isinstance(value, dict) or value.get("format") != BACKUP_FORMAT:
        raise BackupError("invalid_backup_manifest", "unsupported backup format")
    if value.get("version") != 1:
        raise BackupError("invalid_backup_manifest", "unsupported backup version")
    if raw != _manifest_bytes(value):
        raise BackupError("invalid_backup_manifest", "backup manifest is not canonical")

    files = value.get("files")
    if not isinstance(files, list) or any(not isinstance(item, str) for item in files):
        raise BackupError("invalid_backup_manifest", "backup files must be a string list")
    normalized_files = [_safe_archive_path(item) for item in files]
    if len(set(normalized_files)) != len(normalized_files):
        raise BackupError("invalid_backup_manifest", "backup files contain duplicates")
    if BACKUP_MANIFEST in normalized_files:
        raise BackupError("invalid_backup_manifest", "backup manifest cannot contain itself")
    if "catalog/catalog.sqlite3" not in normalized_files:
        raise BackupError("backup_incomplete", "catalog snapshot is missing")
    if "catalog/cursor.key" not in normalized_files:
        raise BackupError("backup_incomplete", "cursor key is missing")

    artifacts = value.get("artifacts")
    if not isinstance(artifacts, list):
        raise BackupError("invalid_backup_manifest", "backup artifacts must be a list")
    artifact_map: dict[str, dict[str, Any]] = {}
    for item in artifacts:
        if not isinstance(item, dict):
            raise BackupError("invalid_backup_manifest", "backup artifact is not an object")
        path = _safe_archive_path(item.get("path"))
        if path == BACKUP_MANIFEST or path in artifact_map:
            raise BackupError("invalid_backup_manifest", "backup artifact paths are not unique")
        length = item.get("byte_length")
        digest = item.get("sha256")
        if type(length) is not int or length < 0:
            raise BackupError("invalid_backup_manifest", "backup artifact length is invalid")
        if (
            not isinstance(digest, str)
            or len(digest) != 64
            or any(character not in "0123456789abcdef" for character in digest)
        ):
            raise BackupError("invalid_backup_manifest", "backup artifact digest is invalid")
        artifact_map[path] = {
            "path": path,
            "byte_length": length,
            "sha256": digest,
        }
    if set(normalized_files) != set(artifact_map):
        raise BackupError("invalid_backup_manifest", "backup artifact closure is incomplete")
    byte_count = sum(int(item["byte_length"]) for item in artifact_map.values())
    if byte_count > max_bytes:
        raise BackupError("backup_too_large", "backup exceeds the configured byte budget")

    current_generation_id = value.get("current_generation_id")
    if current_generation_id is not None and not isinstance(current_generation_id, str):
        raise BackupError("invalid_backup_manifest", "current generation identity is invalid")
    generation_ids = value.get("generation_ids")
    segment_ids = value.get("segment_ids")
    if not isinstance(generation_ids, list) or any(
        not isinstance(item, str) for item in generation_ids
    ):
        raise BackupError("invalid_backup_manifest", "generation registry is invalid")
    if not isinstance(segment_ids, list) or any(
        not isinstance(item, str) for item in segment_ids
    ):
        raise BackupError("invalid_backup_manifest", "segment registry is invalid")
    if len(set(generation_ids)) != len(generation_ids):
        raise BackupError("invalid_backup_manifest", "generation registry contains duplicates")
    if len(set(segment_ids)) != len(segment_ids):
        raise BackupError("invalid_backup_manifest", "segment registry contains duplicates")
    if current_generation_id is not None and current_generation_id not in generation_ids:
        raise BackupError("backup_incomplete", "current generation is not in the registry")
    if current_generation_id is None and "CURRENT" in normalized_files:
        raise BackupError("invalid_backup_manifest", "empty backup cannot contain CURRENT")
    if current_generation_id is not None and "CURRENT" not in normalized_files:
        raise BackupError("backup_incomplete", "CURRENT pointer is missing")
    return value, artifact_map, hashlib.sha256(raw).hexdigest()


def _copy_durable(source: Path, target: Path) -> None:
    if source.is_symlink() or not source.is_file():
        raise BackupError("backup_source_invalid", f"backup source is not a regular file: {source}")
    target.parent.mkdir(parents=True, exist_ok=True)
    with source.open("rb") as source_handle, target.open("wb") as target_handle:
        shutil.copyfileobj(source_handle, target_handle, length=1024 * 1024)
        target_handle.flush()
        os.fsync(target_handle.fileno())


def _allocated_path_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    stat_result = path.stat()
    blocks = getattr(stat_result, "st_blocks", 0)
    if blocks:
        return int(blocks) * 512
    if os.name == "nt":
        cluster = 4096
        return (
            (int(stat_result.st_size) + cluster - 1)
            // cluster
        ) * cluster
    return int(stat_result.st_size)


def _sqlite_snapshot(source: Path, target: Path) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    source_connection: sqlite3.Connection | None = None
    target_connection: sqlite3.Connection | None = None
    try:
        source_connection = sqlite3.connect(source, timeout=5.0)
        source_connection.execute("PRAGMA busy_timeout=5000")
        source_connection.execute("PRAGMA query_only=ON")
        target_connection = sqlite3.connect(target, timeout=5.0)
        source_connection.backup(target_connection, pages=256, sleep=0.01)
        target_connection.commit()
        check = target_connection.execute("PRAGMA integrity_check").fetchone()
        if check is None or str(check[0]).lower() != "ok":
            raise BackupError("backup_catalog_invalid", "catalog snapshot failed integrity_check")
    except BackupError:
        raise
    except sqlite3.Error as exc:
        raise BackupError("backup_catalog_snapshot_failed", "catalog snapshot failed") from exc
    finally:
        if target_connection is not None:
            target_connection.close()
        if source_connection is not None:
            source_connection.close()


def _manifest_relative_path(relative_path: str) -> str:
    if "\\" in relative_path or "\x00" in relative_path:
        raise BackupError("backup_source_invalid", "generation artifact path is unsafe")
    path = PurePosixPath(relative_path)
    if path.is_absolute() or any(part in {"", ".", ".."} for part in path.parts):
        raise BackupError("backup_source_invalid", "generation artifact path is unsafe")
    return path.as_posix()


def _physical_artifact_path(
    root: Path,
    generation_dir: Path,
    relative_path: str,
) -> tuple[str, Path]:
    safe = _manifest_relative_path(relative_path)
    if safe.startswith("segments/"):
        return safe, root / safe
    return f"generations/{generation_dir.name}/{safe}", generation_dir / safe


def _catalog_row(
    connection: sqlite3.Connection,
    generation_id: str,
) -> sqlite3.Row | None:
    return connection.execute(
        "SELECT * FROM generations WHERE generation_id = ?",
        (generation_id,),
    ).fetchone()


def _validate_restored_tree(
    root: Path,
    manifest: dict[str, Any],
) -> None:
    catalog_path = root / "catalog" / "catalog.sqlite3"
    cursor_path = root / "catalog" / "cursor.key"
    if not catalog_path.is_file() or not cursor_path.is_file():
        raise BackupError("backup_incomplete", "restored catalog files are missing")
    if len(cursor_path.read_bytes()) < 32:
        raise BackupError("backup_catalog_invalid", "restored cursor key is too short")

    pointer_path = root / "CURRENT"
    pointer: dict[str, Any] | None = None
    if pointer_path.exists():
        try:
            pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise BackupError("backup_current_invalid", "restored CURRENT is invalid") from exc
        if (
            not isinstance(pointer, dict)
            or pointer.get("version") != 1
            or not isinstance(pointer.get("generation_id"), str)
            or not isinstance(pointer.get("manifest_sha256"), str)
        ):
            raise BackupError("backup_current_invalid", "restored CURRENT shape is invalid")

    expected_current = manifest.get("current_generation_id")
    if expected_current is None:
        if pointer is not None:
            raise BackupError("backup_current_invalid", "empty restore has a CURRENT pointer")
    elif pointer is None or pointer.get("generation_id") != expected_current:
        raise BackupError("backup_current_invalid", "restored CURRENT does not match the backup")

    connection: sqlite3.Connection | None = None
    try:
        connection = sqlite3.connect(catalog_path, timeout=5.0)
        connection.row_factory = sqlite3.Row
        connection.execute("PRAGMA query_only=ON")
        check = connection.execute("PRAGMA integrity_check").fetchone()
        if check is None or str(check[0]).lower() != "ok":
            raise BackupError("backup_catalog_invalid", "restored catalog failed integrity_check")
        current_row = connection.execute(
            "SELECT value FROM catalog_meta WHERE key = 'current_generation'"
        ).fetchone()
        catalog_current = None if current_row is None else str(current_row["value"])
        if catalog_current != expected_current:
            raise BackupError("backup_catalog_invalid", "catalog current generation does not match CURRENT")

        generation_ids = [str(item) for item in manifest["generation_ids"]]
        observed_segments: set[str] = set()
        observed_generations: set[str] = set()
        expected_files = {
            "catalog/catalog.sqlite3",
            "catalog/cursor.key",
        }
        if expected_current is not None:
            expected_files.add("CURRENT")
        for generation_id in generation_ids:
            generation_dir = root / "generations" / generation_id
            row = _catalog_row(connection, generation_id)
            if row is None or row["state"] != "READY":
                raise BackupError("backup_catalog_invalid", "a backed-up generation is not READY")
            try:
                generation_manifest = validate_generation(
                    generation_dir,
                    expected_manifest_hash=str(row["manifest_hash"]),
                    storage_root=root,
                )
            except Phase1Error as exc:
                raise BackupError("backup_generation_invalid", exc.message) from exc
            observed_generations.add(generation_id)
            expected_files.add(f"generations/{generation_id}/manifest.json")
            for artifact in generation_manifest["files"]:
                relative_path = _manifest_relative_path(str(artifact["path"]))
                expected_files.add(
                    relative_path
                    if relative_path.startswith("segments/")
                    else f"generations/{generation_id}/{relative_path}"
                )
            for segment in generation_manifest.get("segments", []):
                observed_segments.add(str(segment["segment_id"]))
        ready_rows = connection.execute(
            "SELECT generation_id FROM generations WHERE state = 'READY'"
        ).fetchall()
        catalog_ready = {str(row["generation_id"]) for row in ready_rows}
        if catalog_ready != set(generation_ids):
            raise BackupError("backup_catalog_invalid", "catalog READY generations are incomplete")
        if expected_files != set(str(item) for item in manifest["files"]):
            raise BackupError("backup_incomplete", "backup file closure does not match manifests")
        if observed_generations != set(generation_ids):
            raise BackupError("backup_incomplete", "generation registry does not close over files")
        if observed_segments != set(str(item) for item in manifest["segment_ids"]):
            raise BackupError("backup_incomplete", "segment registry does not close over manifests")
        if expected_current is not None and pointer is not None:
            current_manifest_path = root / "generations" / expected_current / "manifest.json"
            _, current_hash = _sha256_file(current_manifest_path)
            if pointer["manifest_sha256"] != current_hash:
                raise BackupError("backup_current_invalid", "CURRENT manifest hash is invalid")
    except BackupError:
        raise
    except sqlite3.Error as exc:
        raise BackupError("backup_catalog_invalid", "restored catalog cannot be read") from exc
    finally:
        if connection is not None:
            connection.close()


def _prepare_source_snapshot(
    source_root: Path,
    staging_root: Path,
    *,
    writer_lock_timeout_seconds: float,
    max_bytes: int,
    source_store: Any | None = None,
    writer_locked: bool = False,
) -> tuple[dict[str, Any], dict[str, Path]]:
    from .store import Phase1Store

    store = source_store or Phase1Store(
        source_root,
        writer_lock_timeout_seconds=writer_lock_timeout_seconds,
    )
    if store.manager.recovery_error:
        raise BackupError(
            "backup_source_unavailable",
            "source root has no validated serving generation",
        )

    if writer_locked:
        store.catalog.begin_writer_epoch()
        operation = nullcontext()
    else:
        operation = store._writer_operation()
    with operation:
        current_id = store.manager.current_id()
        ready_ids = sorted(store.catalog.ready_generation_ids())
        if current_id is not None and current_id not in ready_ids:
            raise BackupError("backup_catalog_invalid", "CURRENT is not catalog-committed")

        manifests: dict[str, dict[str, Any]] = {}
        relative_sources: dict[str, Path] = {}
        for generation_id in ready_ids:
            generation_dir = source_root / "generations" / generation_id
            catalog_generation = store.catalog.get_generation(generation_id)
            if catalog_generation is None or catalog_generation["state"] != "READY":
                raise BackupError("backup_catalog_invalid", "generation state changed during backup")
            manifest_path = generation_dir / "manifest.json"
            try:
                manifest = validate_generation(
                    generation_dir,
                    expected_manifest_hash=str(catalog_generation["manifest_hash"]),
                    storage_root=source_root,
                )
            except Phase1Error as exc:
                raise BackupError("backup_source_invalid", exc.message) from exc
            manifests[generation_id] = manifest
            relative_sources[f"generations/{generation_id}/manifest.json"] = manifest_path
            for artifact in manifest["files"]:
                relative_path, physical_path = _physical_artifact_path(
                    source_root,
                    generation_dir,
                    str(artifact["path"]),
                )
                relative_sources[relative_path] = physical_path

        current_path = source_root / "CURRENT"
        if current_id is not None:
            if not current_path.is_file():
                raise BackupError("backup_source_invalid", "CURRENT pointer is missing")
            relative_sources["CURRENT"] = current_path

        catalog_path = store.catalog.path
        if not catalog_path.is_file():
            raise BackupError("backup_source_invalid", "catalog database is missing")
        _sqlite_snapshot(
            catalog_path,
            staging_root / "catalog" / "catalog.sqlite3",
        )
        relative_sources["catalog/catalog.sqlite3"] = (
            staging_root / "catalog" / "catalog.sqlite3"
        )
        cursor_path = source_root / "catalog" / "cursor.key"
        if not cursor_path.is_file():
            raise BackupError("backup_source_invalid", "cursor key is missing")
        relative_sources["catalog/cursor.key"] = cursor_path

        for relative_path, source_path in sorted(relative_sources.items()):
            target_path = staging_root / relative_path
            if source_path == target_path:
                continue
            _copy_durable(source_path, target_path)

        records: list[dict[str, Any]] = []
        byte_count = 0
        for relative_path in sorted(relative_sources):
            staged_path = staging_root / relative_path
            length, digest = _sha256_file(staged_path)
            byte_count += length
            records.append(
                {
                    "path": relative_path,
                    "byte_length": length,
                    "sha256": digest,
                }
            )
        if byte_count > max_bytes:
            raise BackupError("backup_too_large", "backup exceeds the configured byte budget")

        segment_ids = sorted(
            {
                str(segment["segment_id"])
                for manifest in manifests.values()
                for segment in manifest.get("segments", [])
            }
        )
        ledger = measure(source_root)
        backup_manifest = {
            "format": BACKUP_FORMAT,
            "version": 1,
            "created_at": utc_now(),
            "current_generation_id": current_id,
            "generation_ids": ready_ids,
            "segment_ids": segment_ids,
            "files": [str(item["path"]) for item in records],
            "artifacts": records,
            "source_ledger": {
                "total_allocated_bytes": ledger.total_allocated_bytes,
                "unknown_bytes": ledger.unknown_bytes,
                "by_category": ledger.by_category,
            },
        }
        return backup_manifest, relative_sources


def copy_storage_snapshot(
    source_root: str | Path,
    staging_root: str | Path,
    *,
    source_store: Any | None = None,
    writer_lock_timeout_seconds: float = 30.0,
    max_bytes: int = HARD_LIMIT_BYTES,
    writer_locked: bool = False,
) -> StorageSnapshotResult:
    """Copy and validate a complete serving closure without archiving it.

    This is the relocation adapter used by the storage-location module. The
    caller may hold ``Phase1Store.migration_barrier()`` for the complete
    copy/validation/config-commit transaction and pass ``writer_locked=True``.
    Runtime locks and leases are intentionally recreated by the destination
    process rather than copied from the source.
    """

    source = Path(source_root).resolve()
    staging = Path(staging_root).resolve()
    if not source.is_dir():
        raise BackupError("backup_source_missing", "source data root does not exist")
    if staging.exists():
        if not staging.is_dir() or any(staging.iterdir()):
            raise BackupError(
                "snapshot_target_not_empty",
                "snapshot staging root must be absent or empty",
            )
    else:
        staging.mkdir(parents=True, exist_ok=False)

    owned_store = source_store is None
    store = source_store
    try:
        if store is None:
            from .store import Phase1Store

            store = Phase1Store(
                source,
                writer_lock_timeout_seconds=writer_lock_timeout_seconds,
            )
        if writer_locked:
            operation = nullcontext()
        else:
            operation = store.migration_barrier()
        with operation:
            manifest, _ = _prepare_source_snapshot(
                source,
                staging,
                writer_lock_timeout_seconds=writer_lock_timeout_seconds,
                max_bytes=max_bytes,
                source_store=store,
                writer_locked=True,
            )
            _validate_restored_tree(staging, manifest)
            pointer_path = source / "CURRENT"
            current_manifest_sha256: str | None = None
            if pointer_path.is_file():
                try:
                    pointer = json.loads(pointer_path.read_text(encoding="utf-8"))
                except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                    raise BackupError(
                        "backup_current_invalid",
                        "source CURRENT pointer is invalid",
                    ) from exc
                current_manifest_sha256 = pointer.get("manifest_sha256")
                if current_manifest_sha256 is not None and not isinstance(
                    current_manifest_sha256,
                    str,
                ):
                    raise BackupError(
                        "backup_current_invalid",
                        "source CURRENT manifest hash is invalid",
                    )
            return StorageSnapshotResult(
                staging_root=str(staging),
                current_generation_id=manifest.get("current_generation_id"),
                current_manifest_sha256=current_manifest_sha256,
                file_count=len(manifest["files"]),
                byte_count=sum(int(item["byte_length"]) for item in manifest["artifacts"]),
                manifest=manifest,
            )
    except BackupError:
        raise
    except Phase1Error as exc:
        raise BackupError("backup_source_invalid", exc.message) from exc
    except (OSError, sqlite3.Error) as exc:
        raise BackupError(
            "snapshot_failed",
            "storage snapshot could not be completed",
        ) from exc
    finally:
        if owned_store and store is not None:
            store.close()


def _write_archive(
    staging_root: Path,
    backup_path: Path,
    manifest: dict[str, Any],
    *,
    allocation_budget_bytes: int | None = None,
) -> tuple[int, str]:
    backup_path.parent.mkdir(parents=True, exist_ok=True)
    temporary = backup_path.with_name(f".{backup_path.name}.{uuid.uuid4().hex}.tmp")
    raw_manifest = _manifest_bytes(manifest)
    try:
        with zipfile.ZipFile(
            temporary,
            mode="w",
            compression=zipfile.ZIP_STORED,
            allowZip64=True,
        ) as archive:
            archive.writestr(BACKUP_MANIFEST, raw_manifest)
            if allocation_budget_bytes is not None and (
                measure(staging_root).total_allocated_bytes
                + _allocated_path_bytes(temporary)
                > allocation_budget_bytes
            ):
                raise BackupError(
                    "backup_allocation_limit",
                    "backup staging and archive exceed the allocation budget",
                )
            for relative_path in manifest["files"]:
                archive.write(staging_root / relative_path, arcname=relative_path)
                if allocation_budget_bytes is not None and (
                    measure(staging_root).total_allocated_bytes
                    + _allocated_path_bytes(temporary)
                    > allocation_budget_bytes
                ):
                    raise BackupError(
                        "backup_allocation_limit",
                        "backup staging and archive exceed the allocation budget",
                    )
        with temporary.open("r+b") as handle:
            os.fsync(handle.fileno())
        os.replace(temporary, backup_path)
        _sync_directory(backup_path.parent)
        if allocation_budget_bytes is not None and (
            measure(staging_root).total_allocated_bytes
            + _allocated_path_bytes(backup_path)
            > allocation_budget_bytes
        ):
            raise BackupError(
                "backup_allocation_limit",
                "backup staging and archive exceed the allocation budget",
            )
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise
    return sum(int(item["byte_length"]) for item in manifest["artifacts"]), hashlib.sha256(
        raw_manifest
    ).hexdigest()


def create_backup(
    source_root: str | Path,
    backup_path: str | Path,
    *,
    max_bytes: int = HARD_LIMIT_BYTES,
    writer_lock_timeout_seconds: float = 30.0,
    source_store: Any | None = None,
    writer_locked: bool = False,
    allocation_budget_bytes: int | None = None,
) -> BackupResult:
    source = Path(source_root).resolve()
    destination = Path(backup_path).resolve()
    if not source.is_dir():
        raise BackupError("backup_source_missing", "source data root does not exist")
    try:
        destination.relative_to(source)
    except ValueError:
        pass
    else:
        raise BackupError("backup_inside_source", "backup archive must be outside the data root")
    if max_bytes < 0:
        raise ValueError("max_bytes must be non-negative")

    staging_parent = destination.parent
    staging_parent.mkdir(parents=True, exist_ok=True)
    staging_root = Path(
        tempfile.mkdtemp(prefix=f".{destination.name}.staging-", dir=staging_parent)
    )
    try:
        manifest, _ = _prepare_source_snapshot(
            source,
            staging_root,
            writer_lock_timeout_seconds=writer_lock_timeout_seconds,
            max_bytes=max_bytes,
            source_store=source_store,
            writer_locked=writer_locked,
        )
        byte_count, manifest_hash = _write_archive(
            staging_root,
            destination,
            manifest,
            allocation_budget_bytes=allocation_budget_bytes,
        )
        return BackupResult(
            backup_path=str(destination),
            current_generation_id=manifest["current_generation_id"],
            file_count=len(manifest["files"]),
            byte_count=byte_count,
            manifest_sha256=manifest_hash,
        )
    except BackupError:
        raise
    except Phase1Error as exc:
        raise BackupError("backup_source_invalid", exc.message) from exc
    except (OSError, sqlite3.Error, zipfile.BadZipFile) as exc:
        raise BackupError("backup_failed", "backup could not be completed") from exc
    finally:
        shutil.rmtree(staging_root, ignore_errors=True)


def _zip_info_map(archive: zipfile.ZipFile) -> dict[str, zipfile.ZipInfo]:
    infos = archive.infolist()
    result: dict[str, zipfile.ZipInfo] = {}
    for info in infos:
        name = info.filename
        safe = _safe_archive_path(name)
        if safe in result:
            raise BackupError("invalid_backup_archive", "archive contains duplicate members")
        mode = (info.external_attr >> 16) & 0xFFFF
        if stat.S_ISLNK(mode) or name.endswith("/"):
            raise BackupError("unsafe_backup_member", "archive contains a link or directory")
        result[safe] = info
    return result


def _extract_verified_member(
    archive: zipfile.ZipFile,
    info: zipfile.ZipInfo,
    target: Path,
    artifact: dict[str, Any],
) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    digest = hashlib.sha256()
    length = 0
    try:
        with archive.open(info, "r") as source, target.open("wb") as output:
            while True:
                chunk = source.read(1024 * 1024)
                if not chunk:
                    break
                output.write(chunk)
                digest.update(chunk)
                length += len(chunk)
            output.flush()
            os.fsync(output.fileno())
    except (OSError, RuntimeError, zipfile.BadZipFile) as exc:
        raise BackupError("invalid_backup_archive", "archive member could not be read") from exc
    if length != int(artifact["byte_length"]) or digest.hexdigest() != artifact["sha256"]:
        raise BackupError("backup_hash_mismatch", f"backup member is corrupted: {artifact['path']}")


def restore_backup(
    backup_path: str | Path,
    target_root: str | Path,
    *,
    max_bytes: int = HARD_LIMIT_BYTES,
) -> RestoreResult:
    archive_path = Path(backup_path).resolve()
    target = Path(target_root).resolve()
    if not archive_path.is_file():
        raise BackupError("backup_missing", "backup archive does not exist")
    if max_bytes < 0:
        raise ValueError("max_bytes must be non-negative")
    if target.exists():
        if not target.is_dir():
            raise BackupError("restore_target_exists", "restore target is not a directory")
        if any(target.iterdir()):
            raise BackupError("restore_target_not_empty", "restore target must be empty")
        raise BackupError("restore_target_exists", "restore target already exists")
    target.parent.mkdir(parents=True, exist_ok=True)
    staging = target.parent / f".{target.name}.restore-{uuid.uuid4().hex}"
    staging.mkdir()
    try:
        try:
            with zipfile.ZipFile(archive_path, "r") as archive:
                members = _zip_info_map(archive)
                manifest_info = members.get(BACKUP_MANIFEST)
                if manifest_info is None:
                    raise BackupError("invalid_backup_archive", "backup manifest is missing")
                raw_manifest = archive.read(manifest_info)
                manifest, artifacts, manifest_hash = _validate_backup_manifest(
                    raw_manifest,
                    max_bytes=max_bytes,
                )
                expected_names = {BACKUP_MANIFEST, *artifacts}
                if set(members) != expected_names:
                    raise BackupError(
                        "backup_incomplete",
                        "archive members do not match the backup manifest",
                    )
                archive_byte_count = 0
                for relative_path, artifact in artifacts.items():
                    info = members[relative_path]
                    if info.file_size != int(artifact["byte_length"]):
                        raise BackupError(
                            "backup_hash_mismatch",
                            f"backup member length is corrupted: {relative_path}",
                        )
                    archive_byte_count += int(info.file_size)
                if archive_byte_count > max_bytes:
                    raise BackupError(
                        "backup_too_large",
                        "archive members exceed the configured byte budget",
                    )
                for relative_path in sorted(artifacts):
                    _extract_verified_member(
                        archive,
                        members[relative_path],
                        staging / relative_path,
                        artifacts[relative_path],
                    )
        except BackupError:
            raise
        except (OSError, RuntimeError, zipfile.BadZipFile) as exc:
            raise BackupError("invalid_backup_archive", "backup archive cannot be read") from exc

        _validate_restored_tree(staging, manifest)
        os.replace(staging, target)
        _sync_directory(target.parent)
        return RestoreResult(
            target_root=str(target),
            current_generation_id=manifest["current_generation_id"],
            file_count=len(manifest["files"]),
            byte_count=sum(int(item["byte_length"]) for item in artifacts.values()),
            manifest_sha256=manifest_hash,
        )
    except BackupError:
        raise
    except (OSError, sqlite3.Error) as exc:
        raise BackupError("restore_failed", "backup could not be restored") from exc
    finally:
        shutil.rmtree(staging, ignore_errors=True)


__all__ = [
    "BACKUP_FORMAT",
    "BackupError",
    "BackupResult",
    "RestoreResult",
    "StorageSnapshotResult",
    "copy_storage_snapshot",
    "create_backup",
    "restore_backup",
]
