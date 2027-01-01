from __future__ import annotations

import hashlib
import json
import os
import re
import shutil
import struct
import tempfile
import unicodedata
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from pathlib import PureWindowsPath
from typing import Any

from phase0.contract import (
    CityClause,
    ContractError,
    ExactClause,
    FieldValue,
    PrefixClause,
    Presence,
    QueryPlan,
    QueryRequest,
    TextClause,
    YearClause,
)
from phase0.planner import QueryPlanner

from .errors import IntegrityError, StorageError
from .ids import canonical_json, sha256_bytes
from .io import write_all
from .schema import SchemaDescriptor


DERIVED_FORMAT = "lead-aggregator-derived-v1"
DERIVED_SCHEMA_VERSION = "step7-derived-lane-v1"
DERIVED_QUERY_SEMANTICS = "phase0-declared-exact-token-prefix-auto-v1"
MAX_DERIVED_RECORD_BYTES = 64 * 1024 * 1024
DEFAULT_BATCH_ROWS = 2048
_LENGTH = struct.Struct(">Q")
_FIELD_NAME_RE = re.compile(r"^[^/\\\x00:*?\"<>|]+$")
_CONNECTING_CASE = {"год", "года", "year", "years"}
_WINDOWS_RESERVED_NAMES = {
    "CON",
    "PRN",
    "AUX",
    "NUL",
    *(f"COM{index}" for index in range(1, 10)),
    *(f"LPT{index}" for index in range(1, 10)),
}


@dataclass(frozen=True, slots=True)
class DerivedReceipt:
    bundle_root: str
    generation_id: str
    source_manifest_sha256: str
    row_count: int
    field_count: int
    canonical_sha256: str
    fields_sha256: str
    backend: str
    duckdb_status: str
    artifacts: tuple[dict[str, Any], ...]
    status: str = "PASS"

    @property
    def artifact_names(self) -> tuple[str, ...]:
        return tuple(str(item["path"]) for item in self.artifacts)

    def to_json(self) -> dict[str, Any]:
        return {
            "format": DERIVED_FORMAT,
            "schema_version": DERIVED_SCHEMA_VERSION,
            "bundle_root": self.bundle_root,
            "generation_id": self.generation_id,
            "source_manifest_sha256": self.source_manifest_sha256,
            "row_count": self.row_count,
            "field_count": self.field_count,
            "canonical_sha256": self.canonical_sha256,
            "fields_sha256": self.fields_sha256,
            "backend": self.backend,
            "duckdb_status": self.duckdb_status,
            "artifacts": list(self.artifacts),
            "status": self.status,
            "serving_truth": "never",
        }


def _strict_json_loads(value: str | bytes) -> Any:
    def reject_duplicates(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
        result: dict[str, Any] = {}
        for key, item in pairs:
            if key in result:
                raise IntegrityError(
                    "derived_json_duplicate_key",
                    "derived JSON contains a duplicate object key",
                )
            result[key] = item
        return result

    try:
        return json.loads(value, object_pairs_hook=reject_duplicates)
    except IntegrityError:
        raise
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise IntegrityError(
            "derived_json_invalid",
            "derived JSON is not valid UTF-8 JSON",
        ) from exc


def _digest_update(digest: Any, value: bytes) -> None:
    digest.update(_LENGTH.pack(len(value)))
    digest.update(value)


def _canonical_record_bytes(record: Mapping[str, Any]) -> bytes:
    try:
        value = canonical_json(dict(record)).encode("utf-8")
    except (TypeError, ValueError) as exc:
        raise StorageError(
            "derived_record_not_json",
            "canonical records must be JSON-compatible for the derived lane",
        ) from exc
    if len(value) > MAX_DERIVED_RECORD_BYTES:
        raise StorageError(
            "derived_record_too_large",
            "a canonical record exceeds the derived-lane frame limit",
        )
    return value


def _fsync_file(path: Path) -> None:
    # Windows requires a writable handle for FlushFileBuffers/fsync. The
    # writers are already closed here, so reopen the sealed artifact with a
    # writable binary handle before asking the OS to flush it.
    with path.open("r+b") as handle:
        os.fsync(handle.fileno())


def _fsync_directory(path: Path) -> None:
    try:
        flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
        descriptor = os.open(str(path), flags)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    except OSError:
        pass
    finally:
        os.close(descriptor)


def _write_atomic(path: Path, data: bytes) -> None:
    temporary = path.with_name(f".{path.name}.tmp")
    try:
        with temporary.open("wb") as handle:
            write_all(handle, data)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        _fsync_directory(path.parent)
    finally:
        temporary.unlink(missing_ok=True)


def _sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        while True:
            chunk = handle.read(1024 * 1024)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _is_within(candidate: Path, parent: Path) -> bool:
    try:
        candidate.relative_to(parent)
        return True
    except ValueError:
        return False


def _valid_artifact_name(value: str) -> bool:
    if (
        not value
        or not _FIELD_NAME_RE.fullmatch(value)
        or value != value.strip()
        or value.endswith((".", " "))
        or any(ord(char) < 32 for char in value)
    ):
        return False
    windows = PureWindowsPath(value)
    if windows.drive or windows.root or len(windows.parts) != 1:
        return False
    stem = value.split(".", 1)[0].upper()
    return stem not in _WINDOWS_RESERVED_NAMES


def _validate_windows_path_components(value: Path) -> None:
    if os.name != "nt":
        return
    windows = PureWindowsPath(str(value))
    if windows.drive and not windows.is_absolute():
        raise StorageError(
            "derived_destination_invalid",
            "derived output cannot use a drive-relative Windows path",
        )
    for part in windows.parts:
        if part == windows.anchor:
            continue
        if part in {".", ".."} or not _valid_artifact_name(part):
            raise StorageError(
                "derived_destination_invalid",
                "derived output contains an invalid Windows path component",
            )


def _validate_destination(store: Any, destination: Path) -> None:
    _validate_windows_path_components(destination)
    source_root = Path(store.data_root).resolve()
    candidate = destination.resolve(strict=False)
    if _is_within(candidate, source_root) or _is_within(source_root, candidate):
        raise StorageError(
            "derived_destination_inside_serving_root",
            "derived output must be outside the serving data root",
        )
    if destination.exists():
        if destination.is_symlink():
            raise StorageError(
                "derived_destination_symlink",
                "derived output cannot be a symlink",
            )
        raise StorageError(
            "derived_destination_exists",
            "derived output must be absent before publication",
        )


def _load_optional_pyarrow() -> tuple[Any, Any]:
    try:
        import pyarrow as pa
        import pyarrow.parquet as parquet
    except ImportError as exc:
        raise StorageError(
            "derived_backend_unavailable",
            "Parquet export requires the optional pyarrow dependency",
        ) from exc
    return pa, parquet


def _load_optional_duckdb() -> Any:
    try:
        import duckdb
    except ImportError as exc:
        raise StorageError(
            "derived_backend_unavailable",
            "DuckDB export requires the optional duckdb dependency",
        ) from exc
    return duckdb


def _record_row(
    *,
    generation_id: str,
    sequence: int,
    record: Mapping[str, Any],
    record_bytes: bytes,
) -> dict[str, Any]:
    required = (
        "occurrence_id",
        "canonical_record_id",
        "import_id",
        "row_ordinal",
        "schema_fp",
        "fields",
    )
    missing = [key for key in required if key not in record]
    if missing:
        raise StorageError(
            "derived_record_identity_invalid",
            f"canonical record is missing required keys: {', '.join(missing)}",
        )
    if not isinstance(record["fields"], Mapping):
        raise StorageError(
            "derived_record_fields_invalid",
            "canonical record fields must be an object",
        )
    try:
        row_ordinal = int(record["row_ordinal"])
    except (TypeError, ValueError) as exc:
        raise StorageError(
            "derived_record_identity_invalid",
            "canonical record row_ordinal is not an integer",
        ) from exc
    return {
        "generation_id": generation_id,
        "sequence": int(sequence),
        "row_ordinal": row_ordinal,
        "occurrence_id": str(record["occurrence_id"]),
        "canonical_record_id": str(record["canonical_record_id"]),
        "import_id": str(record["import_id"]),
        "schema_fp": str(record["schema_fp"]),
        "record_sha256": sha256_bytes(record_bytes),
        "record_json": record_bytes,
    }


def _field_rows(
    record: Mapping[str, Any],
    schema: SchemaDescriptor,
) -> Iterator[dict[str, Any]]:
    values = record.get("fields")
    if not isinstance(values, Mapping):
        raise StorageError(
            "derived_record_fields_invalid",
            "canonical record fields must be an object",
        )
    ordered_names = [field.name for field in schema.view.fields]
    extras = sorted(
        (str(name) for name in values if str(name) not in ordered_names),
        key=lambda value: value.encode("utf-8"),
    )
    names = ordered_names + extras
    for ordinal, name in enumerate(names):
        raw_value = values.get(name, {"presence": Presence.MISSING.value})
        if not isinstance(raw_value, Mapping):
            raise StorageError(
                "derived_field_invalid",
                f"field {name!r} is not a presence-state object",
            )
        try:
            field = FieldValue.from_json(raw_value)
        except (KeyError, TypeError, ValueError) as exc:
            raise StorageError(
                "derived_field_invalid",
                f"field {name!r} has an invalid presence state",
            ) from exc
        yield {
            "occurrence_id": str(record["occurrence_id"]),
            "field_ordinal": ordinal,
            "field_name": name,
            "presence": field.presence.value,
            "raw": field.raw,
            "display": field.display,
            "diagnostic": field.diagnostic,
        }


class _PortableSink:
    def __init__(self, root: Path):
        self.records_path = root / "records.jsonl"
        self.fields_path = root / "fields.jsonl"
        self._records = self.records_path.open("wb")
        self._fields = self.fields_path.open("wb")
        self._closed = False

    def append(
        self,
        record_row: Mapping[str, Any],
        field_rows: Iterable[Mapping[str, Any]],
    ) -> None:
        record_value = {
            **record_row,
            "record_json": bytes(record_row["record_json"]).decode("utf-8"),
        }
        write_all(
            self._records,
            (canonical_json(record_value) + "\n").encode("utf-8"),
        )
        for field_row in field_rows:
            write_all(
                self._fields,
                (canonical_json(dict(field_row)) + "\n").encode("utf-8"),
            )

    def close(self) -> None:
        if self._closed:
            return
        errors: list[BaseException] = []
        for handle in (self._records, self._fields):
            try:
                handle.flush()
            except BaseException as exc:
                errors.append(exc)
        for handle in (self._records, self._fields):
            try:
                handle.close()
            except BaseException as exc:
                errors.append(exc)
        for path in (self.records_path, self.fields_path):
            try:
                _fsync_file(path)
            except BaseException as exc:
                errors.append(exc)
        self._closed = True
        if errors:
            raise errors[0]

    def abort(self) -> None:
        if self._closed:
            return
        try:
            for handle in (self._records, self._fields):
                try:
                    handle.close()
                except BaseException:
                    pass
        finally:
            self._closed = True


class _ParquetSink:
    def __init__(self, root: Path, *, batch_rows: int):
        pa, parquet = _load_optional_pyarrow()
        self._pa = pa
        self._parquet = parquet
        self.records_path = root / "records.parquet"
        self.fields_path = root / "fields.parquet"
        self._record_schema = pa.schema(
            [
                ("generation_id", pa.string()),
                ("sequence", pa.int64()),
                ("row_ordinal", pa.int64()),
                ("occurrence_id", pa.string()),
                ("canonical_record_id", pa.string()),
                ("import_id", pa.string()),
                ("schema_fp", pa.string()),
                ("record_sha256", pa.string()),
                ("record_json", pa.large_binary()),
            ]
        )
        self._field_schema = pa.schema(
            [
                ("occurrence_id", pa.string()),
                ("field_ordinal", pa.int64()),
                ("field_name", pa.string()),
                ("presence", pa.string()),
                ("raw", pa.large_string()),
                ("display", pa.large_string()),
                ("diagnostic", pa.large_string()),
            ]
        )
        self._record_writer = parquet.ParquetWriter(
            str(self.records_path),
            self._record_schema,
            compression="zstd",
            use_dictionary=True,
        )
        self._field_writer = parquet.ParquetWriter(
            str(self.fields_path),
            self._field_schema,
            compression="zstd",
            use_dictionary=True,
        )
        self._batch_rows = batch_rows
        self._records: list[dict[str, Any]] = []
        self._fields: list[dict[str, Any]] = []
        self._closed = False

    def _record_table(self, rows: list[Mapping[str, Any]]) -> Any:
        return self._pa.Table.from_arrays(
            [
                self._pa.array([row["generation_id"] for row in rows], type=self._pa.string()),
                self._pa.array([row["sequence"] for row in rows], type=self._pa.int64()),
                self._pa.array([row["row_ordinal"] for row in rows], type=self._pa.int64()),
                self._pa.array([row["occurrence_id"] for row in rows], type=self._pa.string()),
                self._pa.array([row["canonical_record_id"] for row in rows], type=self._pa.string()),
                self._pa.array([row["import_id"] for row in rows], type=self._pa.string()),
                self._pa.array([row["schema_fp"] for row in rows], type=self._pa.string()),
                self._pa.array([row["record_sha256"] for row in rows], type=self._pa.string()),
                self._pa.array([row["record_json"] for row in rows], type=self._pa.large_binary()),
            ],
            schema=self._record_schema,
        )

    def _field_table(self, rows: list[Mapping[str, Any]]) -> Any:
        return self._pa.Table.from_arrays(
            [
                self._pa.array([row["occurrence_id"] for row in rows], type=self._pa.string()),
                self._pa.array([row["field_ordinal"] for row in rows], type=self._pa.int64()),
                self._pa.array([row["field_name"] for row in rows], type=self._pa.string()),
                self._pa.array([row["presence"] for row in rows], type=self._pa.string()),
                self._pa.array([row["raw"] for row in rows], type=self._pa.large_string()),
                self._pa.array([row["display"] for row in rows], type=self._pa.large_string()),
                self._pa.array([row["diagnostic"] for row in rows], type=self._pa.large_string()),
            ],
            schema=self._field_schema,
        )

    def _flush(self) -> None:
        if self._records:
            self._record_writer.write_table(self._record_table(self._records))
            self._records.clear()
        if self._fields:
            self._field_writer.write_table(self._field_table(self._fields))
            self._fields.clear()

    def append(
        self,
        record_row: Mapping[str, Any],
        field_rows: Iterable[Mapping[str, Any]],
    ) -> None:
        self._records.append(dict(record_row))
        self._fields.extend(dict(row) for row in field_rows)
        if len(self._records) >= self._batch_rows:
            self._flush()

    def close(self) -> None:
        if self._closed:
            return
        errors: list[BaseException] = []
        try:
            try:
                self._flush()
            except BaseException as exc:
                errors.append(exc)
            for writer in (self._record_writer, self._field_writer):
                try:
                    writer.close()
                except BaseException as exc:
                    errors.append(exc)
            for path in (self.records_path, self.fields_path):
                try:
                    _fsync_file(path)
                except BaseException as exc:
                    errors.append(exc)
        finally:
            self._closed = True
        if errors:
            raise errors[0]

    def abort(self) -> None:
        if self._closed:
            return
        try:
            for writer in (self._record_writer, self._field_writer):
                try:
                    writer.close()
                except BaseException:
                    pass
        finally:
            self._closed = True


def _make_sink(root: Path, *, backend: str, batch_rows: int) -> Any:
    if backend == "portable":
        return _PortableSink(root)
    if backend == "parquet":
        return _ParquetSink(root, batch_rows=batch_rows)
    raise StorageError(
        "derived_backend_invalid",
        "derived backend must be portable or parquet",
    )


def _iter_portable_rows(path: Path) -> Iterator[dict[str, Any]]:
    with path.open("rb") as handle:
        for line_number, line in enumerate(handle, 1):
            if len(line) > MAX_DERIVED_RECORD_BYTES * 2:
                raise IntegrityError(
                    "derived_record_too_large",
                    f"derived record line {line_number} exceeds the frame limit",
                )
            if not line.strip():
                raise IntegrityError(
                    "derived_json_invalid",
                    f"derived record line {line_number} is empty",
                )
            value = _strict_json_loads(line)
            if not isinstance(value, dict):
                raise IntegrityError(
                    "derived_json_invalid",
                    f"derived record line {line_number} is not an object",
                )
            yield value


def _iter_parquet_rows(path: Path, columns: Sequence[str]) -> Iterator[dict[str, Any]]:
    _, parquet = _load_optional_pyarrow()
    try:
        reader = parquet.ParquetFile(str(path))
        for batch in reader.iter_batches(batch_size=2048, columns=list(columns)):
            values = batch.to_pylist()
            for value in values:
                yield dict(value)
    except IntegrityError:
        raise
    except Exception as exc:
        raise IntegrityError(
            "derived_parquet_invalid",
            f"could not read derived Parquet artifact {path.name}",
        ) from exc


def _iter_export_records(root: Path, manifest: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    backend = str(manifest["backend"])
    if backend == "portable":
        for value in _iter_portable_rows(root / "records.jsonl"):
            record_json = value.get("record_json")
            if not isinstance(record_json, str):
                raise IntegrityError(
                    "derived_record_invalid",
                    "portable derived record_json must be a string",
                )
            value["record_json"] = record_json.encode("utf-8")
            yield value
        return
    if backend == "parquet":
        columns = (
            "generation_id",
            "sequence",
            "row_ordinal",
            "occurrence_id",
            "canonical_record_id",
            "import_id",
            "schema_fp",
            "record_sha256",
            "record_json",
        )
        for value in _iter_parquet_rows(root / "records.parquet", columns):
            record_json = value.get("record_json")
            if isinstance(record_json, memoryview):
                record_json = record_json.tobytes()
            if not isinstance(record_json, bytes):
                raise IntegrityError(
                    "derived_record_invalid",
                    "Parquet derived record_json must be binary",
                )
            value["record_json"] = record_json
            yield value
        return
    raise IntegrityError("derived_manifest_invalid", "derived backend is unknown")


def _iter_export_fields(root: Path, manifest: Mapping[str, Any]) -> Iterator[dict[str, Any]]:
    backend = str(manifest["backend"])
    if backend == "portable":
        yield from _iter_portable_rows(root / "fields.jsonl")
        return
    if backend == "parquet":
        yield from _iter_parquet_rows(
            root / "fields.parquet",
            (
                "occurrence_id",
                "field_ordinal",
                "field_name",
                "presence",
                "raw",
                "display",
                "diagnostic",
            ),
        )
        return
    raise IntegrityError("derived_manifest_invalid", "derived backend is unknown")


def _schemas_from_manifest(
    source_manifest: Mapping[str, Any],
) -> dict[str, SchemaDescriptor]:
    schemas = source_manifest.get("schemas")
    if not isinstance(schemas, Mapping):
        raise IntegrityError(
            "derived_source_manifest_invalid",
            "source manifest schemas are missing",
        )
    try:
        return {
            str(key): SchemaDescriptor.from_json(dict(value))
            for key, value in schemas.items()
        }
    except (TypeError, ValueError, KeyError) as exc:
        raise IntegrityError(
            "derived_source_manifest_invalid",
            "source manifest schemas are invalid",
        ) from exc


def _imports_from_manifest(source_manifest: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    imports = source_manifest.get("imports")
    if not isinstance(imports, list):
        raise IntegrityError(
            "derived_source_manifest_invalid",
            "source manifest imports are missing",
        )
    result: dict[str, dict[str, Any]] = {}
    for item in imports:
        if not isinstance(item, Mapping) or "import_id" not in item:
            raise IntegrityError(
                "derived_source_manifest_invalid",
                "source manifest import entry is invalid",
            )
        import_id = str(item["import_id"])
        if import_id in result:
            raise IntegrityError(
                "derived_source_manifest_invalid",
                "source manifest contains duplicate import IDs",
            )
        result[import_id] = dict(item)
    return result


def _field_digest_row(row: Mapping[str, Any]) -> bytes:
    return (canonical_json(dict(row))).encode("utf-8")


def _verify_duckdb(
    root: Path,
    manifest: Mapping[str, Any],
    *,
    expected_rows: int,
    expected_fields: int,
) -> str:
    duckdb_status = str(manifest.get("duckdb_status", "not_requested"))
    if duckdb_status == "not_requested":
        return duckdb_status
    if duckdb_status != "PASS":
        raise IntegrityError(
            "derived_duckdb_invalid",
            "derived manifest contains an unknown DuckDB status",
        )
    duckdb = _load_optional_duckdb()
    database = root / "bundle.duckdb"
    try:
        with duckdb.connect(str(database), read_only=True) as connection:
            row_count = int(connection.execute("SELECT COUNT(*) FROM records").fetchone()[0])
            field_count = int(connection.execute("SELECT COUNT(*) FROM fields").fetchone()[0])
            metadata = {
                str(key): str(value)
                for key, value in connection.execute(
                    "SELECT key, value FROM derived_metadata"
                ).fetchall()
            }
    except Exception as exc:
        raise IntegrityError(
            "derived_duckdb_invalid",
            "derived DuckDB bundle could not be opened or queried",
        ) from exc
    if row_count != expected_rows or field_count != expected_fields:
        raise IntegrityError(
            "derived_duckdb_row_count_mismatch",
            "DuckDB tables do not match the derived manifest counts",
        )
    if (
        metadata.get("format") != DERIVED_FORMAT
        or metadata.get("generation_id") != str(manifest["generation_id"])
        or metadata.get("source_manifest_sha256")
        != str(manifest["source_manifest_sha256"])
    ):
        raise IntegrityError(
            "derived_duckdb_metadata_mismatch",
            "DuckDB metadata is not bound to the derived manifest",
        )
    return "PASS"


def _nonnegative_int(value: Any, *, label: str) -> int:
    if isinstance(value, bool):
        raise IntegrityError(
            "derived_manifest_invalid",
            f"{label} must be a non-negative integer",
        )
    try:
        result = int(value)
    except (TypeError, ValueError, OverflowError) as exc:
        raise IntegrityError(
            "derived_manifest_invalid",
            f"{label} must be a non-negative integer",
        ) from exc
    if result < 0:
        raise IntegrityError(
            "derived_manifest_invalid",
            f"{label} must be a non-negative integer",
        )
    return result


def verify_derived_bundle(bundle_root: str | Path) -> dict[str, Any]:
    root = Path(bundle_root)
    manifest_path = root / "derived-manifest.json"
    if not root.is_dir() or root.is_symlink():
        raise IntegrityError(
            "derived_bundle_missing",
            "derived bundle root is missing or is a symlink",
        )
    try:
        manifest = _strict_json_loads(manifest_path.read_bytes())
    except FileNotFoundError as exc:
        raise IntegrityError(
            "derived_manifest_missing",
            "derived manifest is missing",
        ) from exc
    except OSError as exc:
        raise IntegrityError(
            "derived_manifest_unreadable",
            "derived manifest could not be read",
        ) from exc
    if not isinstance(manifest, dict):
        raise IntegrityError(
            "derived_manifest_invalid",
            "derived manifest must be an object",
        )
    if (
        manifest.get("format") != DERIVED_FORMAT
        or manifest.get("schema_version") != DERIVED_SCHEMA_VERSION
    ):
        raise IntegrityError(
            "derived_manifest_invalid",
            "derived manifest format is unsupported",
        )
    backend = manifest.get("backend")
    if backend not in {"portable", "parquet"}:
        raise IntegrityError(
            "derived_manifest_invalid",
            "derived manifest backend is unsupported",
        )
    for key in (
        "generation_id",
        "source_manifest_sha256",
        "canonical_sha256",
        "fields_sha256",
    ):
        value = manifest.get(key)
        if not isinstance(value, str) or not value:
            raise IntegrityError(
                "derived_manifest_invalid",
                f"derived manifest field {key!r} is invalid",
            )
    artifacts = manifest.get("artifacts")
    if not isinstance(artifacts, list) or not artifacts:
        raise IntegrityError(
            "derived_manifest_invalid",
            "derived manifest artifacts are missing",
        )
    listed_paths: set[str] = set()
    for artifact in artifacts:
        if not isinstance(artifact, Mapping):
            raise IntegrityError(
                "derived_manifest_invalid",
                "derived artifact entry is invalid",
            )
        relative = str(artifact.get("path", ""))
        if (
            not relative
            or relative.startswith("/")
            or ".." in Path(relative).parts
            or not _valid_artifact_name(relative)
            or relative == "derived-manifest.json"
            or relative in listed_paths
        ):
            raise IntegrityError(
                "derived_manifest_invalid",
                "derived artifact path is invalid or duplicated",
            )
        listed_paths.add(relative)
        path = root / relative
        if not path.is_file() or path.is_symlink():
            raise IntegrityError(
                "derived_artifact_missing",
                f"derived artifact is missing: {relative}",
            )
        try:
            actual_size = path.stat().st_size
            actual_hash = _sha256_file(path)
        except OSError as exc:
            raise IntegrityError(
                "derived_artifact_unreadable",
                f"derived artifact could not be read: {relative}",
            ) from exc
        expected_size = _nonnegative_int(
            artifact.get("bytes"),
            label=f"artifact {relative} byte count",
        )
        expected_hash = artifact.get("sha256")
        if not isinstance(expected_hash, str) or not expected_hash:
            raise IntegrityError(
                "derived_manifest_invalid",
                f"artifact {relative} hash is invalid",
            )
        if expected_size != actual_size or expected_hash != actual_hash:
            raise IntegrityError(
                "derived_artifact_hash_mismatch",
                f"derived artifact hash or size mismatch: {relative}",
            )

    expected_records = {"source-manifest.json"}
    expected_records.update(
        {"records.jsonl", "fields.jsonl"}
        if backend == "portable"
        else {"records.parquet", "fields.parquet"}
    )
    duckdb_status = str(manifest.get("duckdb_status", "not_requested"))
    if duckdb_status == "PASS":
        expected_records.add("bundle.duckdb")
    if not expected_records.issubset(listed_paths):
        raise IntegrityError(
            "derived_manifest_invalid",
            "derived manifest does not list all required artifacts",
        )
    actual_regular_files = {
        str(path.relative_to(root)).replace("\\", "/")
        for path in root.rglob("*")
        if path.is_file() and not path.is_symlink()
    }
    if actual_regular_files - listed_paths - {"derived-manifest.json"}:
        raise IntegrityError(
            "derived_unlisted_artifact",
            "derived bundle contains an unlisted file",
        )

    source_path = root / "source-manifest.json"
    try:
        source_bytes = source_path.read_bytes()
    except FileNotFoundError as exc:
        raise IntegrityError(
            "derived_source_manifest_missing",
            "derived source manifest is missing",
        ) from exc
    except OSError as exc:
        raise IntegrityError(
            "derived_source_manifest_unreadable",
            "derived source manifest could not be read",
        ) from exc
    source_hash = sha256_bytes(source_bytes)
    if source_hash != str(manifest.get("source_manifest_sha256", "")):
        raise IntegrityError(
            "derived_source_manifest_mismatch",
            "derived source manifest hash does not match",
        )
    source_manifest = _strict_json_loads(source_bytes)
    if not isinstance(source_manifest, dict):
        raise IntegrityError(
            "derived_source_manifest_invalid",
            "derived source manifest must be an object",
        )
    if source_manifest.get("generation_id") != manifest.get("generation_id"):
        raise IntegrityError(
            "derived_generation_mismatch",
            "derived bundle generation does not match its source manifest",
        )
    schemas = _schemas_from_manifest(source_manifest)
    imports = _imports_from_manifest(source_manifest)
    sequences: dict[str, int] = {}
    for import_id, item in imports.items():
        try:
            sequences[import_id] = _nonnegative_int(
                item["sequence"],
                label=f"import {import_id} sequence",
            )
        except KeyError as exc:
            raise IntegrityError(
                "derived_source_manifest_invalid",
                f"import {import_id} sequence is missing",
            ) from exc

    record_count = 0
    field_count = 0
    canonical_digest = hashlib.sha256()
    fields_digest = hashlib.sha256()
    occurrences: set[str] = set()
    try:
        for exported in _iter_export_records(root, manifest):
            record_bytes = exported.get("record_json")
            if not isinstance(record_bytes, bytes):
                raise IntegrityError(
                    "derived_record_invalid",
                    "derived record JSON has an invalid type",
                )
            record_value = _strict_json_loads(record_bytes)
            if not isinstance(record_value, dict):
                raise IntegrityError(
                    "derived_record_invalid",
                    "derived canonical record is not an object",
                )
            if _canonical_record_bytes(record_value) != record_bytes:
                raise IntegrityError(
                    "derived_record_noncanonical",
                    "derived canonical record JSON is not canonical",
                )
            occurrence_id = str(record_value.get("occurrence_id", ""))
            if not occurrence_id or occurrence_id in occurrences:
                raise IntegrityError(
                    "derived_identity_invalid",
                    "derived bundle contains a missing or duplicate occurrence ID",
                )
            occurrences.add(occurrence_id)
            import_id = str(record_value.get("import_id", ""))
            schema_fp = str(record_value.get("schema_fp", ""))
            if import_id not in sequences or schema_fp not in schemas:
                raise IntegrityError(
                    "derived_identity_invalid",
                    "derived record references an unknown import or schema",
                )
            try:
                row_ordinal = _nonnegative_int(
                    record_value["row_ordinal"],
                    label=f"record {occurrence_id} row ordinal",
                )
                canonical_record_id = str(record_value["canonical_record_id"])
            except (KeyError, TypeError, ValueError, OverflowError) as exc:
                raise IntegrityError(
                    "derived_record_identity_invalid",
                    "derived record identity columns are invalid",
                ) from exc
            checks = {
                "generation_id": str(manifest["generation_id"]),
                "sequence": sequences[import_id],
                "row_ordinal": row_ordinal,
                "occurrence_id": occurrence_id,
                "canonical_record_id": canonical_record_id,
                "import_id": import_id,
                "schema_fp": schema_fp,
                "record_sha256": sha256_bytes(record_bytes),
            }
            for key, expected in checks.items():
                if exported.get(key) != expected:
                    raise IntegrityError(
                        "derived_record_identity_invalid",
                        f"derived record column {key!r} does not match canonical payload",
                    )
            schema = schemas[schema_fp]
            for field_row in _field_rows(record_value, schema):
                encoded = _field_digest_row(field_row)
                _digest_update(fields_digest, encoded)
                field_count += 1
            _digest_update(canonical_digest, record_bytes)
            record_count += 1
    except StorageError as exc:
        raise IntegrityError(exc.code, exc.message) from exc

    expected_row_count = _nonnegative_int(
        manifest.get("row_count"),
        label="derived row_count",
    )
    expected_source_row_count = _nonnegative_int(
        source_manifest.get("row_count"),
        label="source row_count",
    )
    expected_field_count = _nonnegative_int(
        manifest.get("field_count"),
        label="derived field_count",
    )
    if record_count != expected_row_count:
        raise IntegrityError(
            "derived_row_count_mismatch",
            "derived record count does not match the manifest",
        )
    if record_count != expected_source_row_count:
        raise IntegrityError(
            "derived_source_row_count_mismatch",
            "derived record count does not match the source generation",
        )
    if field_count != expected_field_count:
        raise IntegrityError(
            "derived_field_count_mismatch",
            "derived field count does not match the manifest",
        )

    actual_field_count = 0
    actual_fields_digest = hashlib.sha256()
    for field_row in _iter_export_fields(root, manifest):
        if not isinstance(field_row, dict):
            raise IntegrityError(
                "derived_field_invalid",
                "derived field row is not an object",
            )
        required = (
            "occurrence_id",
            "field_ordinal",
            "field_name",
            "presence",
            "raw",
            "display",
            "diagnostic",
        )
        if any(key not in field_row for key in required):
            raise IntegrityError(
                "derived_field_invalid",
                "derived field row is missing a required column",
            )
        _digest_update(actual_fields_digest, _field_digest_row(field_row))
        actual_field_count += 1
    if (
        actual_field_count != field_count
        or actual_fields_digest.hexdigest() != str(manifest.get("fields_sha256", ""))
    ):
        raise IntegrityError(
            "derived_field_digest_mismatch",
            "derived field projection does not match the canonical records",
        )

    canonical_sha256 = canonical_digest.hexdigest()
    fields_sha256 = fields_digest.hexdigest()
    if canonical_sha256 != str(manifest.get("canonical_sha256", "")):
        raise IntegrityError(
            "derived_canonical_digest_mismatch",
            "derived canonical record digest does not match the manifest",
        )
    if fields_sha256 != str(manifest.get("fields_sha256", "")):
        raise IntegrityError(
            "derived_field_digest_mismatch",
            "derived canonical field digest does not match the manifest",
        )
    duckdb_status = _verify_duckdb(
        root,
        manifest,
        expected_rows=record_count,
        expected_fields=field_count,
    )
    return {
        "status": "PASS",
        "format": DERIVED_FORMAT,
        "bundle_root": str(root),
        "generation_id": str(manifest["generation_id"]),
        "source_manifest_sha256": source_hash,
        "row_count": record_count,
        "field_count": field_count,
        "canonical_sha256": canonical_sha256,
        "fields_sha256": fields_sha256,
        "backend": str(backend),
        "duckdb_status": duckdb_status,
        "artifacts": list(artifacts),
        "serving_truth": "never",
    }


def _reference_normalize(value: str) -> str:
    return unicodedata.normalize("NFC", value).casefold()


def _reference_tokens(value: str) -> tuple[str, ...]:
    normalized = _reference_normalize(value)
    tokens: list[str] = []
    current: list[str] = []

    def flush() -> None:
        if current:
            tokens.append("".join(current))
            current.clear()

    for char in normalized:
        category = unicodedata.category(char)
        if category.startswith(("L", "N", "M")):
            name = unicodedata.name(char, "")
            if any(marker in name for marker in ("CJK", "HIRAGANA", "KATAKANA", "HANGUL")):
                flush()
                tokens.append(char)
            else:
                current.append(char)
        else:
            flush()
    flush()
    return tuple(token for token in tokens if token)


def _reference_exact(profile: str, value: str) -> str:
    profile = profile.casefold()
    if profile == "email" and "@" in value:
        local, domain = value.rsplit("@", 1)
        return f"{local}@{_reference_normalize(domain)}"
    if profile == "phone":
        digits = "".join(
            str(unicodedata.digit(char))
            for char in value
            if char.isdigit()
        )
        return ("+" if value.lstrip().startswith("+") else "") + digits
    if profile in {"year", "integer"}:
        return value.strip()
    if profile == "date":
        return re.sub(r"[-/]", ".", value.strip())
    if profile in {"city", "domain", "text"}:
        result = _reference_normalize(value).strip()
        return result.rstrip(".") if profile == "domain" else result
    return value


def _reference_match(
    record: Mapping[str, Any],
    schema: SchemaDescriptor,
    plan: QueryPlan,
) -> bool:
    fields = record.get("fields", {})
    if not isinstance(fields, Mapping):
        return False

    def value_for(name: str) -> FieldValue:
        raw = fields.get(name, {"presence": Presence.MISSING.value})
        if not isinstance(raw, Mapping):
            return FieldValue(Presence.INVALID, raw=str(raw), display=str(raw))
        return FieldValue.from_json(raw)

    for clause in plan.clauses:
        if isinstance(clause, ExactClause):
            if not any(
                value_for(name).presence is Presence.VALUE
                and value_for(name).raw is not None
                and _reference_exact(clause.profile, value_for(name).raw)
                == clause.value
                for name in clause.fields
            ):
                return False
        elif isinstance(clause, YearClause):
            if not any(
                value_for(name).presence is Presence.VALUE
                and value_for(name).raw is not None
                and _reference_exact("year", value_for(name).raw) == str(clause.year)
                for name in clause.fields
            ):
                return False
        elif isinstance(clause, CityClause):
            matched = False
            for name in clause.fields:
                value = value_for(name)
                if value.presence is not Presence.VALUE or value.raw is None:
                    continue
                if _reference_exact("city", value.raw) == clause.canonical:
                    matched = True
                    break
                field = schema.view.resolve(name)
                if any(
                    _reference_exact("city", alias) == clause.canonical
                    and _reference_exact("city", value.raw)
                    == _reference_exact("city", alias)
                    for alias, _ in field.city_aliases
                ):
                    matched = True
                    break
            if not matched:
                return False
        elif isinstance(clause, TextClause):
            for term in clause.terms:
                if not any(
                    value_for(name).presence
                    in {Presence.VALUE, Presence.LITERAL_NULL}
                    and value_for(name).raw is not None
                    and term in set(_reference_tokens(value_for(name).raw))
                    for name in clause.fields
                ):
                    return False
        elif isinstance(clause, PrefixClause):
            if not any(
                value_for(name).presence is Presence.VALUE
                and value_for(name).raw is not None
                and any(
                    token.startswith(clause.prefix)
                    for token in _reference_tokens(value_for(name).raw)
                )
                for name in clause.fields
            ):
                return False
        else:
            return False
    return True


def _source_manifest(bundle_root: Path) -> dict[str, Any]:
    value = _strict_json_loads((bundle_root / "source-manifest.json").read_bytes())
    if not isinstance(value, dict):
        raise IntegrityError(
            "derived_source_manifest_invalid",
            "source manifest must be an object",
        )
    return value


def _query_derived_bundle_verified(
    root: Path,
    request: QueryRequest,
    *,
    verification: Mapping[str, Any],
    import_id: str | None = None,
) -> tuple[str, ...]:
    source_manifest = _source_manifest(root)
    schemas = _schemas_from_manifest(source_manifest)
    plans: dict[str, QueryPlan] = {}
    first_error: ContractError | None = None
    for schema_fp, schema in schemas.items():
        try:
            plans[schema_fp] = QueryPlanner(schema.view).plan(request)
        except ContractError as exc:
            first_error = first_error or exc
    if not plans:
        if first_error is not None:
            raise StorageError(first_error.code, first_error.message)
        raise StorageError(
            "derived_query_invalid",
            "query has no searchable schema",
        )
    imports = _imports_from_manifest(source_manifest)
    sequences = {
        import_key: int(value["sequence"])
        for import_key, value in imports.items()
    }
    matches: list[tuple[int, int, str]] = []
    seen: set[str] = set()
    manifest = _strict_json_loads((root / "derived-manifest.json").read_bytes())
    for exported in _iter_export_records(root, manifest):
        record_bytes = exported["record_json"]
        record = _strict_json_loads(record_bytes)
        if not isinstance(record, dict):
            raise IntegrityError(
                "derived_record_invalid",
                "derived record is not an object",
            )
        occurrence = str(record["occurrence_id"])
        current_import = str(record["import_id"])
        if import_id is not None and current_import != import_id:
            continue
        schema_fp = str(record["schema_fp"])
        schema = schemas.get(schema_fp)
        plan = plans.get(schema_fp)
        if schema is None or plan is None:
            continue
        if _reference_match(record, schema, plan):
            if occurrence in seen:
                continue
            seen.add(occurrence)
            matches.append(
                (
                    sequences[current_import],
                    int(record["row_ordinal"]),
                    occurrence,
                )
            )
    matches.sort()
    if verification["generation_id"] != str(source_manifest["generation_id"]):
        raise IntegrityError(
            "derived_generation_mismatch",
            "derived query source generation is inconsistent",
        )
    return tuple(item[2] for item in matches)


def query_derived_bundle(
    bundle_root: str | Path,
    request: QueryRequest,
    *,
    import_id: str | None = None,
) -> tuple[str, ...]:
    root = Path(bundle_root)
    verification = verify_derived_bundle(root)
    return _query_derived_bundle_verified(
        root,
        request,
        verification=verification,
        import_id=import_id,
    )


def compare_derived_oracle(
    store: Any,
    bundle_root: str | Path,
    requests: Iterable[QueryRequest],
) -> dict[str, Any]:
    root = Path(bundle_root)
    verification = verify_derived_bundle(root)
    checked = 0
    for request in requests:
        if request.cursor is not None:
            raise StorageError(
                "derived_oracle_cursor_unsupported",
                "derived oracle comparison requires a query without a cursor",
            )
        expected = _query_derived_bundle_verified(
            root,
            request,
            verification=verification,
        )
        if len(expected) > request.limit:
            raise StorageError(
                "derived_oracle_limit",
                "derived oracle comparison requires a page large enough for all matches",
            )
        actual = store.search(request)
        if not actual.complete:
            raise StorageError(
                "derived_oracle_search_unavailable",
                "serving search was not complete during derived oracle comparison",
            )
        actual_ids = tuple(item.occurrence_id for item in actual.results)
        if actual_ids != expected or actual.total != len(expected):
            raise StorageError(
                "derived_oracle_mismatch",
                f"derived oracle result mismatch for query {request.query!r}",
            )
        checked += 1
    return {
        "status": "PASS",
        "generation_id": verification["generation_id"],
        "queries_checked": checked,
        "serving_truth": "unchanged",
    }


def _build_duckdb(root: Path, manifest: Mapping[str, Any]) -> str:
    duckdb = _load_optional_duckdb()
    database = root / "bundle.duckdb"
    try:
        with duckdb.connect(str(database)) as connection:
            connection.execute(
                "CREATE TABLE records AS SELECT * FROM read_parquet(?)",
                [str(root / "records.parquet")],
            )
            connection.execute(
                "CREATE TABLE fields AS SELECT * FROM read_parquet(?)",
                [str(root / "fields.parquet")],
            )
            connection.execute(
                "CREATE TABLE derived_metadata (key VARCHAR, value VARCHAR)"
            )
            connection.executemany(
                "INSERT INTO derived_metadata VALUES (?, ?)",
                [
                    ("format", DERIVED_FORMAT),
                    ("generation_id", str(manifest["generation_id"])),
                    (
                        "source_manifest_sha256",
                        str(manifest["source_manifest_sha256"]),
                    ),
                ],
            )
            connection.execute("CHECKPOINT")
    except Exception as exc:
        database.unlink(missing_ok=True)
        raise StorageError(
            "derived_duckdb_build_failed",
            "DuckDB could not materialize the derived Parquet tables",
        ) from exc
    _fsync_file(database)
    return "PASS"


def export_derived_bundle(
    store: Any,
    destination: str | Path,
    *,
    backend: str = "portable",
    build_duckdb: bool = False,
    batch_rows: int = DEFAULT_BATCH_ROWS,
) -> DerivedReceipt:
    if backend not in {"portable", "parquet"}:
        raise StorageError(
            "derived_backend_invalid",
            "derived backend must be portable or parquet",
        )
    if build_duckdb and backend != "parquet":
        raise StorageError(
            "derived_duckdb_requires_parquet",
            "DuckDB materialization requires the Parquet backend",
        )
    if batch_rows < 1 or batch_rows > 65_536:
        raise StorageError(
            "derived_batch_invalid",
            "derived batch_rows must be between 1 and 65536",
        )
    output = Path(destination).expanduser()
    _validate_destination(store, output)
    output.parent.mkdir(parents=True, exist_ok=True)
    stage: Path | None = None
    sink: Any | None = None
    reader: Any | None = None
    receipt: DerivedReceipt | None = None
    with store.migration_barrier():
        before_binding = store.manager.current_binding()
        reader = store.manager.open()
        try:
            source_manifest_path = reader.root / "manifest.json"
            source_manifest_bytes = source_manifest_path.read_bytes()
            source_manifest = _strict_json_loads(source_manifest_bytes)
            if not isinstance(source_manifest, dict):
                raise StorageError(
                    "derived_source_manifest_invalid",
                    "serving generation manifest is not an object",
                )
            schemas = _schemas_from_manifest(source_manifest)
            imports = _imports_from_manifest(source_manifest)
            sequences = {
                import_id: int(item["sequence"])
                for import_id, item in imports.items()
            }
            expected_rows = int(source_manifest["row_count"])
            source_hash = sha256_bytes(source_manifest_bytes)
            stage = Path(
                tempfile.mkdtemp(
                    prefix=f".{output.name}.staging-",
                    dir=str(output.parent),
                )
            )
            sink = _make_sink(stage, backend=backend, batch_rows=batch_rows)
            canonical_digest = hashlib.sha256()
            fields_digest = hashlib.sha256()
            occurrence_ids: set[str] = set()
            row_count = 0
            field_count = 0
            try:
                for record in reader.iter_records():
                    record_bytes = _canonical_record_bytes(record)
                    occurrence = str(record.get("occurrence_id", ""))
                    if not occurrence or occurrence in occurrence_ids:
                        raise StorageError(
                            "derived_identity_invalid",
                            "serving generation contains a missing or duplicate occurrence ID",
                        )
                    occurrence_ids.add(occurrence)
                    import_id = str(record.get("import_id", ""))
                    if import_id not in sequences:
                        raise StorageError(
                            "derived_identity_invalid",
                            "serving record references an unknown import",
                        )
                    schema_fp = str(record.get("schema_fp", ""))
                    schema = schemas.get(schema_fp)
                    if schema is None:
                        raise StorageError(
                            "derived_identity_invalid",
                            "serving record references an unknown schema",
                        )
                    exported = _record_row(
                        generation_id=reader.generation_id,
                        sequence=sequences[import_id],
                        record=record,
                        record_bytes=record_bytes,
                    )
                    field_rows = tuple(_field_rows(record, schema))
                    sink.append(exported, field_rows)
                    _digest_update(canonical_digest, record_bytes)
                    for field_row in field_rows:
                        _digest_update(fields_digest, _field_digest_row(field_row))
                    row_count += 1
                    field_count += len(field_rows)
            except BaseException:
                sink.abort()
                sink = None
                raise
            sink.close()
            sink = None
            if row_count != expected_rows:
                raise StorageError(
                    "derived_row_count_mismatch",
                    "serving row count changed during derived export",
                )
            _write_atomic(stage / "source-manifest.json", source_manifest_bytes)
            duckdb_status = "not_requested"
            manifest = {
                "format": DERIVED_FORMAT,
                "schema_version": DERIVED_SCHEMA_VERSION,
                "backend": backend,
                "generation_id": reader.generation_id,
                "source_manifest_sha256": source_hash,
                "row_count": row_count,
                "field_count": field_count,
                "canonical_sha256": canonical_digest.hexdigest(),
                "fields_sha256": fields_digest.hexdigest(),
                "query_semantics": DERIVED_QUERY_SEMANTICS,
                "duckdb_status": duckdb_status,
                "serving_truth": "never",
                "artifacts": [],
            }
            if build_duckdb:
                duckdb_status = _build_duckdb(stage, manifest)
                manifest["duckdb_status"] = duckdb_status
            artifacts: list[dict[str, Any]] = []
            for path in sorted(stage.rglob("*")):
                if not path.is_file() or path.name == "derived-manifest.json":
                    continue
                relative = str(path.relative_to(stage)).replace("\\", "/")
                artifacts.append(
                    {
                        "path": relative,
                        "bytes": path.stat().st_size,
                        "sha256": _sha256_file(path),
                    }
                )
            manifest["artifacts"] = artifacts
            _write_atomic(
                stage / "derived-manifest.json",
                (canonical_json(manifest) + "\n").encode("utf-8"),
            )
            verified = verify_derived_bundle(stage)
            if store.manager.current_binding() != before_binding:
                raise StorageError(
                    "derived_source_changed",
                    "serving CURRENT changed during derived export",
                )
            if output.exists():
                raise StorageError(
                    "derived_destination_exists",
                    "derived output was created concurrently",
                )
            stage.rename(output)
            stage = None
            if store.manager.current_binding() != before_binding:
                shutil.rmtree(output, ignore_errors=True)
                raise StorageError(
                    "derived_source_changed",
                    "serving CURRENT changed during derived export publication",
                )
            receipt = DerivedReceipt(
                bundle_root=str(output),
                generation_id=str(verified["generation_id"]),
                source_manifest_sha256=str(verified["source_manifest_sha256"]),
                row_count=int(verified["row_count"]),
                field_count=int(verified["field_count"]),
                canonical_sha256=str(verified["canonical_sha256"]),
                fields_sha256=str(verified["fields_sha256"]),
                backend=str(verified["backend"]),
                duckdb_status=str(verified["duckdb_status"]),
                artifacts=tuple(verified["artifacts"]),
            )
        finally:
            if sink is not None:
                sink.abort()
            if reader is not None:
                reader.close()
            if stage is not None:
                shutil.rmtree(stage, ignore_errors=True)
    if receipt is None:
        raise StorageError(
            "derived_export_failed",
            "derived export did not produce a receipt",
        )
    return receipt
