from __future__ import annotations

import hashlib
import heapq
import json
import os
import errno
import shutil
import sqlite3
import sys
import threading
import time
import uuid
from collections import defaultdict
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator

from phase0.contract import (
    CityClause,
    ExactClause,
    FieldValue,
    PrefixClause,
    QueryPlan,
    Presence,
    TextClause,
    YearClause,
)
from phase0.planner import exact_key, tokenize_text

from .catalog import Catalog, utc_now
from .compact import (
    FRAMED_VERSION,
    CompactIndexBuilder,
    CompactIndexReader,
    _canonical_digest,
    _wire_indexable_raw,
)
from .errors import IntegrityError, Phase1Error, RecoveryRequired, StorageError
from .ids import canonical_json, new_id, sha256_json
from .io import write_all
from .lcr import (
    LCRReader,
    LCRWriter,
    SERVING_BROTLI_BLOCK_TARGET,
    payload_format_for_path,
)
from .schema import SchemaDescriptor
from .postings import (
    BINARY_LEXICON_FORMAT,
    POSTINGS_FORMAT,
    build_postings,
    build_postings_v2,
    open_postings_reader,
)


def sha256_file(path: Path) -> tuple[int, str]:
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



_DEEP_VALIDATOR_VERSION = "generation-deep-v1"
_MIGRATION_FENCE_NAME = "storage-location.migration.json"
COMPACT_DIFFERENTIAL_METHOD = "compact-payload-semantic-differential-v1"


def _log(message: str) -> None:
    # stderr: CLI stdout is a machine-readable JSON contract.
    if os.environ.get("LEAD_AGGREGATOR_PROGRESS", "1") != "0":
        print(message, file=sys.stderr, flush=True)


def _validation_cert_path(storage_root: Path, generation_id: str) -> Path:
    return (
        storage_root
        / "catalog"
        / "validation-certs"
        / f"{generation_id}.json"
    )


def _read_validation_cert(
    storage_root: Path,
    generation_id: str,
) -> dict[str, Any] | None:
    """Best-effort read; any problem degrades to a full deep revalidation."""

    try:
        value = json.loads(
            _validation_cert_path(storage_root, generation_id).read_text(
                encoding="utf-8"
            )
        )
    except (OSError, ValueError):
        return None
    return value if isinstance(value, dict) else None


def _remove_validation_cert(storage_root: Path, generation_id: str) -> None:
    """Remove a validation cache only after its generation is gone."""

    try:
        _validation_cert_path(storage_root, generation_id).unlink(missing_ok=True)
    except OSError:
        # A certificate is an optimization, never serving truth. If a
        # platform temporarily refuses removal, the next reclamation pass can
        # retry without changing correctness.
        return


def _write_validation_cert(
    storage_root: Path,
    generation_id: str,
    *,
    manifest_hash: str,
    physical_row_count: int,
) -> None:
    """Persist a deep-validation certificate.

    Soundness: the manifest lists every artifact's sha256 and byte length,
    and validate_generation verifies those hashes against the live bytes on
    every call BEFORE consulting a certificate. A manifest hash therefore
    pins the exact artifact bytes, and the deep projection is a pure
    function of those bytes plus the validator version, so a matching
    certificate proves the deep walk already passed on identical bytes.
    A forged or stale certificate can only cause extra validation work,
    never a weaker check, because any artifact tampering flips a hash
    before the certificate is consulted.
    """

    payload = (
        json.dumps(
            {
                "validator": _DEEP_VALIDATOR_VERSION,
                "generation_id": generation_id,
                "manifest_hash": manifest_hash,
                "physical_row_count": physical_row_count,
                "validated_at": utc_now(),
            },
            ensure_ascii=False,
            indent=2,
        )
        + "\n"
    ).encode("utf-8")
    try:
        path = _validation_cert_path(storage_root, generation_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        _atomic_write(path, payload)
    except OSError:
        pass


def _flush_file(path: Path) -> None:
    # Windows requires a writable handle for FlushFileBuffers/os.fsync.
    # The file is already sealed, so r+b gives the durability barrier without
    # changing its contents.
    with path.open("r+b") as handle:
        os.fsync(handle.fileno())


def _sync_directory(path: Path) -> None:
    """Persist a directory entry where the host filesystem exposes that seam."""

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


def _safe_relative(
    root: Path,
    relative: str,
    *,
    storage_root: Path | None = None,
) -> Path:
    base = (storage_root or root).resolve()
    candidate = (base / relative).resolve()
    try:
        candidate.relative_to(base)
    except ValueError as exc:
        raise IntegrityError("invalid_manifest", "manifest path escapes generation") from exc
    return candidate


def _atomic_write(path: Path, content: bytes) -> None:
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        with temporary.open("wb") as handle:
            write_all(handle, content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        _sync_directory(path.parent)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


class CrossProcessFileLock:
    """Small re-entrant process lock backed by an OS file lock."""

    def __init__(
        self,
        path: str | Path,
        *,
        timeout_seconds: float = 30.0,
        busy_code: str = "lock_busy",
    ):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.timeout_seconds = float(timeout_seconds)
        if self.timeout_seconds < 0:
            raise ValueError("timeout_seconds must be non-negative")
        self.busy_code = busy_code
        self._local = threading.RLock()
        self._state = threading.local()
        self._handle: Any | None = None

    @staticmethod
    def _try_lock(handle: Any) -> bool:
        if os.name == "nt":
            import msvcrt

            try:
                handle.seek(0)
                msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                return True
            except OSError:
                return False

        import fcntl

        try:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            return True
        except OSError as exc:
            if exc.errno in {errno.EACCES, errno.EAGAIN}:
                return False
            raise

    @staticmethod
    def _unlock(handle: Any) -> None:
        if os.name == "nt":
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
            return
        import fcntl

        fcntl.flock(handle.fileno(), fcntl.LOCK_UN)

    def acquire(self) -> bool:
        self._local.acquire()
        depth = int(getattr(self._state, "depth", 0))
        if depth:
            self._state.depth = depth + 1
            return True

        handle = None
        try:
            handle = self.path.open("a+b")
            handle.seek(0, os.SEEK_END)
            if handle.tell() == 0:
                handle.write(b"\0")
                handle.flush()
                os.fsync(handle.fileno())
            deadline = time.monotonic() + self.timeout_seconds
            while True:
                if self._try_lock(handle):
                    self._handle = handle
                    self._state.depth = 1
                    return True
                if time.monotonic() >= deadline:
                    raise StorageError(
                        self.busy_code,
                        "another process holds the storage lock",
                    )
                time.sleep(min(0.02, max(0.001, deadline - time.monotonic())))
        except Exception:
            if handle is not None:
                handle.close()
            self._local.release()
            raise

    def release(self) -> None:
        depth = int(getattr(self._state, "depth", 0))
        if depth <= 0:
            raise RuntimeError("lock is not held by the current thread")
        if depth > 1:
            self._state.depth = depth - 1
            self._local.release()
            return
        handle = self._handle
        self._handle = None
        self._state.depth = 0
        try:
            if handle is not None:
                try:
                    self._unlock(handle)
                finally:
                    handle.close()
        finally:
            self._local.release()

    def __enter__(self) -> "CrossProcessFileLock":
        self.acquire()
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.release()


class DurableReaderLease:
    """Crash-tolerant reader hold represented by an expiring lease file."""

    def __init__(
        self,
        lease_path: str | Path,
        *,
        generation_id: str,
        owner_id: str,
        owner_epoch: int,
        ttl_seconds: float,
        registry_lock: CrossProcessFileLock,
    ):
        self.path = Path(lease_path)
        self.generation_id = generation_id
        self.owner_id = owner_id
        self.owner_epoch = int(owner_epoch)
        self.ttl_seconds = float(ttl_seconds)
        if self.ttl_seconds <= 0:
            raise ValueError("ttl_seconds must be positive")
        self.registry_lock = registry_lock
        self.lease_id = self.path.stem
        self._created_at = time.time()
        self._expires_at = 0.0
        self._last_heartbeat_at = 0.0
        self._closed = True

    def _payload(self, expires_at: float) -> dict[str, Any]:
        return {
            "version": 1,
            "lease_id": self.lease_id,
            "generation_id": self.generation_id,
            "owner_id": self.owner_id,
            "owner_epoch": self.owner_epoch,
            "created_at": self._created_at,
            "expires_at": expires_at,
        }

    def acquire(self) -> None:
        with self.registry_lock:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            self._expires_at = time.time() + self.ttl_seconds
            self._last_heartbeat_at = time.time()
            _atomic_write(
                self.path,
                (canonical_json(self._payload(self._expires_at)) + "\n").encode("utf-8"),
            )
            self._closed = False

    def _expired(self) -> RecoveryRequired:
        return RecoveryRequired(
            "snapshot_expired",
            "the requested snapshot lease has expired",
        )

    def heartbeat(self) -> None:
        now = time.time()
        if self._closed or now >= self._expires_at:
            raise self._expired()
        if now < self._last_heartbeat_at + self.ttl_seconds / 3:
            return
        with self.registry_lock:
            try:
                current = json.loads(self.path.read_text(encoding="utf-8"))
            except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
                raise self._expired() from exc
            if (
                not isinstance(current, dict)
                or current.get("lease_id") != self.lease_id
                or current.get("generation_id") != self.generation_id
                or current.get("owner_id") != self.owner_id
                or current.get("owner_epoch") != self.owner_epoch
                or type(current.get("expires_at")) not in {int, float}
                or float(current["expires_at"]) <= now
            ):
                raise self._expired()
            self._expires_at = now + self.ttl_seconds
            self._last_heartbeat_at = now
            _atomic_write(
                self.path,
                (canonical_json(self._payload(self._expires_at)) + "\n").encode("utf-8"),
            )

    def close(self) -> None:
        if self._closed:
            return
        with self.registry_lock:
            self.path.unlink(missing_ok=True)
        self._closed = True


_GENERATION_V1 = "lead-aggregator-generation-v1"
_GENERATION_V2 = "lead-aggregator-generation-v2"
_SUPPORTED_INDEX_FORMATS = {
    "sqlite-sidecar-v1",
    "sqlite-sidecar-v2",
    "sqlite-sidecar-v3",
    "compact-sidecar-v1",
    "compact-sidecar-v2",
}
_SUPPORTED_PAYLOAD_FORMATS = {
    "lcr1-plain",
    "lcr2-blocked-zlib",
    "lcrb-blocked-brotli",
    "lcr-mixed-v1",
}
_SUPPORTED_POSTINGS_FORMATS = {POSTINGS_FORMAT, BINARY_LEXICON_FORMAT}
_HEX_DIGEST = set("0123456789abcdef")
_UNSET = object()


def _manifest_invalid(message: str) -> IntegrityError:
    return IntegrityError("invalid_manifest", message)


def _required_dict(value: Any, name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise _manifest_invalid(f"{name} must be an object")
    return value


def _required_list(value: Any, name: str) -> list[Any]:
    if not isinstance(value, list):
        raise _manifest_invalid(f"{name} must be an array")
    return value


def _required_string(value: Any, name: str) -> str:
    if not isinstance(value, str) or not value:
        raise _manifest_invalid(f"{name} must be a non-empty string")
    return value


def _required_nonnegative_int(value: Any, name: str) -> int:
    if type(value) is not int or value < 0:
        raise _manifest_invalid(f"{name} must be a non-negative integer")
    return value


def _optional_string(value: Any, name: str) -> str | None:
    if value is None:
        return None
    return _required_string(value, name)


def _require_keys(
    value: dict[str, Any],
    *,
    required: set[str],
    allowed: set[str],
    name: str,
) -> None:
    missing = required.difference(value)
    unknown = set(value).difference(allowed)
    if missing:
        raise _manifest_invalid(
            f"{name} is missing keys: {', '.join(sorted(missing))}"
        )
    if unknown:
        raise _manifest_invalid(
            f"{name} has unknown keys: {', '.join(sorted(unknown))}"
        )


def _validate_digest(value: Any, name: str) -> str:
    digest = _required_string(value, name)
    if len(digest) != 64 or any(char not in _HEX_DIGEST for char in digest):
        raise _manifest_invalid(f"{name} must be a lowercase SHA-256 digest")
    return digest


def _validate_artifact_descriptor(
    value: Any,
    *,
    name: str,
    seen_paths: set[str],
) -> dict[str, Any]:
    item = _required_dict(value, name)
    _require_keys(
        item,
        required={"path", "byte_length", "sha256"},
        allowed={"path", "byte_length", "sha256"},
        name=name,
    )
    relative = _required_string(item["path"], f"{name}.path")
    if "\\" in relative or relative.startswith("/") or "\x00" in relative:
        raise _manifest_invalid(f"{name}.path is not a safe relative POSIX path")
    parts = relative.split("/")
    if any(part in {"", ".", ".."} for part in parts):
        raise _manifest_invalid(f"{name}.path is not a normalized relative path")
    if relative in seen_paths:
        raise _manifest_invalid(f"duplicate artifact path: {relative}")
    seen_paths.add(relative)
    byte_length = _required_nonnegative_int(
        item["byte_length"],
        f"{name}.byte_length",
    )
    digest = _validate_digest(item["sha256"], f"{name}.sha256")
    return {
        "path": relative,
        "byte_length": byte_length,
        "sha256": digest,
    }


def _validate_schema_map(value: Any) -> dict[str, dict[str, Any]]:
    schemas_value = _required_dict(value, "schemas")
    schemas: dict[str, dict[str, Any]] = {}
    for key, raw_schema in schemas_value.items():
        schema_fp = _required_string(key, "schema key")
        schema_json = _required_dict(raw_schema, f"schema {schema_fp}")
        try:
            descriptor = SchemaDescriptor.from_json(schema_json)
        except (KeyError, TypeError, ValueError) as exc:
            raise _manifest_invalid(f"schema {schema_fp} is invalid") from exc
        if descriptor.schema_fp != schema_fp:
            raise _manifest_invalid(
                f"schema key does not match descriptor fingerprint: {schema_fp}"
            )
        descriptor_without_fp = {
            "fields": descriptor.view.to_json()["fields"],
            "parser_profile": descriptor.parser_profile,
            "encoding": descriptor.encoding,
            "delimiter": descriptor.delimiter,
            "null_policy": descriptor.null_policy,
        }
        expected_fp = f"schema-{sha256_json(descriptor_without_fp)[:32]}"
        if expected_fp != schema_fp:
            raise _manifest_invalid(
                f"schema fingerprint does not match schema content: {schema_fp}"
            )
        schemas[schema_fp] = schema_json
    return schemas


def _validate_imports(
    value: Any,
    *,
    schemas: dict[str, dict[str, Any]],
) -> tuple[list[dict[str, Any]], dict[str, dict[str, Any]], dict[int, str]]:
    imports_value = _required_list(value, "imports")
    imports: list[dict[str, Any]] = []
    by_id: dict[str, dict[str, Any]] = {}
    by_sequence: dict[int, str] = {}
    required = {
        "import_id",
        "source_id",
        "source_label",
        "source_digest",
        "source_bytes",
        "schema_fp",
        "sequence",
        "row_count",
        "rejected_count",
    }
    optional = {
        "source_format",
        "parser_profile",
        "members",
    }
    for position, raw_import in enumerate(imports_value):
        item = _required_dict(raw_import, f"imports[{position}]")
        _require_keys(
            item,
            required=required,
            allowed=required | optional,
            name=f"imports[{position}]",
        )
        import_id = _required_string(
            item["import_id"],
            f"imports[{position}].import_id",
        )
        if import_id in by_id:
            raise _manifest_invalid(f"duplicate import_id: {import_id}")
        source_id = _required_string(
            item["source_id"],
            f"imports[{position}].source_id",
        )
        source_label = _required_string(
            item["source_label"],
            f"imports[{position}].source_label",
        )
        source_digest = _validate_digest(
            item["source_digest"],
            f"imports[{position}].source_digest",
        )
        source_bytes = _required_nonnegative_int(
            item["source_bytes"],
            f"imports[{position}].source_bytes",
        )
        schema_fp = _required_string(
            item["schema_fp"],
            f"imports[{position}].schema_fp",
        )
        if schema_fp not in schemas:
            raise _manifest_invalid(
                f"import references unknown schema: {schema_fp}"
            )
        sequence = _required_nonnegative_int(
            item["sequence"],
            f"imports[{position}].sequence",
        )
        if sequence in by_sequence:
            raise _manifest_invalid(f"duplicate import sequence: {sequence}")
        row_count = _required_nonnegative_int(
            item["row_count"],
            f"imports[{position}].row_count",
        )
        rejected_count = _required_nonnegative_int(
            item["rejected_count"],
            f"imports[{position}].rejected_count",
        )
        normalized = {
            "import_id": import_id,
            "source_id": source_id,
            "source_label": source_label,
            "source_digest": source_digest,
            "source_bytes": source_bytes,
            "schema_fp": schema_fp,
            "sequence": sequence,
            "row_count": row_count,
            "rejected_count": rejected_count,
        }
        if "source_format" in item:
            normalized["source_format"] = _required_string(
                item["source_format"],
                f"imports[{position}].source_format",
            )
        if "parser_profile" in item:
            normalized["parser_profile"] = _required_string(
                item["parser_profile"],
                f"imports[{position}].parser_profile",
            )
        if "members" in item:
            raw_members = _required_list(
                item["members"],
                f"imports[{position}].members",
            )
            members: list[dict[str, Any]] = []
            member_ids: set[str] = set()
            logical_paths: set[str] = set()
            for member_position, raw_member in enumerate(raw_members):
                member = _required_dict(
                    raw_member,
                    f"imports[{position}].members[{member_position}]",
                )
                member_required = {
                    "member_id",
                    "logical_path",
                    "member_digest",
                    "member_bytes",
                    "format",
                    "parser_profile",
                    "encoding",
                    "delimiter",
                    "member_schema_fp",
                }
                member_optional = {"container", "table_name"}
                _require_keys(
                    member,
                    required=member_required,
                    allowed=member_required | member_optional,
                    name=f"imports[{position}].members[{member_position}]",
                )
                member_id = _required_string(
                    member["member_id"],
                    f"imports[{position}].members[{member_position}].member_id",
                )
                logical_path = _required_string(
                    member["logical_path"],
                    f"imports[{position}].members[{member_position}].logical_path",
                )
                if "\x00" in logical_path or "\\" in logical_path:
                    raise _manifest_invalid(
                        f"imports[{position}].members[{member_position}].logical_path is unsafe"
                    )
                if member_id in member_ids:
                    raise _manifest_invalid(
                        f"duplicate member_id: {member_id}"
                    )
                if logical_path in logical_paths:
                    raise _manifest_invalid(
                        f"duplicate member logical_path: {logical_path}"
                    )
                member_ids.add(member_id)
                logical_paths.add(logical_path)
                member_digest = _validate_digest(
                    member["member_digest"],
                    f"imports[{position}].members[{member_position}].member_digest",
                )
                member_bytes_value = member["member_bytes"]
                if member_bytes_value is not None:
                    member_bytes_value = _required_nonnegative_int(
                        member_bytes_value,
                        f"imports[{position}].members[{member_position}].member_bytes",
                    )
                member_normalized = {
                    "member_id": member_id,
                    "logical_path": logical_path,
                    "member_digest": member_digest,
                    "member_bytes": member_bytes_value,
                    "format": _required_string(
                        member["format"],
                        f"imports[{position}].members[{member_position}].format",
                    ),
                    "parser_profile": _required_string(
                        member["parser_profile"],
                        f"imports[{position}].members[{member_position}].parser_profile",
                    ),
                    "encoding": _required_string(
                        member["encoding"],
                        f"imports[{position}].members[{member_position}].encoding",
                    ),
                    "delimiter": _required_string(
                        member["delimiter"],
                        f"imports[{position}].members[{member_position}].delimiter",
                    ),
                    "member_schema_fp": _required_string(
                        member["member_schema_fp"],
                        f"imports[{position}].members[{member_position}].member_schema_fp",
                    ),
                }
                for optional_key in member_optional:
                    if optional_key in member:
                        member_normalized[optional_key] = _required_string(
                            member[optional_key],
                            f"imports[{position}].members[{member_position}].{optional_key}",
                        )
                members.append(member_normalized)
            if not members:
                raise _manifest_invalid(
                    f"imports[{position}].members must not be empty"
                )
            normalized["members"] = members
        imports.append(normalized)
        by_id[import_id] = normalized
        by_sequence[sequence] = import_id
    return imports, by_id, by_sequence


def _table_columns(connection: sqlite3.Connection, table: str) -> set[str]:
    try:
        rows = connection.execute(
            f'PRAGMA table_info("{table}")'
        ).fetchall()
    except sqlite3.Error as exc:
        raise IntegrityError("invalid_index", "index schema could not be inspected") from exc
    return {str(row[1]) for row in rows}


def _validate_index_shape(
    index_path: Path,
    *,
    index_format: str,
) -> sqlite3.Connection:
    try:
        connection = sqlite3.connect(
            f"file:{index_path.as_posix()}?mode=ro",
            uri=True,
        )
        connection.row_factory = sqlite3.Row
        tables = {
            str(row[0])
            for row in connection.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table'"
            ).fetchall()
        }
        required_tables = {"records", "fields", "exact", "token"}
        if index_format in {"sqlite-sidecar-v2", "sqlite-sidecar-v3"}:
            required_tables.add("tokens")
        if not required_tables.issubset(tables):
            missing = required_tables.difference(tables)
            raise IntegrityError(
                "invalid_index",
                f"index is missing tables: {', '.join(sorted(missing))}",
            )
        required_record_columns = {
            "occ_key",
            "occurrence_id",
            "import_id",
            "row_ordinal",
            "schema_fp",
            "canonical_record_id",
            "payload_offset",
            "payload_length",
        }
        record_columns = _table_columns(connection, "records")
        if index_format in {"sqlite-sidecar-v1", "sqlite-sidecar-v2"}:
            required_record_columns.add("sequence")
        if not required_record_columns.issubset(record_columns):
            raise IntegrityError(
                "invalid_index",
                "index records table has an incompatible schema",
            )
        if index_format == "sqlite-sidecar-v3" and "sequence" in record_columns:
            raise IntegrityError(
                "invalid_index",
                "sqlite-sidecar-v3 must derive sequence from the manifest",
            )
        if not {"field_id", "field_name"}.issubset(
            _table_columns(connection, "fields")
        ):
            raise IntegrityError(
                "invalid_index",
                "index fields table has an incompatible schema",
            )
        exact_columns = _table_columns(connection, "exact")
        if not {"profile", "field_id", "key", "occ_key"}.issubset(exact_columns):
            raise IntegrityError(
                "invalid_index",
                "index exact table has an incompatible schema",
            )
        token_columns = _table_columns(connection, "token")
        expected_token_columns = {"field_id", "occ_key"}
        expected_token_columns.add(
            "token_id"
            if index_format in {"sqlite-sidecar-v2", "sqlite-sidecar-v3"}
            else "token"
        )
        if not expected_token_columns.issubset(token_columns):
            raise IntegrityError(
                "invalid_index",
                "index token table has an incompatible schema",
            )
        if index_format in {"sqlite-sidecar-v2", "sqlite-sidecar-v3"} and not {
            "token_id",
            "token",
        }.issubset(_table_columns(connection, "tokens")):
            raise IntegrityError(
                "invalid_index",
                "index token dictionary has an incompatible schema",
            )
        return connection
    except IntegrityError:
        connection.close()
        raise
    except (OSError, sqlite3.Error) as exc:
        try:
            connection.close()
        except Exception:
            pass
        raise IntegrityError("invalid_index", "index could not be opened") from exc


def _validate_postings_projection(
    *,
    index_path: Path,
    postings_path: Path,
    lexicon_path: Path,
    segment_id: str,
) -> None:
    """Validate sidecar structure and bind every entry to the SQLite schema."""

    try:
        connection = sqlite3.connect(index_path)
        field_ids = {
            int(row[0])
            for row in connection.execute("SELECT field_id FROM fields")
        }
        token_keys = {
            (int(row[0]), str(row[1]))
            for row in connection.execute(
                """
                SELECT token.field_id, tokens.token
                FROM token
                JOIN tokens ON tokens.token_id = token.token_id
                GROUP BY token.field_id, tokens.token
                """
            )
        }
        with open_postings_reader(
            postings_path,
            lexicon_path,
            expected_segment_id=segment_id,
        ) as reader:
            for field_id, token, _ in reader.iter_entries():
                if field_id not in field_ids or (field_id, token) not in token_keys:
                    raise IntegrityError(
                        "postings_index_mismatch",
                        f"{segment_id} postings entry is not present in SQLite",
                    )
    except IntegrityError:
        raise
    except (OSError, UnicodeDecodeError, json.JSONDecodeError, sqlite3.Error) as exc:
        raise IntegrityError(
            "invalid_postings",
            f"{segment_id} postings projection could not be validated",
        ) from exc
    finally:
        try:
            connection.close()
        except UnboundLocalError:
            pass


def _validate_postings_proof(
    value: Any,
    *,
    segment_id: str,
    index_item: dict[str, Any],
    postings_item: dict[str, Any],
    lexicon_item: dict[str, Any],
    method: str,
) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise _manifest_invalid(
            f"segment {segment_id} postings completeness proof is invalid"
        )
    required = {
        "status",
        "method",
        "segment_id",
        "index_sha256",
        "postings_sha256",
        "lexicon_sha256",
        "index_byte_length",
        "postings_byte_length",
        "lexicon_byte_length",
        "entry_count",
        "posting_count",
    }
    if set(value) != required:
        raise _manifest_invalid(
            f"segment {segment_id} postings completeness proof shape is invalid"
        )
    if value["status"] != "verified" or value["method"] != method:
        raise _manifest_invalid(
            f"segment {segment_id} postings completeness proof is not verified"
        )
    if value["segment_id"] != segment_id:
        raise _manifest_invalid(
            f"segment {segment_id} postings proof is bound to another segment"
        )
    for key, descriptor in (
        ("index_sha256", index_item),
        ("postings_sha256", postings_item),
        ("lexicon_sha256", lexicon_item),
    ):
        if value[key] != descriptor["sha256"]:
            raise IntegrityError(
                "postings_proof_mismatch",
                f"segment {segment_id} postings proof hash is stale",
            )
    for key, descriptor in (
        ("index_byte_length", index_item),
        ("postings_byte_length", postings_item),
        ("lexicon_byte_length", lexicon_item),
    ):
        if type(value[key]) is not int or value[key] != descriptor["byte_length"]:
            raise IntegrityError(
                "postings_proof_mismatch",
                f"segment {segment_id} postings proof length is stale",
            )
    for key in ("entry_count", "posting_count"):
        if type(value[key]) is not int or value[key] < 0:
            raise _manifest_invalid(
                f"segment {segment_id} postings proof count is invalid"
            )
    return dict(value)


def _validate_semantic_completeness_proof(
    value: Any,
    *,
    segment_id: str,
    payload_item: dict[str, Any],
    index_item: dict[str, Any],
    segment_row_count: int,
    normalizer_version: str,
) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise _manifest_invalid(
            f"segment {segment_id} semantic completeness proof is invalid"
        )
    required = {
        "status",
        "method",
        "normalizer_version",
        "segment_id",
        "row_count",
        "field_count",
        "exact_entry_count",
        "exact_posting_count",
        "token_entry_count",
        "token_posting_count",
        "semantic_sha256",
        "payload_sha256",
        "payload_byte_length",
        "index_sha256",
        "index_byte_length",
    }
    if set(value) != required:
        raise _manifest_invalid(
            f"segment {segment_id} semantic completeness proof shape is invalid"
        )
    if (
        value["status"] != "verified"
        or value["method"] != COMPACT_DIFFERENTIAL_METHOD
        or value["normalizer_version"] != normalizer_version
        or value["segment_id"] != segment_id
    ):
        raise _manifest_invalid(
            f"segment {segment_id} semantic completeness proof is not verified"
        )
    proof_row_count = _required_nonnegative_int(
        value["row_count"],
        f"segments[{segment_id}].semantic_completeness.row_count",
    )
    if proof_row_count != segment_row_count:
        raise IntegrityError(
            "compact_proof_mismatch",
            f"segment {segment_id} semantic proof row count is stale",
        )
    for key, descriptor in (
        ("payload_sha256", payload_item),
        ("index_sha256", index_item),
    ):
        if value[key] != descriptor["sha256"]:
            raise IntegrityError(
                "compact_proof_mismatch",
                f"segment {segment_id} semantic proof hash is stale",
            )
    for key, descriptor in (
        ("payload_byte_length", payload_item),
        ("index_byte_length", index_item),
    ):
        if type(value[key]) is not int or value[key] != descriptor["byte_length"]:
            raise IntegrityError(
                "compact_proof_mismatch",
                f"segment {segment_id} semantic proof length is stale",
            )
    for key in (
        "field_count",
        "exact_entry_count",
        "exact_posting_count",
        "token_entry_count",
        "token_posting_count",
    ):
        if type(value[key]) is not int or value[key] < 0:
            raise _manifest_invalid(
                f"segment {segment_id} semantic proof count is invalid"
            )
    _validate_digest(
        value["semantic_sha256"],
        f"segments[{segment_id}].semantic_completeness.semantic_sha256",
    )
    return dict(value)


def _record_identity(record: dict[str, Any]) -> tuple[str, str, int, str, str] | None:
    required = (
        "occurrence_id",
        "import_id",
        "row_ordinal",
        "schema_fp",
        "canonical_record_id",
    )
    if not all(key in record for key in required):
        return None
    if not all(isinstance(record[key], str) and record[key] for key in required if key != "row_ordinal"):
        raise IntegrityError("invalid_payload", "record identity contains an invalid string")
    row_ordinal = record["row_ordinal"]
    if type(row_ordinal) is not int or row_ordinal < 0:
        raise IntegrityError("invalid_payload", "record row_ordinal is invalid")
    return (
        str(record["occurrence_id"]),
        str(record["import_id"]),
        row_ordinal,
        str(record["schema_fp"]),
        str(record["canonical_record_id"]),
    )


def _validate_compact_projection(
    *,
    payload_path: Path,
    index_path: Path,
    segment_name: str,
    imports: dict[str, dict[str, Any]],
    tombstones: set[str],
    schemas: dict[str, dict[str, Any]],
    require_identity: bool,
) -> int:
    """Validate compact locators and identity against the canonical payload."""

    index = CompactIndexReader(index_path)
    count = 0
    per_import: dict[str, list[int]] = defaultdict(list)
    try:
        with LCRReader(payload_path) as payload:
            rows = index.iter_rows()
            for offset, length, record in payload.iter_records():
                try:
                    import_number, row_ordinal, indexed_offset, indexed_length, digest = next(rows)
                except StopIteration as exc:
                    raise IntegrityError(
                        "index_payload_mismatch",
                        f"{segment_name} has more payload rows than compact index rows",
                    ) from exc
                if import_number >= len(index.import_ids):
                    raise IntegrityError(
                        "invalid_index",
                        f"{segment_name} compact import reference is invalid",
                    )
                import_id = index.import_ids[import_number]
                identity = _record_identity(record)
                if require_identity and identity is None:
                    raise IntegrityError(
                        "invalid_payload",
                        f"{segment_name} record identity is incomplete",
                    )
                if identity is not None:
                    occurrence_id, payload_import_id, payload_row_ordinal, schema_fp, canonical_id = identity
                    if schema_fp not in schemas:
                        raise IntegrityError(
                            "index_payload_mismatch",
                            f"{segment_name} references an unknown schema",
                        )
                    if imports and payload_import_id not in imports and payload_import_id not in tombstones:
                        raise IntegrityError(
                            "index_payload_mismatch",
                            f"{segment_name} references an unknown import",
                        )
                    expected_occurrence = f"occ-{import_id}-{row_ordinal}"
                    if (
                        payload_import_id != import_id
                        or payload_row_ordinal != row_ordinal
                        or occurrence_id != expected_occurrence
                        or (
                            digest is not None
                            and digest != _canonical_digest(canonical_id)
                        )
                    ):
                        raise IntegrityError(
                            "index_payload_mismatch",
                            f"{segment_name} compact identity does not match payload",
                        )
                if indexed_offset != offset or indexed_length != length:
                    raise IntegrityError(
                        "index_payload_mismatch",
                        f"{segment_name} compact locator does not match payload",
                    )
                per_import.setdefault(import_id, []).append(row_ordinal)
                count += 1
                if count % 200000 == 0:
                    _log(f"[validate] {segment_name}: checked {count} rows...")
            try:
                next(rows)
            except StopIteration:
                pass
            else:
                raise IntegrityError(
                    "index_payload_mismatch",
                    f"{segment_name} has more compact index rows than payload rows",
                )
    except IntegrityError:
        raise
    except (KeyError, TypeError, ValueError, OSError) as exc:
        raise IntegrityError(
            "index_payload_mismatch",
            f"{segment_name} compact projection could not be validated",
        ) from exc
    finally:
        close = getattr(index, "close", None)
        if close is not None:
            close()

    for import_id, ordinals in per_import.items():
        if import_id not in imports:
            continue
        expected_count = int(imports[import_id]["row_count"])
        if (
            len(ordinals) != expected_count
            or sorted(ordinals) != list(range(expected_count))
        ):
            raise IntegrityError(
                "row_count_mismatch",
                f"import {import_id} has incomplete row ordinals",
            )
    return count


def _validate_projection(
    *,
    payload_path: Path,
    index_path: Path,
    index_format: str,
    segment_name: str,
    imports: dict[str, dict[str, Any]],
    tombstones: set[str],
    schemas: dict[str, dict[str, Any]],
    require_identity: bool,
) -> int:
    if index_format in {"compact-sidecar-v1", "compact-sidecar-v2"}:
        return _validate_compact_projection(
            payload_path=payload_path,
            index_path=index_path,
            segment_name=segment_name,
            imports=imports,
            tombstones=tombstones,
            schemas=schemas,
            require_identity=require_identity,
        )
    connection = _validate_index_shape(index_path, index_format=index_format)
    count = 0
    try:
        if index_format == "sqlite-sidecar-v3":
            duplicate = connection.execute(
                """
                SELECT occurrence_id
                FROM records
                GROUP BY occurrence_id
                HAVING COUNT(*) > 1
                LIMIT 1
                """
            ).fetchone()
            if duplicate is not None:
                raise IntegrityError(
                    "duplicate_occurrence_id",
                    f"{segment_name} contains duplicate occurrence identity",
                )
        sequence_column = (
            "NULL AS sequence"
            if index_format == "sqlite-sidecar-v3"
            else "sequence"
        )
        with LCRReader(payload_path) as payload:
            index_rows = connection.execute(
                f"""
                SELECT occurrence_id, import_id, {sequence_column}, row_ordinal,
                       schema_fp, canonical_record_id,
                       payload_offset, payload_length
                FROM records
                ORDER BY occ_key
                """
            )
            for offset, length, record in payload.iter_records():
                try:
                    row = next(index_rows)
                except StopIteration as exc:
                    raise IntegrityError(
                        "index_payload_mismatch",
                        f"{segment_name} has more payload rows than index rows",
                    ) from exc
                if require_identity and not isinstance(record.get("fields"), dict):
                    raise IntegrityError(
                        "invalid_payload",
                        f"{segment_name} record fields are invalid",
                    )
                identity = _record_identity(record)
                if require_identity and identity is None:
                    raise IntegrityError(
                        "invalid_payload",
                        f"{segment_name} record identity is incomplete",
                    )
                if identity is not None:
                    occurrence_id, import_id, row_ordinal, schema_fp, canonical_id = identity
                    if schema_fp not in schemas:
                        raise IntegrityError(
                            "index_payload_mismatch",
                            f"{segment_name} references an unknown schema",
                        )
                    if imports and import_id not in imports and import_id not in tombstones:
                        raise IntegrityError(
                            "index_payload_mismatch",
                            f"{segment_name} references an unknown import",
                        )
                    if import_id in imports:
                        expected_sequence = imports[import_id]["sequence"]
                        if row_ordinal >= imports[import_id]["row_count"]:
                            raise IntegrityError(
                                "row_count_mismatch",
                                f"{segment_name} has an out-of-range row ordinal",
                            )
                    else:
                        expected_sequence = None
                    index_identity = (
                        row["occurrence_id"],
                        row["import_id"],
                        row["row_ordinal"],
                        row["schema_fp"],
                        row["canonical_record_id"],
                    )
                    if (
                        not isinstance(row["occurrence_id"], str)
                        or not row["occurrence_id"]
                        or not isinstance(row["import_id"], str)
                        or not row["import_id"]
                        or type(row["row_ordinal"]) is not int
                        or row["row_ordinal"] < 0
                        or (
                            index_format != "sqlite-sidecar-v3"
                            and (
                                type(row["sequence"]) is not int
                                or row["sequence"] < 0
                            )
                        )
                        or not isinstance(row["schema_fp"], str)
                        or not row["schema_fp"]
                        or not isinstance(row["canonical_record_id"], str)
                        or not row["canonical_record_id"]
                        or type(row["payload_offset"]) is not int
                        or row["payload_offset"] < 0
                        or type(row["payload_length"]) is not int
                        or row["payload_length"] < 0
                    ):
                        raise IntegrityError(
                            "invalid_index",
                            f"{segment_name} contains a malformed records row",
                        )
                    if index_identity != identity:
                        raise IntegrityError(
                            "index_payload_mismatch",
                            f"{segment_name} index identity does not match payload",
                        )
                    if (
                        index_format != "sqlite-sidecar-v3"
                        and expected_sequence is not None
                        and row["sequence"] != expected_sequence
                    ):
                        raise IntegrityError(
                            "index_payload_mismatch",
                            f"{segment_name} index sequence does not match import",
                        )
                if row["payload_offset"] != offset or row["payload_length"] != length:
                    raise IntegrityError(
                        "index_payload_mismatch",
                        f"{segment_name} locator does not match payload",
                    )
                count += 1
            try:
                next(index_rows)
            except StopIteration:
                pass
            else:
                raise IntegrityError(
                    "index_payload_mismatch",
                    f"{segment_name} has more index rows than payload rows",
                )
            projection_stats = connection.execute(
                """
                SELECT import_id,
                       COUNT(*) AS row_count,
                       MIN(row_ordinal) AS min_row_ordinal,
                       MAX(row_ordinal) AS max_row_ordinal,
                       COUNT(DISTINCT row_ordinal) AS distinct_row_count
                FROM records
                GROUP BY import_id
                """
            ).fetchall()
    except IntegrityError:
        raise
    except (KeyError, TypeError, ValueError, OSError, sqlite3.Error) as exc:
        raise IntegrityError(
            "index_payload_mismatch",
            f"{segment_name} projection could not be validated",
        ) from exc
    finally:
        connection.close()

    for stats in projection_stats:
        import_id = stats["import_id"]
        if import_id not in imports:
            continue
        descriptor = imports[import_id]
        expected_count = descriptor["row_count"]
        actual_count = stats["row_count"]
        minimum = stats["min_row_ordinal"]
        maximum = stats["max_row_ordinal"]
        distinct_count = stats["distinct_row_count"]
        if (
            actual_count != expected_count
            or minimum != 0
            or maximum != expected_count - 1
            or distinct_count != actual_count
        ):
            raise IntegrityError(
                "row_count_mismatch",
                f"import {import_id} has incomplete row ordinals",
            )
    return count


def validate_generation(
    generation_dir: str | Path,
    *,
    expected_manifest_hash: str | None = None,
    storage_root: str | Path | None = None,
    trusted_segment_ids: set[str] | frozenset[str] | None = None,
) -> dict[str, Any]:
    root = Path(generation_dir)
    trusted_segments = frozenset(trusted_segment_ids or ())
    manifest_path = root / "manifest.json"
    if not manifest_path.is_file():
        raise IntegrityError("invalid_manifest", "generation manifest is missing")
    manifest_bytes = manifest_path.read_bytes()
    manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()
    if expected_manifest_hash and manifest_hash != expected_manifest_hash:
        raise IntegrityError("manifest_hash_mismatch", "manifest hash does not match CURRENT")
    try:
        manifest = json.loads(manifest_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise IntegrityError("invalid_manifest", "manifest is not valid JSON") from exc
    manifest = _required_dict(manifest, "manifest")
    format_name = _required_string(manifest.get("format"), "format")
    if format_name not in {_GENERATION_V1, _GENERATION_V2}:
        raise _manifest_invalid(f"unsupported generation format: {format_name}")
    if manifest.get("status") != "READY":
        raise _manifest_invalid("generation is not sealed READY")
    generation_id = _required_string(manifest.get("generation_id"), "generation_id")
    if generation_id != root.name:
        raise _manifest_invalid("generation identity is invalid")
    parent_generation_id = _optional_string(
        manifest.get("parent_generation_id"),
        "parent_generation_id",
    )
    if parent_generation_id == generation_id:
        raise _manifest_invalid("generation cannot be its own parent")
    _required_string(manifest.get("created_at"), "created_at")
    row_count = _required_nonnegative_int(manifest.get("row_count"), "row_count")
    index_format = manifest.get("index_format")
    if index_format not in _SUPPORTED_INDEX_FORMATS:
        raise _manifest_invalid("unsupported index_format")
    payload_format = manifest.get("payload_format")
    if payload_format is not None and payload_format not in _SUPPORTED_PAYLOAD_FORMATS:
        raise _manifest_invalid("unsupported payload_format")
    postings_format = manifest.get("postings_format")
    if postings_format is not None and postings_format not in _SUPPORTED_POSTINGS_FORMATS:
        raise _manifest_invalid("unsupported postings_format")
    schemas = _validate_schema_map(manifest.get("schemas"))
    imports, imports_by_id, _ = _validate_imports(
        manifest.get("imports"),
        schemas=schemas,
    )
    tombstones_value = manifest.get("tombstones", [])
    tombstones = _required_list(tombstones_value, "tombstones")
    tombstone_ids: set[str] = set()
    for position, value in enumerate(tombstones):
        tombstone_id = _required_string(value, f"tombstones[{position}]")
        if tombstone_id in tombstone_ids:
            raise _manifest_invalid(f"duplicate tombstone: {tombstone_id}")
        if tombstone_id in imports_by_id:
            raise _manifest_invalid(
                f"import cannot be both live and tombstoned: {tombstone_id}"
            )
        tombstone_ids.add(tombstone_id)
    files_value = _required_list(manifest.get("files"), "files")
    seen_paths: set[str] = set()
    files = [
        _validate_artifact_descriptor(
            item,
            name=f"files[{position}]",
            seen_paths=seen_paths,
        )
        for position, item in enumerate(files_value)
    ]
    storage_format = manifest.get("storage_format")
    if format_name == _GENERATION_V1:
        if storage_format is not None:
            raise _manifest_invalid("v1 generation cannot declare storage_format")
        allowed_keys = {
            "format",
            "status",
            "generation_id",
            "parent_generation_id",
            "created_at",
            "row_count",
            "index_format",
            "payload_format",
            "normalizer_version",
            "schemas",
            "imports",
            "tombstones",
            "files",
        }
        if set(manifest).difference(allowed_keys):
            raise _manifest_invalid("v1 manifest has unknown keys")
        if set(item["path"] for item in files) != {"payload.lcr", "index.sqlite3"}:
            raise _manifest_invalid("v1 manifest artifact closure is invalid")
        if imports:
            live_count = sum(item["row_count"] for item in imports)
            if live_count != row_count:
                raise IntegrityError(
                    "row_count_mismatch",
                    "live import count differs from manifest",
                )
        artifact_root = root
        expected_artifacts = files
        for item in expected_artifacts:
            path = _safe_relative(root, item["path"], storage_root=artifact_root)
            if not path.is_file():
                raise IntegrityError(
                    "artifact_missing",
                    f"artifact is missing: {item['path']}",
                )
            length, digest = sha256_file(path)
            if length != item["byte_length"]:
                raise IntegrityError(
                    "artifact_length_mismatch",
                    f"artifact length mismatch: {item['path']}",
                )
            if digest != item["sha256"]:
                raise IntegrityError(
                    "artifact_hash_mismatch",
                    f"artifact hash mismatch: {item['path']}",
                )
        payload_path = root / "payload.lcr"
        index_path = root / "index.sqlite3"
        physical_count = _validate_projection(
            payload_path=payload_path,
            index_path=index_path,
            index_format=str(index_format),
            segment_name=generation_id,
            imports=imports_by_id,
            tombstones=tombstone_ids,
            schemas=schemas,
            require_identity=False,
        )
        if physical_count != row_count:
            raise IntegrityError(
                "row_count_mismatch",
                "payload count differs from manifest",
            )
    elif storage_format not in {"segments-v1", "segments-v2"}:
        raise _manifest_invalid("unsupported storage_format")
    else:
        compact_segments = storage_format == "segments-v2"
        compact_index_formats = {"compact-sidecar-v1", "compact-sidecar-v2"}
        if compact_segments and index_format not in compact_index_formats:
            raise _manifest_invalid(
                "segments-v2 requires a compact sidecar"
            )
        if not compact_segments and index_format in compact_index_formats:
            raise _manifest_invalid(
                "compact sidecars require segments-v2"
            )
        allowed_keys = {
            "format",
            "storage_format",
            "status",
            "generation_id",
            "parent_generation_id",
            "created_at",
            "row_count",
            "physical_row_count",
            "index_format",
            "payload_format",
            "normalizer_version",
            "schemas",
            "imports",
            "tombstones",
            "segments",
            "files",
            "postings_format",
        }
        if set(manifest).difference(allowed_keys):
            raise _manifest_invalid("v2 manifest has unknown keys")
        physical_row_count = _required_nonnegative_int(
            manifest.get("physical_row_count"),
            "physical_row_count",
        )
        segments_value = _required_list(manifest.get("segments"), "segments")
        segment_ids: set[str] = set()
        normalized_segments: list[
            tuple[
                str,
                int,
                dict[str, Any],
                dict[str, Any],
                dict[str, Any] | None,
                dict[str, Any] | None,
                dict[str, Any] | None,
                dict[str, Any] | None,
            ]
        ] = []
        expected_paths: set[str] = set()
        for position, raw_segment in enumerate(segments_value):
            segment = _required_dict(raw_segment, f"segments[{position}]")
            _require_keys(
                segment,
                required={"segment_id", "row_count", "files"},
                allowed={
                    "segment_id",
                    "row_count",
                    "files",
                    "payload_format",
                    "postings_completeness",
                    "semantic_completeness",
                },
                name=f"segments[{position}]",
            )
            segment_id = _required_string(
                segment["segment_id"],
                f"segments[{position}].segment_id",
            )
            if segment_id in segment_ids:
                raise _manifest_invalid(f"duplicate segment_id: {segment_id}")
            segment_ids.add(segment_id)
            segment_row_count = _required_nonnegative_int(
                segment["row_count"],
                f"segments[{position}].row_count",
            )
            segment_files_value = _required_list(
                segment["files"],
                f"segments[{position}].files",
            )
            segment_payload_format = segment.get(
                "payload_format",
                payload_format if payload_format != "lcr-mixed-v1"
                else "lcr2-blocked-zlib",
            )
            if segment_payload_format not in _SUPPORTED_PAYLOAD_FORMATS - {
                "lcr-mixed-v1",
            }:
                raise _manifest_invalid(
                    f"segments[{position}] has an unsupported payload_format"
                )
            if compact_segments and len(segment_files_value) != 2:
                raise _manifest_invalid(
                    f"segments[{position}] compact artifact count is invalid"
                )
            if not compact_segments and len(segment_files_value) not in {2, 4}:
                raise _manifest_invalid(
                    f"segments[{position}] has an invalid artifact count"
                )
            if compact_segments and postings_format is not None:
                raise _manifest_invalid(
                    f"segments[{position}] compact generation cannot declare postings artifacts"
                )
            if not compact_segments and postings_format is not None and len(segment_files_value) != 4:
                raise _manifest_invalid(
                    f"segments[{position}] is missing compressed postings artifacts"
                )
            if not compact_segments and postings_format is None and len(segment_files_value) == 4:
                raise _manifest_invalid(
                    f"segments[{position}] has undeclared compressed postings artifacts"
                )
            segment_seen: set[str] = set()
            segment_files = [
                _validate_artifact_descriptor(
                    item,
                    name=f"segments[{position}].files[{file_position}]",
                    seen_paths=segment_seen,
                )
                for file_position, item in enumerate(segment_files_value)
            ]
            payload_items = [
                item for item in segment_files if item["path"].endswith("/payload.lcr")
            ]
            index_items = [
                item
                for item in segment_files
                if item["path"].endswith(
                    "/index.c4" if compact_segments else "/index.sqlite3"
                )
            ]
            postings_items = [
                item for item in segment_files if item["path"].endswith("/postings.bin")
            ]
            lexicon_items = [
                item
                for item in segment_files
                if item["path"].endswith("/postings.lexicon.json")
                or item["path"].endswith("/postings.lexicon.bin")
            ]
            if len(payload_items) != 1 or len(index_items) != 1:
                raise _manifest_invalid(
                    f"segments[{position}] must contain one payload and one index"
                )
            if compact_segments and (postings_items or lexicon_items):
                raise _manifest_invalid(
                    f"segments[{position}] compact artifacts cannot include postings files"
                )
            if not compact_segments and (
                len(postings_items) != len(lexicon_items)
                or len(postings_items) not in {0, 1}
            ):
                raise _manifest_invalid(
                    f"segments[{position}] must contain both postings artifacts or neither"
                )
            if not compact_segments and postings_items and postings_format not in _SUPPORTED_POSTINGS_FORMATS:
                raise _manifest_invalid(
                    f"segments[{position}] postings artifacts have no supported format"
                )
            if (
                lexicon_items
                and lexicon_items[0]["path"].endswith("/postings.lexicon.bin")
                and postings_format != BINARY_LEXICON_FORMAT
            ):
                raise _manifest_invalid(
                    f"segments[{position}] binary postings lexicon requires a v2 manifest"
                )
            if postings_items and "postings_completeness" not in segment:
                raise _manifest_invalid(
                    f"segments[{position}] is missing postings completeness proof"
                )
            if "postings_completeness" in segment and not postings_items:
                raise _manifest_invalid(
                    f"segments[{position}] has a postings proof without artifacts"
                )
            expected_prefix = f"segments/{segment_id}/"
            for item in segment_files:
                if not item["path"].startswith(expected_prefix):
                    raise _manifest_invalid(
                        f"segment artifact path is not bound to segment_id: {segment_id}"
                    )
                expected_paths.add(item["path"])
            normalized_segments.append(
                (
                    segment_id,
                    segment_row_count,
                    payload_items[0],
                    index_items[0],
                    postings_items[0] if postings_items else None,
                    lexicon_items[0] if lexicon_items else None,
                    segment.get("postings_completeness"),
                    segment.get("semantic_completeness"),
                )
            )
        manifest_paths = {item["path"] for item in files}
        if manifest_paths != expected_paths or len(files) != len(expected_paths):
            raise _manifest_invalid("manifest artifact closure does not match segments")
        artifact_root = Path(storage_root) if storage_root is not None else root
        for item in files:
            path = _safe_relative(root, item["path"], storage_root=artifact_root)
            if not path.is_file():
                raise IntegrityError(
                    "artifact_missing",
                    f"artifact is missing: {item['path']}",
                )
            length, digest = sha256_file(path)
            if length != item["byte_length"]:
                raise IntegrityError(
                    "artifact_length_mismatch",
                    f"artifact length mismatch: {item['path']}",
                )
            if digest != item["sha256"]:
                raise IntegrityError(
                    "artifact_hash_mismatch",
                    f"artifact hash mismatch: {item['path']}",
                )
        for (
            segment_id,
            segment_row_count,
            payload_item,
            index_item,
            _postings_item,
            _lexicon_item,
            _postings_proof,
            semantic_proof,
        ) in normalized_segments:
            if semantic_proof is not None:
                if not compact_segments:
                    raise _manifest_invalid(
                        f"segment {segment_id} has a compact proof without a compact index"
                    )
                _validate_semantic_completeness_proof(
                    semantic_proof,
                    segment_id=segment_id,
                    payload_item=payload_item,
                    index_item=index_item,
                    segment_row_count=segment_row_count,
                    normalizer_version=str(manifest["normalizer_version"]),
                )
        physical_count = 0
        cert = (
            _read_validation_cert(artifact_root, generation_id)
            if storage_root is not None
            else None
        )
        deep_validated = (
            os.environ.get("LEAD_AGGREGATOR_DEEP_VALIDATE") != "1"
            and cert is not None
            and set(cert) == {
                "validator",
                "generation_id",
                "manifest_hash",
                "physical_row_count",
                "validated_at",
            }
            and cert.get("validator") == _DEEP_VALIDATOR_VERSION
            and cert.get("generation_id") == generation_id
            and cert.get("manifest_hash") == manifest_hash
            and isinstance(cert.get("manifest_hash"), str)
            and len(cert["manifest_hash"]) == 64
            and all(
                character in "0123456789abcdef"
                for character in cert["manifest_hash"]
            )
            and type(cert.get("physical_row_count")) is int
            and cert["physical_row_count"] >= 0
            and cert.get("physical_row_count") == physical_row_count
        )
        if deep_validated:
            physical_count = physical_row_count
        else:
            _log(
                f"[validate] deep-checking generation {generation_id} "
                f"({physical_row_count} rows)..."
            )
            for (
                segment_id,
                segment_row_count,
                payload_item,
                index_item,
                postings_item,
                lexicon_item,
                postings_proof,
                _semantic_proof,
            ) in normalized_segments:
                payload_path = _safe_relative(
                    root,
                    payload_item["path"],
                    storage_root=artifact_root,
                )
                index_path = _safe_relative(
                    root,
                    index_item["path"],
                    storage_root=artifact_root,
                )
                segment_trusted = (
                    segment_id in trusted_segments
                    and isinstance(_semantic_proof, dict)
                    and _semantic_proof.get("status") == "verified"
                    and _semantic_proof.get("method")
                    == COMPACT_DIFFERENTIAL_METHOD
                )
                if segment_trusted:
                    segment_count = segment_row_count
                else:
                    segment_count = _validate_projection(
                        payload_path=payload_path,
                        index_path=index_path,
                        index_format=str(index_format),
                        segment_name=segment_id,
                        imports=imports_by_id,
                        tombstones=tombstone_ids,
                        schemas=schemas,
                        require_identity=True,
                    )
                if segment_count != segment_row_count:
                    raise IntegrityError(
                        "row_count_mismatch",
                        f"segment count differs from manifest: {segment_id}",
                    )
                if (
                    compact_segments
                    and _semantic_proof is not None
                    and not segment_trusted
                ):
                    from .compact_oracle import verify_compact_index_semantics

                    actual_semantic_proof = verify_compact_index_semantics(
                        payload_path,
                        index_path,
                        schemas=schemas,
                        segment_id=segment_id,
                        payload_sha256=payload_item["sha256"],
                        payload_byte_length=payload_item["byte_length"],
                        index_sha256=index_item["sha256"],
                        index_byte_length=index_item["byte_length"],
                        normalizer_version=str(manifest["normalizer_version"]),
                    )
                    if actual_semantic_proof != _semantic_proof:
                        # Generations written before the one-pass digest
                        # optimization use the original text-sorted semantic
                        # digest.  Recompute that legacy form only after the
                        # fast proof comparison fails, so old databases stay
                        # readable without making every new import pay twice.
                        legacy_semantic_proof = (
                            verify_compact_index_semantics(
                                payload_path,
                                index_path,
                                schemas=schemas,
                                segment_id=segment_id,
                                payload_sha256=payload_item["sha256"],
                                payload_byte_length=payload_item["byte_length"],
                                index_sha256=index_item["sha256"],
                                index_byte_length=index_item["byte_length"],
                                normalizer_version=str(
                                    manifest["normalizer_version"]
                                ),
                                semantic_digest_mode="legacy",
                            )
                        )
                        if legacy_semantic_proof != _semantic_proof:
                            raise IntegrityError(
                                "compact_proof_mismatch",
                                f"segment semantic completeness proof is stale: {segment_id}",
                            )
                if postings_item is not None and lexicon_item is not None:
                    _validate_postings_projection(
                        index_path=index_path,
                        postings_path=_safe_relative(
                            root,
                            postings_item["path"],
                            storage_root=artifact_root,
                        ),
                        lexicon_path=_safe_relative(
                            root,
                            lexicon_item["path"],
                            storage_root=artifact_root,
                        ),
                        segment_id=segment_id,
                    )
                    if postings_proof is not None:
                        _validate_postings_proof(
                            postings_proof,
                            segment_id=segment_id,
                            index_item=index_item,
                            postings_item=postings_item,
                            lexicon_item=lexicon_item,
                            method=(
                                "canonical-payload-differential-v1"
                                if lexicon_item["path"].endswith("/postings.lexicon.bin")
                                else "sqlite-differential-v1"
                            ),
                        )
                physical_count += segment_count
            if physical_count != physical_row_count:
                raise IntegrityError(
                    "row_count_mismatch",
                    "segment count differs from physical row count",
                )
        live_count = sum(item["row_count"] for item in imports)
        if live_count != row_count:
            raise IntegrityError(
                "row_count_mismatch",
                "live import count differs from manifest",
            )
        if not deep_validated and storage_root is not None:
            _write_validation_cert(
                artifact_root,
                generation_id,
                manifest_hash=manifest_hash,
                physical_row_count=physical_row_count,
            )
    return manifest


class GenerationBuilder:
    def __init__(
        self,
        data_root: str | Path,
        *,
        generation_id: str,
        parent_generation_id: str | None,
        schemas: dict[str, SchemaDescriptor],
        imports: list[dict[str, Any]],
        index_format: str = "sqlite-sidecar-v2",
    ):
        if index_format not in {"sqlite-sidecar-v1", "sqlite-sidecar-v2", "sqlite-sidecar-v3"}:
            raise ValueError("unsupported index_format")
        self.data_root = Path(data_root)
        self.generations_dir = self.data_root / "generations"
        self.staging_dir = self.data_root / "staging"
        self.generation_id = generation_id
        self.parent_generation_id = parent_generation_id
        self.schemas = schemas
        self.imports = imports
        self.index_format = index_format
        self.temp_dir = self.generations_dir / f".tmp-{generation_id}"
        self.final_dir = self.generations_dir / generation_id
        self.temp_dir.mkdir(parents=True, exist_ok=False)
        self._payload_writer = LCRWriter(self.temp_dir / "payload.lcr")
        self._index_conn = sqlite3.connect(self.temp_dir / "index.sqlite3")
        self._index_conn.execute("PRAGMA journal_mode=DELETE")
        self._index_conn.execute("PRAGMA synchronous=FULL")
        record_definition = """
                occ_key INTEGER PRIMARY KEY,
                occurrence_id TEXT NOT NULL,
                import_id TEXT NOT NULL,
        """
        if index_format != "sqlite-sidecar-v3":
            record_definition += """
                sequence INTEGER NOT NULL,
            """
        record_definition += """
                row_ordinal INTEGER NOT NULL,
                schema_fp TEXT NOT NULL,
                canonical_record_id TEXT NOT NULL,
                payload_offset INTEGER NOT NULL,
                payload_length INTEGER NOT NULL
        """
        record_indexes = ""
        if index_format != "sqlite-sidecar-v3":
            record_indexes = """
            CREATE INDEX idx_records_order
                ON records(sequence, row_ordinal, occurrence_id);
            CREATE INDEX idx_records_import ON records(import_id);
            """
        self._index_conn.executescript(
            f"""
            CREATE TABLE records(
                {record_definition}
            ) WITHOUT ROWID;
            {record_indexes}
            CREATE TABLE fields(
                field_id INTEGER PRIMARY KEY,
                field_name TEXT NOT NULL UNIQUE
            );
            CREATE TABLE exact(
                profile TEXT NOT NULL,
                field_id INTEGER NOT NULL,
                key TEXT NOT NULL,
                occ_key INTEGER NOT NULL,
                PRIMARY KEY(profile, field_id, key, occ_key)
            ) WITHOUT ROWID;
            CREATE TABLE tokens(
                token_id INTEGER PRIMARY KEY,
                token TEXT NOT NULL UNIQUE
            );
            CREATE TABLE token(
                field_id INTEGER NOT NULL,
                token_id INTEGER NOT NULL,
                occ_key INTEGER NOT NULL,
                PRIMARY KEY(field_id, token_id, occ_key)
            ) WITHOUT ROWID;
            """
        )
        self._index_conn.commit()
        self.row_count = 0
        self._next_occ_key = 0
        self._field_ids: dict[str, int] = {}
        self._token_ids: dict[str, int] = {}

    def _field_id(self, name: str) -> int:
        field_id = self._field_ids.get(name)
        if field_id is not None:
            return field_id
        cursor = self._index_conn.execute(
            "INSERT INTO fields(field_name) VALUES (?) ON CONFLICT(field_name) DO NOTHING",
            (name,),
        )
        row = self._index_conn.execute(
            "SELECT field_id FROM fields WHERE field_name = ?",
            (name,),
        ).fetchone()
        field_id = int(row[0])
        self._field_ids[name] = field_id
        return field_id

    def _token_id(self, token: str) -> int:
        token_id = self._token_ids.get(token)
        if token_id is not None:
            return token_id
        self._index_conn.execute(
            "INSERT INTO tokens(token) VALUES (?) ON CONFLICT(token) DO NOTHING",
            (token,),
        )
        row = self._index_conn.execute(
            "SELECT token_id FROM tokens WHERE token = ?",
            (token,),
        ).fetchone()
        token_id = int(row[0])
        self._token_ids[token] = token_id
        return token_id

    def add(self, record: dict[str, Any], sequence: int) -> None:
        schema_fp = str(record["schema_fp"])
        schema = self.schemas[schema_fp]
        offset, length = self._payload_writer.append(record)
        occurrence_id = str(record["occurrence_id"])
        self._next_occ_key += 1
        occ_key = self._next_occ_key
        if self.index_format == "sqlite-sidecar-v3":
            self._index_conn.execute(
                """
                INSERT INTO records(
                    occ_key, occurrence_id, import_id, row_ordinal, schema_fp,
                    canonical_record_id, payload_offset, payload_length
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    occ_key,
                    occurrence_id,
                    record["import_id"],
                    int(record["row_ordinal"]),
                    schema_fp,
                    record["canonical_record_id"],
                    offset,
                    length,
                ),
            )
        else:
            self._index_conn.execute(
                """
                INSERT INTO records(
                    occ_key, occurrence_id, import_id, sequence, row_ordinal, schema_fp,
                    canonical_record_id, payload_offset, payload_length
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    occ_key,
                    occurrence_id,
                    record["import_id"],
                    sequence,
                    int(record["row_ordinal"]),
                    schema_fp,
                    record["canonical_record_id"],
                    offset,
                    length,
                ),
            )
        for field in schema.view.fields:
            field_value = FieldValue.from_json(record["fields"].get(field.name, {"presence": "missing"}))
            if (
                field_value.presence not in {Presence.VALUE, Presence.LITERAL_NULL}
                or field_value.raw is None
            ):
                continue
            if field.exact_profile:
                self._index_conn.execute(
                    """
                    INSERT OR IGNORE INTO exact(profile, field_id, key, occ_key)
                    VALUES (?, ?, ?, ?)
                    """,
                    (
                        field.exact_profile,
                        self._field_id(field.name),
                        exact_key(field.exact_profile, field_value.raw),
                        occ_key,
                    ),
                )
            for token in set(tokenize_text(field_value.raw)):
                self._index_conn.execute(
                    """
                    INSERT OR IGNORE INTO token(field_id, token_id, occ_key)
                    VALUES (?, ?, ?)
                    """,
                    (self._field_id(field.name), self._token_id(token), occ_key),
                )
        self.row_count += 1
        if self.row_count % 1000 == 0:
            self._index_conn.commit()

    def finish(self) -> tuple[Path, dict[str, Any]]:
        self._payload_writer.close()
        self._index_conn.commit()
        self._index_conn.close()
        _flush_file(self.temp_dir / "payload.lcr")
        _flush_file(self.temp_dir / "index.sqlite3")
        artifacts = []
        for relative in ("payload.lcr", "index.sqlite3"):
            path = self.temp_dir / relative
            length, digest = sha256_file(path)
            artifacts.append(
                {
                    "path": relative,
                    "byte_length": length,
                    "sha256": digest,
                }
            )
        manifest = {
            "format": "lead-aggregator-generation-v1",
            "status": "READY",
            "generation_id": self.generation_id,
            "parent_generation_id": self.parent_generation_id,
            "created_at": utc_now(),
            "row_count": self.row_count,
            "index_format": self.index_format,
            "payload_format": "lcr2-blocked-zlib",
            "normalizer_version": "phase0-planner-v1",
            "schemas": {
                key: value.to_json()
                for key, value in sorted(self.schemas.items())
            },
            "imports": self.imports,
            "files": artifacts,
        }
        manifest_bytes = (canonical_json(manifest) + "\n").encode("utf-8")
        _atomic_write(self.temp_dir / "manifest.json", manifest_bytes)
        if self.final_dir.exists():
            raise StorageError("generation_exists", "generation directory already exists")
        os.replace(self.temp_dir, self.final_dir)
        _sync_directory(self.generations_dir)
        return self.final_dir, manifest

    def abort(self) -> None:
        try:
            self._index_conn.close()
        except Exception:
            pass
        try:
            if not self._payload_writer.handle.closed:
                self._payload_writer.handle.close()
        except Exception:
            pass
        shutil.rmtree(self.temp_dir, ignore_errors=True)


def _segment_artifact(
    data_root: Path,
    segment_id: str,
    relative_name: str,
) -> dict[str, Any]:
    path = data_root / "segments" / segment_id / relative_name
    length, digest = sha256_file(path)
    return {
        "path": f"segments/{segment_id}/{relative_name}",
        "byte_length": length,
        "sha256": digest,
    }


def build_segment(
    data_root: str | Path,
    *,
    schemas: dict[str, SchemaDescriptor],
    records: Iterable[tuple[dict[str, Any], int]],
) -> dict[str, Any]:
    """Build one immutable segment using the canonical index writer."""
    root = Path(data_root)
    segment_id = new_id("segment")
    build_id = f"segment-build-{uuid.uuid4().hex}"
    builder = GenerationBuilder(
        root,
        generation_id=build_id,
        parent_generation_id=None,
        schemas=schemas,
        imports=[],
        index_format="sqlite-sidecar-v3",
    )
    final_dir: Path | None = None
    try:
        for record, sequence in records:
            builder.add(record, sequence)
        final_dir, temporary_manifest = builder.finish()
        segment_dir = root / "segments" / segment_id
        segment_dir.mkdir(parents=True, exist_ok=False)
        os.replace(final_dir / "payload.lcr", segment_dir / "payload.lcr")
        os.replace(final_dir / "index.sqlite3", segment_dir / "index.sqlite3")
        postings_result = build_postings_v2(
            segment_dir / "index.sqlite3",
            segment_dir / "payload.lcr",
            segment_dir / "postings.bin",
            segment_dir / "postings.lexicon.bin",
            segment_id=segment_id,
            schemas=schemas,
        )
        _sync_directory(segment_dir)
        _sync_directory(root / "segments")
        shutil.rmtree(final_dir, ignore_errors=True)
        final_dir = None
        return {
            "segment_id": segment_id,
            "row_count": int(temporary_manifest["row_count"]),
            "payload_format": "lcr2-blocked-zlib",
            "files": [
                _segment_artifact(root, segment_id, "payload.lcr"),
                _segment_artifact(root, segment_id, "index.sqlite3"),
                _segment_artifact(root, segment_id, "postings.bin"),
                _segment_artifact(root, segment_id, "postings.lexicon.bin"),
            ],
            "postings_completeness": postings_result.proof,
        }
    except BaseException:
        if final_dir is not None:
            shutil.rmtree(final_dir, ignore_errors=True)
        shutil.rmtree(root / "segments" / segment_id, ignore_errors=True)
        if not builder._payload_writer.handle.closed:
            builder.abort()
        raise


def build_compact_segment(
    data_root: str | Path,
    *,
    schemas: dict[str, SchemaDescriptor],
    records: Iterable[tuple[dict[str, Any], int]] | None = None,
    payload_source: str | Path | None = None,
    imports: dict[str, dict[str, Any]] | None = None,
    wire_version: int = FRAMED_VERSION,
    payload_codec: str = "zlib",
    payload_block_target: int = 1 << 20,
) -> dict[str, Any]:
    """Build a segment without the SQLite row/exact/token projection.

    A staged canonical payload can be adopted directly.  This keeps the
    payload bytes authoritative while avoiding a second JSON serialization and
    compression pass during publication.
    """

    root = Path(data_root)
    if (records is None) == (payload_source is None):
        raise ValueError("provide exactly one of records or payload_source")
    segment_id = new_id("segment")
    temporary_dir = root / "segments" / f".tmp-{segment_id}"
    final_dir = root / "segments" / segment_id
    temporary_dir.mkdir(parents=True, exist_ok=False)
    payload_path = temporary_dir / "payload.lcr"
    index_path = temporary_dir / "index.c4"
    payload_writer: LCRWriter | None = None
    payload_reader: LCRReader | None = None
    if payload_source is not None:
        source_path = Path(payload_source)
        if not source_path.is_file():
            raise IntegrityError(
                "invalid_payload",
                "staged canonical payload is missing",
            )
        os.replace(source_path, payload_path)
        payload_reader = LCRReader(payload_path)
        source_records = (
            (offset, length, record)
            for offset, length, record in payload_reader.iter_records()
        )
    else:
        payload_writer = LCRWriter(
            payload_path,
            compression=payload_codec,
            block_target=payload_block_target,
        )
        source_records = (
            (None, None, record)
            for record, _sequence in records
        )
    index = CompactIndexBuilder(
        index_path,
        schemas=schemas,
        wire_version=wire_version,
    )
    from .compact_oracle import CompactSemanticAccumulator

    semantic_oracle = CompactSemanticAccumulator(
        index_path,
        schemas=schemas,
    )
    count = 0
    next_row_ordinal: dict[str, int] = {}
    try:
        for source_offset, source_length, record in source_records:
            identity = _record_identity(record)
            if identity is None:
                raise IntegrityError(
                    "invalid_payload",
                    "compact segment builder found incomplete record identity",
                )
            occurrence_id, import_id, row_ordinal, schema_fp, _canonical_id = identity
            if schema_fp not in schemas:
                raise IntegrityError(
                    "invalid_payload",
                    f"compact segment builder found unknown schema: {schema_fp}",
                )
            if imports is not None and import_id not in imports:
                raise IntegrityError(
                    "index_payload_mismatch",
                    f"compact segment builder found unknown import: {import_id}",
                )
            expected_ordinal = next_row_ordinal.get(import_id, 0)
            if row_ordinal != expected_ordinal:
                raise IntegrityError(
                    "row_count_mismatch",
                    f"compact segment builder found incomplete row ordinals for {import_id}",
                )
            expected_occurrence = f"occ-{import_id}-{row_ordinal}"
            if occurrence_id != expected_occurrence:
                raise IntegrityError(
                    "index_payload_mismatch",
                    "compact segment builder found mismatched occurrence identity",
                )
            if not isinstance(record.get("fields"), dict):
                raise IntegrityError(
                    "invalid_payload",
                    "compact segment builder found invalid field map",
                )
            field_values = record["fields"]
            indexable_fields = tuple(
                (
                    field,
                    raw,
                )
                for field in schemas[schema_fp].view.fields
                for raw in (
                    _wire_indexable_raw(
                        field_values.get(
                            field.name,
                            {"presence": "missing"},
                        )
                    ),
                )
                if raw is not None
            )
            if payload_writer is not None:
                offset, length = payload_writer.append(record)
            else:
                if source_offset is None or source_length is None:
                    raise IntegrityError(
                        "index_payload_mismatch",
                        "staged payload record has no locator",
                    )
                offset, length = source_offset, source_length
            index.add(
                record,
                offset,
                length,
                field_values=field_values,
                indexable_fields=indexable_fields,
            )
            semantic_oracle.add_record(
                record,
                field_values=field_values,
                indexable_fields=indexable_fields,
            )
            if index.rows[-1][2:] != (offset, length):
                raise IntegrityError(
                    "index_payload_mismatch",
                    "compact segment builder wrote a mismatched payload locator",
                )
            next_row_ordinal[import_id] = expected_ordinal + 1
            count += 1
        if imports is not None:
            for import_id, actual_count in next_row_ordinal.items():
                expected_count = int(imports[import_id]["row_count"])
                if actual_count != expected_count:
                    raise IntegrityError(
                        "row_count_mismatch",
                        f"compact segment builder wrote an incomplete import: {import_id}",
                    )
        if payload_writer is not None:
            payload_writer.close()
        if payload_reader is not None:
            payload_reader.close()
        index_relation = index.semantic_relation()
        index.finish()
        _flush_file(payload_path)
        _flush_file(index_path)
        payload_byte_length, payload_sha256 = sha256_file(payload_path)
        index_byte_length, index_sha256 = sha256_file(index_path)
        semantic_proof = semantic_oracle.finish(
            index_path,
            segment_id=segment_id,
            payload_sha256=payload_sha256,
            payload_byte_length=payload_byte_length,
            index_sha256=index_sha256,
            index_byte_length=index_byte_length,
            normalizer_version="phase0-planner-v1",
            index_relation=index_relation,
        )
        payload_format = payload_format_for_path(payload_path)
        final_dir.parent.mkdir(parents=True, exist_ok=True)
        os.replace(temporary_dir, final_dir)
        _sync_directory(final_dir.parent)
        payload_artifact = {
            "path": f"segments/{segment_id}/payload.lcr",
            "byte_length": payload_byte_length,
            "sha256": payload_sha256,
        }
        index_artifact = {
            "path": f"segments/{segment_id}/index.c4",
            "byte_length": index_byte_length,
            "sha256": index_sha256,
        }
        return {
            "segment_id": segment_id,
            "row_count": count,
            "payload_format": payload_format,
            "files": [
                payload_artifact,
                index_artifact,
            ],
            "semantic_completeness": semantic_proof,
        }
    except BaseException:
        semantic_oracle.close()
        try:
            if payload_writer is not None and not payload_writer.handle.closed:
                payload_writer.handle.close()
        except Exception:
            pass
        try:
            if payload_reader is not None:
                payload_reader.close()
        except Exception:
            pass
        shutil.rmtree(temporary_dir, ignore_errors=True)
        shutil.rmtree(final_dir, ignore_errors=True)
        raise


class SegmentGenerationBuilder:
    """Write a small immutable manifest over reusable global segments."""

    def __init__(
        self,
        data_root: str | Path,
        *,
        generation_id: str,
        parent_generation_id: str | None,
        schemas: dict[str, SchemaDescriptor],
        imports: list[dict[str, Any]],
        segments: list[dict[str, Any]],
        tombstones: list[str],
        storage_format: str = "segments-v1",
        index_format: str = "sqlite-sidecar-v3",
        postings_format: str | None = BINARY_LEXICON_FORMAT,
    ):
        self.data_root = Path(data_root)
        self.generations_dir = self.data_root / "generations"
        self.generation_id = generation_id
        self.parent_generation_id = parent_generation_id
        self.schemas = schemas
        self.imports = imports
        self.segments = segments
        self.tombstones = tombstones
        self.storage_format = storage_format
        self.index_format = index_format
        self.postings_format = postings_format
        self.temp_dir = self.generations_dir / f".tmp-{generation_id}"
        self.temp_dir.mkdir(parents=True, exist_ok=False)

    def finish(self) -> tuple[Path, dict[str, Any]]:
        if self.storage_format == "segments-v2":
            if any(
                segment.get("semantic_completeness", {}).get("status")
                != "verified"
                for segment in self.segments
            ):
                raise StorageError(
                    "compact_index_incomplete",
                    "compact generation cannot be published without semantic completeness proofs",
                )
        files = [
            artifact
            for segment in self.segments
            for artifact in segment["files"]
        ]
        payload_formats = {
            str(
                segment.get(
                    "payload_format",
                    "lcr2-blocked-zlib",
                )
            )
            for segment in self.segments
        }
        if not payload_formats:
            payload_format = "lcr2-blocked-zlib"
        elif len(payload_formats) == 1:
            payload_format = next(iter(payload_formats))
        else:
            payload_format = "lcr-mixed-v1"
        manifest = {
            "format": "lead-aggregator-generation-v2",
            "storage_format": self.storage_format,
            "status": "READY",
            "generation_id": self.generation_id,
            "parent_generation_id": self.parent_generation_id,
            "created_at": utc_now(),
            "row_count": sum(int(item["row_count"]) for item in self.imports),
            "physical_row_count": sum(
                int(segment["row_count"]) for segment in self.segments
            ),
            "index_format": self.index_format,
            "payload_format": payload_format,
            "normalizer_version": "phase0-planner-v1",
            "schemas": {
                key: value.to_json()
                for key, value in sorted(self.schemas.items())
            },
            "imports": self.imports,
            "tombstones": sorted(set(self.tombstones)),
            "segments": self.segments,
            "files": files,
        }
        if self.postings_format is not None:
            manifest["postings_format"] = self.postings_format
        manifest_bytes = (canonical_json(manifest) + "\n").encode("utf-8")
        _atomic_write(self.temp_dir / "manifest.json", manifest_bytes)
        final_dir = self.generations_dir / self.generation_id
        if final_dir.exists():
            raise StorageError("generation_exists", "generation directory already exists")
        os.replace(self.temp_dir, final_dir)
        _sync_directory(self.generations_dir)
        return final_dir, manifest

    def abort(self) -> None:
        shutil.rmtree(self.temp_dir, ignore_errors=True)


class _CompactSegmentProjection:
    def __init__(
        self,
        segment_id: str,
        payload_path: Path,
        index_path: Path,
        *,
        imports: dict[str, dict[str, Any]],
        postings_mode: str = "auto",
    ):
        if postings_mode not in {"auto", "compressed", "sqlite"}:
            raise ValueError("postings_mode must be auto, compressed, or sqlite")
        self.segment_id = segment_id
        self.payload = LCRReader(payload_path)
        self.index = CompactIndexReader(index_path)
        self.imports = imports
        self._physical_import_ids = frozenset(self.index.import_ids)
        self._all_rows_live = self._physical_import_ids.issubset(
            self.imports
        )
        self.import_sequences = {
            str(key): int(value["sequence"])
            for key, value in imports.items()
        }

    def _metadata(self, occurrence_key: int) -> dict[str, Any]:
        if occurrence_key <= 0 or occurrence_key > self.index.row_count:
            raise IntegrityError("invalid_locator", "compact occurrence key is invalid")
        import_number, row_ordinal, offset, length, digest = self.index.row_at(
            occurrence_key
        )
        import_id = self.index.import_ids[import_number]
        descriptor = self.imports.get(import_id)
        if descriptor is None:
            raise IntegrityError(
                "index_payload_mismatch",
                "compact index references a non-live import",
            )
        return {
            "occ_key": occurrence_key,
            "occurrence_id": f"occ-{import_id}-{row_ordinal}",
            "import_id": import_id,
            "sequence": self.import_sequences.get(import_id, 2**63 - 1),
            "row_ordinal": row_ordinal,
            "schema_fp": str(descriptor["schema_fp"]),
            "canonical_record_id": (
                f"record-{digest.hex()}" if digest is not None else None
            ),
            "payload_offset": offset,
            "payload_length": length,
            "segment_id": self.segment_id,
        }

    def _metadata_if_live(
        self,
        occurrence_key: int,
    ) -> dict[str, Any] | None:
        """Skip stale tombstoned rows before dereferencing live metadata.

        Compact segments are immutable and can contain rows from imports that
        a successor generation tombstoned without compaction. A candidate
        posting for such a row is expected, not corruption. The row must be
        filtered before ``_metadata`` asks for a live import descriptor.
        """

        if occurrence_key <= 0 or occurrence_key > self.index.row_count:
            raise IntegrityError("invalid_locator", "compact occurrence key is invalid")
        import_number = self.index.row_at(occurrence_key)[0]
        if import_number >= len(self.index.import_ids):
            raise IntegrityError("invalid_index", "compact import reference is invalid")
        import_id = self.index.import_ids[import_number]
        if import_id not in self.imports:
            return None
        return self._metadata(occurrence_key)

    def iter_records(self) -> Iterator[dict[str, Any]]:
        for _, _, record in self.payload.iter_records():
            if record["import_id"] in self.imports:
                yield record

    def physical_import_ids(self) -> set[str]:
        return set(self._physical_import_ids)

    def read_at(self, offset: int) -> dict[str, Any]:
        _, record = self.payload.read_at(offset)
        return record

    @staticmethod
    def _sort_key(row: dict[str, Any]) -> tuple[int, int, str]:
        return (
            int(row["sequence"]),
            int(row["row_ordinal"]),
            str(row["occurrence_id"]),
        )

    def all_metadata(self, *, import_id: str | None = None) -> Iterator[dict[str, Any]]:
        rows = (
            row
            for occurrence_key in range(1, self.index.row_count + 1)
            for row in (self._metadata_if_live(occurrence_key),)
            if row is not None
        )
        filtered = (
            row
            for row in rows
            if row["import_id"] in self.imports
            and (import_id is None or row["import_id"] == import_id)
        )
        yield from sorted(filtered, key=self._sort_key)

    def iter_candidate_metadata(
        self,
        plan: QueryPlan,
        *,
        import_id: str | None = None,
        schema_fp: str | None = None,
        max_rows: int | None = None,
        stream: bool = False,
    ) -> Iterator[dict[str, Any]]:
        occurrence_keys = self.index.candidate_occ_keys(plan)
        if occurrence_keys is None:
            emitted = 0
            for row in self.all_metadata(import_id=import_id):
                if schema_fp is not None and row["schema_fp"] != schema_fp:
                    continue
                yield row
                emitted += 1
                if max_rows is not None and emitted >= max_rows:
                    return
            return
        if stream:
            emitted = 0
            for occurrence_key in sorted(occurrence_keys):
                row = self._metadata_if_live(occurrence_key)
                if row is None or (
                    import_id is not None and row["import_id"] != import_id
                ):
                    continue
                if schema_fp is not None and row["schema_fp"] != schema_fp:
                    continue
                yield row
                emitted += 1
                if max_rows is not None and emitted >= max_rows:
                    return
            return
        rows = []
        for occurrence_key in sorted(occurrence_keys):
            row = self._metadata_if_live(occurrence_key)
            if row is not None and (
                import_id is None or row["import_id"] == import_id
            ):
                if schema_fp is None or row["schema_fp"] == schema_fp:
                    rows.append(row)
        yield from sorted(rows, key=self._sort_key)

    def candidate_count(
        self,
        plan: QueryPlan,
        *,
        schema_fp: str | None = None,
    ) -> int | None:
        occurrence_keys = self.index.candidate_occ_keys(plan)
        if occurrence_keys is None:
            return None
        if self._all_rows_live and (
            schema_fp is None
            or all(
                self.imports[import_id]["schema_fp"] == schema_fp
                for import_id in self._physical_import_ids
            )
        ):
            return len(occurrence_keys)
        return sum(
            1
            for occurrence_key in sorted(occurrence_keys)
            if (
                (row := self._metadata_if_live(occurrence_key)) is not None
                and (schema_fp is None or row["schema_fp"] == schema_fp)
            )
        )

    def close(self) -> None:
        first_error: BaseException | None = None
        try:
            self.payload.close()
        except BaseException as exc:
            first_error = exc
        if self.index is not None:
            try:
                self.index.close()
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
            finally:
                self.index = None  # type: ignore[assignment]
        if first_error is not None:
            raise first_error


class _SegmentProjection:
    def __init__(
        self,
        segment_id: str,
        payload_path: Path,
        index_path: Path,
        postings_path: Path | None = None,
        lexicon_path: Path | None = None,
        *,
        postings_verified: bool = False,
        postings_mode: str = "auto",
        index_format: str = "sqlite-sidecar-v2",
        import_sequences: dict[str, int] | None = None,
    ):
        if postings_mode not in {"auto", "compressed", "sqlite"}:
            raise ValueError("postings_mode must be auto, compressed, or sqlite")
        if index_format not in {"sqlite-sidecar-v1", "sqlite-sidecar-v2", "sqlite-sidecar-v3"}:
            raise ValueError("unsupported index_format")
        self.segment_id = segment_id
        self.index_format = index_format
        self._derive_sequence = index_format == "sqlite-sidecar-v3"
        self._import_sequences = {
            str(key): int(value)
            for key, value in (import_sequences or {}).items()
        }
        self.payload = LCRReader(payload_path)
        self.index = sqlite3.connect(
            f"file:{index_path.as_posix()}?mode=ro",
            uri=True,
        )
        self.index.row_factory = sqlite3.Row
        if self._derive_sequence:
            self.index.create_function(
                "_lead_import_sequence",
                1,
                lambda import_id: self._import_sequences.get(
                    str(import_id),
                    2**63 - 1,
                ),
                deterministic=True,
            )
        self.postings_mode = postings_mode
        self.postings_used = False
        self.postings_fallback = False
        self.postings: Any = None
        if postings_mode != "sqlite":
            if postings_path is None or lexicon_path is None or not postings_verified:
                if postings_mode == "compressed":
                    self.close()
                    raise IntegrityError(
                        "postings_incomplete",
                        f"{segment_id} has no verified compressed postings",
                    )
            else:
                try:
                    self.postings = open_postings_reader(
                        postings_path,
                        lexicon_path,
                        expected_segment_id=segment_id,
                    )
                except Phase1Error:
                    if postings_mode == "compressed":
                        self.close()
                        raise
                    self.postings_fallback = True

    def _compressed_ids_for_plan(
        self,
        plan: QueryPlan,
    ) -> set[int] | None:
        if self.postings is None:
            return None
        if not plan.clauses or any(
            not isinstance(clause, (TextClause, PrefixClause))
            for clause in plan.clauses
        ):
            return None
        try:
            candidates: set[int] | None = None
            for clause in plan.clauses:
                placeholder, field_ids = self._field_placeholders(clause.fields)
                if not placeholder:
                    return set()
                if isinstance(clause, TextClause):
                    current: set[int] | None = None
                    for term in dict.fromkeys(clause.terms):
                        term_ids: set[int] = set()
                        for field_id in field_ids:
                            term_ids.update(
                                self.postings.postings_for(field_id, term)
                            )
                        current = (
                            term_ids
                            if current is None
                            else current & term_ids
                        )
                    clause_ids = current or set()
                else:
                    clause_ids = set()
                    for field_id in field_ids:
                        for token in self.postings.tokens_with_prefix(
                            field_id,
                            clause.prefix,
                        ):
                            clause_ids.update(
                                self.postings.postings_for(field_id, token)
                            )
                candidates = (
                    clause_ids
                    if candidates is None
                    else candidates & clause_ids
                )
            self.postings_used = True
            return candidates or set()
        except Phase1Error:
            if self.postings_mode == "compressed":
                raise
            self.postings_fallback = True
            try:
                self.postings.close()
            finally:
                self.postings = None
            return None

    def iter_records(self) -> Iterator[dict[str, Any]]:
        for _, _, record in self.payload.iter_records():
            yield record

    def physical_import_ids(self) -> set[str]:
        rows = self.index.execute("SELECT DISTINCT import_id FROM records")
        return {str(row[0]) for row in rows}

    def read_at(self, offset: int) -> dict[str, Any]:
        _, record = self.payload.read_at(offset)
        return record

    def _field_placeholders(self, fields: tuple[str, ...]) -> tuple[str, list[int]]:
        if not fields:
            return "", []
        placeholders = ",".join("?" for _ in fields)
        rows = self.index.execute(
            f"SELECT field_id FROM fields WHERE field_name IN ({placeholders})",
            list(fields),
        ).fetchall()
        ids = [int(row["field_id"]) for row in rows]
        if not ids:
            return "", []
        return ",".join("?" for _ in ids), ids

    def _candidate_subquery(self, clause: object) -> tuple[str, list[Any]] | None:
        if isinstance(clause, (ExactClause, YearClause, CityClause)):
            if isinstance(clause, ExactClause):
                if clause.profile == "text":
                    return None
                profile = clause.profile
                key = clause.value
                fields = clause.fields
            elif isinstance(clause, YearClause):
                profile = "year"
                key = str(clause.year)
                fields = clause.fields
            else:
                profile = "city"
                key = clause.canonical
                fields = clause.fields
            placeholder, values = self._field_placeholders(fields)
            if not placeholder:
                return None
            return (
                f"""
                SELECT occ_key FROM exact
                WHERE profile = ? AND field_id IN ({placeholder}) AND key = ?
                """,
                [profile, *values, key],
            )
        if isinstance(clause, TextClause):
            placeholder, fields = self._field_placeholders(clause.fields)
            terms = tuple(dict.fromkeys(clause.terms))
            if not placeholder or not terms:
                return None
            term_placeholder = ",".join("?" for _ in terms)
            return (
                f"""
                SELECT occ_key FROM token
                WHERE field_id IN ({placeholder})
                  AND token_id IN (
                      SELECT token_id FROM tokens
                      WHERE token IN ({term_placeholder})
                  )
                GROUP BY occ_key
                HAVING COUNT(DISTINCT token_id) = ?
                """,
                [*fields, *terms, len(terms)],
            )
        if isinstance(clause, PrefixClause):
            placeholder, fields = self._field_placeholders(clause.fields)
            if not placeholder:
                return None
            return (
                f"""
                SELECT DISTINCT occ_key FROM token
                WHERE field_id IN ({placeholder})
                  AND token_id IN (
                      SELECT token_id FROM tokens WHERE token LIKE ? || '%'
                  )
                """,
                [*fields, clause.prefix],
            )
        return None

    def _with_segment(self, row: sqlite3.Row) -> dict[str, Any]:
        value = dict(row)
        value["segment_id"] = self.segment_id
        return value

    def _records_select(self, alias: str | None = None) -> str:
        if alias is None:
            source = "records"
            columns = "*"
            import_column = "import_id"
        else:
            source = f"records AS {alias}"
            columns = f"{alias}.*"
            import_column = f"{alias}.import_id"
        if self._derive_sequence:
            return (
                f"SELECT {columns}, "
                f"_lead_import_sequence({import_column}) AS sequence "
                f"FROM {source}"
            )
        return f"SELECT {columns} FROM {source}"

    def iter_candidate_metadata(
        self,
        plan: QueryPlan,
        *,
        import_id: str | None = None,
        schema_fp: str | None = None,
        max_rows: int | None = None,
        stream: bool = False,
    ) -> Iterator[dict[str, Any]]:
        compressed_ids = self._compressed_ids_for_plan(plan)
        if compressed_ids is not None:
            if not compressed_ids:
                return
            placeholders = ",".join("?" for _ in compressed_ids)
            params: list[Any] = list(sorted(compressed_ids))
            sql = (
                f"{self._records_select()} "
                f"WHERE occ_key IN ({placeholders})"
            )
            if import_id is not None:
                sql += " AND import_id = ?"
                params.append(import_id)
            if schema_fp is not None:
                sql += " AND schema_fp = ?"
                params.append(schema_fp)
            sql += " ORDER BY sequence, row_ordinal, occurrence_id"
            if max_rows is not None:
                sql += " LIMIT ?"
                params.append(max_rows)
            for row in self.index.execute(sql, params):
                yield self._with_segment(row)
            return
        subqueries: list[str] = []
        params: list[Any] = []
        for clause in plan.clauses:
            result = self._candidate_subquery(clause)
            if result is None:
                emitted = 0
                for row in self.all_metadata(import_id=import_id):
                    if schema_fp is not None and row["schema_fp"] != schema_fp:
                        continue
                    yield row
                    emitted += 1
                    if max_rows is not None and emitted >= max_rows:
                        return
                return
            query, values = result
            subqueries.append(query)
            params.extend(values)
        if not subqueries:
            return
        candidate_sql = " INTERSECT ".join(subqueries)
        sql = f"""
            {self._records_select("r")}
            JOIN ({candidate_sql}) AS candidates
              ON candidates.occ_key = r.occ_key
        """
        if import_id is not None:
            sql += " WHERE r.import_id = ?"
            params.append(import_id)
        elif schema_fp is not None:
            sql += " WHERE r.schema_fp = ?"
            params.append(schema_fp)
        if import_id is not None and schema_fp is not None:
            sql += " AND r.schema_fp = ?"
            params.append(schema_fp)
        sql += " ORDER BY sequence, r.row_ordinal, r.occurrence_id"
        if max_rows is not None:
            sql += " LIMIT ?"
            params.append(max_rows)
        for row in self.index.execute(sql, params):
            yield self._with_segment(row)

    def all_metadata(
        self,
        *,
        import_id: str | None = None,
    ) -> Iterator[dict[str, Any]]:
        if import_id is None:
            cursor = self.index.execute(
                f"""
                {self._records_select()}
                ORDER BY sequence, row_ordinal, occurrence_id
                """
            )
        else:
            cursor = self.index.execute(
                f"""
                {self._records_select()} WHERE import_id = ?
                ORDER BY sequence, row_ordinal, occurrence_id
                """,
                (import_id,),
            )
        for row in cursor:
            yield self._with_segment(row)

    def close(self) -> None:
        first_error: BaseException | None = None
        if self.postings is not None:
            try:
                self.postings.close()
            except BaseException as exc:
                first_error = exc
            finally:
                self.postings = None
        try:
            self.index.close()
        except BaseException as exc:
            if first_error is None:
                first_error = exc
        try:
            self.payload.close()
        except BaseException as exc:
            if first_error is None:
                first_error = exc
        if first_error is not None:
            raise first_error


class GenerationReader:
    def __init__(
        self,
        generation_dir: str | Path,
        *,
        storage_root: str | Path | None = None,
        on_close: Callable[[], None] | None = None,
        lease: DurableReaderLease | None = None,
        postings_mode: str = "auto",
        validated_manifest: dict[str, Any] | None = None,
    ):
        if postings_mode not in {"auto", "compressed", "sqlite"}:
            raise ValueError("postings_mode must be auto, compressed, or sqlite")
        self.root = Path(generation_dir)
        self.storage_root = (
            Path(storage_root)
            if storage_root is not None
            else self.root.parent.parent
        )
        self._on_close = on_close
        self._lease = lease
        self._closed = False
        self.manifest = (
            validated_manifest
            if validated_manifest is not None
            else validate_generation(
                self.root,
                storage_root=self.storage_root,
            )
        )
        self.schemas = {
            key: SchemaDescriptor.from_json(value)
            for key, value in self.manifest["schemas"].items()
        }
        self.imports = {
            item["import_id"]: item
            for item in self.manifest.get("imports", [])
        }
        self._segment_mode = self.manifest.get("storage_format") in {
            "segments-v1",
            "segments-v2",
        }
        self._compact_segment_mode = self.manifest.get("storage_format") == "segments-v2"
        self.postings_mode = postings_mode
        self._segments: list[_SegmentProjection] = []
        self._index_v2 = self.manifest.get("index_format") in {
            "sqlite-sidecar-v2",
            "sqlite-sidecar-v3",
        }
        import_sequences = {
            str(item["import_id"]): int(item["sequence"])
            for item in self.manifest.get("imports", [])
        }
        if self._segment_mode:
            for descriptor in self.manifest.get("segments", []):
                segment_id = str(descriptor["segment_id"])
                payload_item = next(
                    item
                    for item in descriptor["files"]
                    if item["path"].endswith("/payload.lcr")
                )
                index_suffix = (
                    "/index.c4"
                    if self._compact_segment_mode
                    else "/index.sqlite3"
                )
                index_item = next(
                    item
                    for item in descriptor["files"]
                    if item["path"].endswith(index_suffix)
                )
                postings_item = next(
                    (
                        item
                        for item in descriptor["files"]
                        if item["path"].endswith("/postings.bin")
                    ),
                    None,
                )
                lexicon_item = next(
                    (
                        item
                        for item in descriptor["files"]
                        if item["path"].endswith("/postings.lexicon.json")
                        or item["path"].endswith("/postings.lexicon.bin")
                    ),
                    None,
                )
                payload_path = _safe_relative(
                    self.root,
                    payload_item["path"],
                    storage_root=self.storage_root,
                )
                index_path = _safe_relative(
                    self.root,
                    index_item["path"],
                    storage_root=self.storage_root,
                )
                if self._compact_segment_mode:
                    self._segments.append(
                        _CompactSegmentProjection(
                            segment_id,
                            payload_path,
                            index_path,
                            imports=self.imports,
                            postings_mode=postings_mode,
                        )
                    )
                else:
                    self._segments.append(
                        _SegmentProjection(
                            segment_id,
                            payload_path,
                            index_path,
                            (
                                _safe_relative(
                                    self.root,
                                    postings_item["path"],
                                    storage_root=self.storage_root,
                                )
                                if postings_item is not None
                                else None
                            ),
                            (
                                _safe_relative(
                                    self.root,
                                    lexicon_item["path"],
                                    storage_root=self.storage_root,
                                )
                                if lexicon_item is not None
                                else None
                            ),
                            postings_verified=(
                                descriptor.get("postings_completeness", {}).get("status")
                                == "verified"
                            ),
                            postings_mode=postings_mode,
                            index_format=str(self.manifest["index_format"]),
                            import_sequences=import_sequences,
                        )
                    )
            self._payload = None
            self._index = None
        else:
            self._payload = LCRReader(self.root / "payload.lcr")
            self._index = sqlite3.connect(
                f"file:{(self.root / 'index.sqlite3').as_posix()}?mode=ro",
                uri=True,
            )
            self._index.row_factory = sqlite3.Row

    @property
    def generation_id(self) -> str:
        return str(self.manifest["generation_id"])

    @property
    def live_schemas(self) -> dict[str, SchemaDescriptor]:
        """Return only schemas referenced by the current live imports.

        Historical schema descriptors remain in immutable generations so old
        snapshots can be read, but they must not create search plans in a
        successor snapshot after their imports have been deleted.
        """

        live_schema_fps = {
            str(item["schema_fp"])
            for item in self.imports.values()
        }
        return {
            schema_fp: schema
            for schema_fp, schema in self.schemas.items()
            if schema_fp in live_schema_fps
        }

    def _assert_lease(self) -> None:
        if self._closed:
            raise RecoveryRequired(
                "snapshot_expired",
                "the generation reader is closed",
            )
        if self._lease is not None:
            self._lease.heartbeat()

    def iter_records(self) -> Iterator[dict[str, Any]]:
        self._assert_lease()
        heartbeat_counter = 0
        if self._segment_mode:
            for segment in self._segments:
                for record in segment.iter_records():
                    if heartbeat_counter >= 256:
                        self._assert_lease()
                        heartbeat_counter = 0
                    heartbeat_counter += 1
                    if record["import_id"] in self.imports:
                        yield record
            return
        for _, _, record in self._payload.iter_records():
            if heartbeat_counter >= 256:
                self._assert_lease()
                heartbeat_counter = 0
            heartbeat_counter += 1
            yield record

    def records_with_locations(self) -> Iterator[tuple[int, int, dict[str, Any]]]:
        self._assert_lease()
        heartbeat_counter = 0
        if self._segment_mode:
            for segment in self._segments:
                for offset, length, record in segment.payload.iter_records():
                    if heartbeat_counter >= 256:
                        self._assert_lease()
                        heartbeat_counter = 0
                    heartbeat_counter += 1
                    if record["import_id"] in self.imports:
                        yield offset, length, record
            return
        for offset, length, record in self._payload.iter_records():
            if heartbeat_counter >= 256:
                self._assert_lease()
                heartbeat_counter = 0
            heartbeat_counter += 1
            yield offset, length, record

    def segment_ids_without_live_imports(
        self,
        live_import_ids: set[str],
    ) -> set[str]:
        if not self._segment_mode:
            return set()
        return {
            segment.segment_id
            for segment in self._segments
            if segment.physical_import_ids().isdisjoint(live_import_ids)
        }

    def read_at(self, offset: int, *, segment_id: str | None = None) -> dict[str, Any]:
        self._assert_lease()
        if self._segment_mode:
            if segment_id is None:
                raise IntegrityError("invalid_locator", "segment locator is missing")
            for segment in self._segments:
                if segment.segment_id == segment_id:
                    return segment.read_at(offset)
            raise IntegrityError("invalid_locator", "segment locator is unknown")
        _, record = self._payload.read_at(offset)
        return record

    def _field_placeholders(self, fields: tuple[str, ...]) -> tuple[str, list[str]]:
        if not fields:
            return "", []
        names = list(fields)
        placeholders = ",".join("?" for _ in names)
        rows = self._index.execute(
            f"SELECT field_id FROM fields WHERE field_name IN ({placeholders})",
            names,
        ).fetchall()
        ids = [int(row["field_id"]) for row in rows]
        if not ids:
            return "", []
        return ",".join("?" for _ in ids), ids

    def _ids_for_clause(self, clause: object) -> set[str] | None:
        if isinstance(clause, ExactClause):
            if clause.profile == "text":
                return None
            names = clause.fields
            placeholder, values = self._field_placeholders(names)
            if not placeholder:
                return set()
            rows = self._index.execute(
                f"""
                SELECT occ_key FROM exact
                WHERE profile = ? AND field_id IN ({placeholder}) AND key = ?
                """,
                [clause.profile, *values, clause.value],
            ).fetchall()
            return {int(row["occ_key"]) for row in rows}
        if isinstance(clause, YearClause):
            names = clause.fields
            placeholder, values = self._field_placeholders(names)
            rows = self._index.execute(
                f"""
                SELECT occ_key FROM exact
                WHERE profile = 'year' AND field_id IN ({placeholder}) AND key = ?
                """,
                [*values, str(clause.year)],
            ).fetchall()
            return {int(row["occ_key"]) for row in rows}
        if isinstance(clause, CityClause):
            names = clause.fields
            placeholder, values = self._field_placeholders(names)
            rows = self._index.execute(
                f"""
                SELECT occ_key FROM exact
                WHERE profile = 'city' AND field_id IN ({placeholder}) AND key = ?
                """,
                [*values, clause.canonical],
            ).fetchall()
            return {int(row["occ_key"]) for row in rows}
        if isinstance(clause, TextClause):
            result: set[str] | None = None
            placeholder, values = self._field_placeholders(clause.fields)
            if not placeholder:
                return set()
            term_filter = (
                "token_id IN (SELECT token_id FROM tokens WHERE token = ?)"
                if self._index_v2
                else "token = ?"
            )
            for term in clause.terms:
                rows = self._index.execute(
                    f"""
                    SELECT occ_key FROM token
                    WHERE field_id IN ({placeholder}) AND {term_filter}
                    """,
                    [*values, term],
                ).fetchall()
                current = {int(row["occ_key"]) for row in rows}
                result = current if result is None else result & current
            return result or set()
        if isinstance(clause, PrefixClause):
            placeholder, values = self._field_placeholders(clause.fields)
            if not placeholder:
                return set()
            prefix_filter = (
                "token_id IN (SELECT token_id FROM tokens WHERE token LIKE ? || '%')"
                if self._index_v2
                else "token LIKE ? || '%'"
            )
            rows = self._index.execute(
                f"""
                SELECT DISTINCT occ_key FROM token
                WHERE field_id IN ({placeholder}) AND {prefix_filter}
                """,
                [*values, clause.prefix],
            ).fetchall()
            return {int(row["occ_key"]) for row in rows}
        return None

    def candidate_ids(self, plan: QueryPlan) -> set[str] | None:
        self._assert_lease()
        if self._segment_mode:
            return {
                str(row["occurrence_id"])
                for row in self.iter_candidate_metadata(plan)
            }
        candidates: set[str] | None = None
        for clause in plan.clauses:
            current = self._ids_for_clause(clause)
            if current is None:
                return None
            candidates = current if candidates is None else candidates & current
        return candidates or set()

    def _candidate_subquery(self, clause: object) -> tuple[str, list[Any]] | None:
        if isinstance(clause, (ExactClause, YearClause, CityClause)):
            if isinstance(clause, ExactClause):
                if clause.profile == "text":
                    return None
                profile = clause.profile
                key = clause.value
                fields = clause.fields
            elif isinstance(clause, YearClause):
                profile = "year"
                key = str(clause.year)
                fields = clause.fields
            else:
                profile = "city"
                key = clause.canonical
                fields = clause.fields
            placeholder, values = self._field_placeholders(fields)
            if not placeholder:
                return None
            return (
                f"""
                SELECT occ_key FROM exact
                WHERE profile = ? AND field_id IN ({placeholder}) AND key = ?
                """,
                [profile, *values, key],
            )
        if isinstance(clause, TextClause):
            placeholder, fields = self._field_placeholders(clause.fields)
            terms = tuple(dict.fromkeys(clause.terms))
            if not placeholder or not terms:
                return None
            term_placeholder = ",".join("?" for _ in terms)
            if self._index_v2:
                return (
                    f"""
                    SELECT occ_key FROM token
                    WHERE field_id IN ({placeholder})
                      AND token_id IN (
                          SELECT token_id FROM tokens
                          WHERE token IN ({term_placeholder})
                      )
                    GROUP BY occ_key
                    HAVING COUNT(DISTINCT token_id) = ?
                    """,
                    [*fields, *terms, len(terms)],
                )
            return (
                f"""
                SELECT occ_key FROM token
                WHERE field_id IN ({placeholder})
                  AND token IN ({term_placeholder})
                GROUP BY occ_key
                HAVING COUNT(DISTINCT token) = ?
                """,
                [*fields, *terms, len(terms)],
            )
        if isinstance(clause, PrefixClause):
            placeholder, fields = self._field_placeholders(clause.fields)
            if not placeholder:
                return None
            if self._index_v2:
                return (
                    f"""
                    SELECT DISTINCT occ_key FROM token
                    WHERE field_id IN ({placeholder})
                      AND token_id IN (
                          SELECT token_id FROM tokens WHERE token LIKE ? || '%'
                      )
                    """,
                    [*fields, clause.prefix],
                )
            return (
                f"""
                SELECT DISTINCT occ_key FROM token
                WHERE field_id IN ({placeholder}) AND token LIKE ? || '%'
                """,
                [*fields, clause.prefix],
            )
        return None

    def iter_candidate_metadata(
        self,
        plan: QueryPlan,
        *,
        import_id: str | None = None,
        schema_fp: str | None = None,
        max_rows: int | None = None,
        stream: bool = False,
    ) -> Iterator[sqlite3.Row]:
        self._assert_lease()
        if self._segment_mode:
            iterators = [
                segment.iter_candidate_metadata(
                    plan,
                    import_id=import_id,
                    schema_fp=schema_fp,
                    max_rows=max_rows,
                    stream=stream,
                )
                for segment in self._segments
            ]
            emitted = 0
            for row in heapq.merge(
                *iterators,
                key=lambda item: (
                    int(item["sequence"]),
                    int(item["row_ordinal"]),
                    str(item["occurrence_id"]),
                ),
            ):
                if row["import_id"] in self.imports:
                    yield row
                    emitted += 1
                    if max_rows is not None and emitted >= max_rows:
                        return
            return
        subqueries: list[str] = []
        params: list[Any] = []
        for clause in plan.clauses:
            result = self._candidate_subquery(clause)
            if result is None:
                yield from iter(self.all_metadata(import_id=import_id))
                return
            query, values = result
            subqueries.append(query)
            params.extend(values)
        if not subqueries:
            return
        candidate_sql = " INTERSECT ".join(subqueries)
        sql = f"""
            SELECT r.* FROM records AS r
            JOIN ({candidate_sql}) AS candidates
              ON candidates.occ_key = r.occ_key
        """
        if import_id is not None:
            sql += " WHERE r.import_id = ?"
            params.append(import_id)
        sql += " ORDER BY r.sequence, r.row_ordinal, r.occurrence_id"
        yield from self._index.execute(sql, params)

    def certified_candidate_count(
        self,
        plan_entries: list[tuple[SchemaDescriptor, QueryPlan]],
        *,
        import_id: str | None = None,
    ) -> int | None:
        """Return an index count only when the compact proof makes it safe.

        The compact semantic proof establishes equality between the canonical
        payload's exact/token relations and the immutable sidecar.  We still
        canonical-verify the page that is returned to the caller, but a
        certified compact snapshot may use sidecar cardinality for ``total``
        and avoid scanning every matching payload row. Mixed-schema segments
        still filter candidate locators by schema before counting.
        """

        if (
            not self._compact_segment_mode
            or import_id is not None
            or any(
                segment.get("semantic_completeness", {}).get("status")
                != "verified"
                or segment.get("semantic_completeness", {}).get("method")
                != COMPACT_DIFFERENTIAL_METHOD
                for segment in self.manifest.get("segments", [])
            )
        ):
            return None
        total = 0
        schema_filter = len(self.live_schemas) > 1
        for schema, plan in plan_entries:
            for segment in self._segments:
                count = segment.candidate_count(
                    plan,
                    schema_fp=schema.schema_fp if schema_filter else None,
                )
                if count is None:
                    return None
                total += count
        return total

    def metadata_for_ids(
        self,
        occurrence_ids: Iterable[str],
        *,
        import_id: str | None = None,
    ) -> list[sqlite3.Row]:
        self._assert_lease()
        if self._segment_mode:
            requested = set(occurrence_ids)
            if not requested:
                return []
            rows = [
                row
                for segment in self._segments
                for row in segment.all_metadata(import_id=import_id)
                if row["occurrence_id"] in requested
                and row["import_id"] in self.imports
            ]
            return sorted(
                rows,
                key=lambda item: (
                    int(item["sequence"]),
                    int(item["row_ordinal"]),
                    str(item["occurrence_id"]),
                ),
            )
        ids = list(occurrence_ids)
        if not ids:
            return []
        result: list[sqlite3.Row] = []
        for start in range(0, len(ids), 500):
            chunk = ids[start : start + 500]
            placeholders = ",".join("?" for _ in chunk)
            sql = f"""
                SELECT * FROM records
                WHERE occurrence_id IN ({placeholders})
            """
            params: list[Any] = list(chunk)
            if import_id is not None:
                sql += " AND import_id = ?"
                params.append(import_id)
            result.extend(self._index.execute(sql, params).fetchall())
        return result

    def all_metadata(self, *, import_id: str | None = None) -> list[sqlite3.Row]:
        self._assert_lease()
        if self._segments:
            iterators = [
                segment.all_metadata(import_id=import_id)
                for segment in self._segments
            ]
            return [
                row
                for row in heapq.merge(
                    *iterators,
                    key=lambda item: (
                        int(item["sequence"]),
                        int(item["row_ordinal"]),
                        str(item["occurrence_id"]),
                    ),
                )
                if row["import_id"] in self.imports
            ]
        if import_id is None:
            return self._index.execute(
                """
                SELECT * FROM records
                ORDER BY sequence, row_ordinal, occurrence_id
                """
            ).fetchall()
        return self._index.execute(
            """
            SELECT * FROM records WHERE import_id = ?
            ORDER BY sequence, row_ordinal, occurrence_id
            """,
            (import_id,),
        ).fetchall()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        first_error: BaseException | None = None
        try:
            if self._segment_mode:
                for segment in self._segments:
                    try:
                        segment.close()
                    except BaseException as exc:
                        if first_error is None:
                            first_error = exc
            else:
                try:
                    self._index.close()
                except BaseException as exc:
                    first_error = exc
                try:
                    self._payload.close()
                except BaseException as exc:
                    if first_error is None:
                        first_error = exc
        finally:
            try:
                if self._lease is not None:
                    self._lease.close()
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
            try:
                if self._on_close is not None:
                    self._on_close()
                    self._on_close = None
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error

    def __enter__(self) -> "GenerationReader":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()


class GenerationManager:
    def __init__(
        self,
        data_root: str | Path,
        catalog: Catalog,
        *,
        fault_hook: Callable[[str], None] | None = None,
        writer_lock: CrossProcessFileLock | None = None,
        lease_registry_lock: CrossProcessFileLock | None = None,
        lease_ttl_seconds: float = 30.0,
        postings_mode: str = "auto",
        auto_start: bool = True,
    ):
        if postings_mode not in {"auto", "compressed", "sqlite"}:
            raise ValueError("postings_mode must be auto, compressed, or sqlite")
        self.data_root = Path(data_root)
        self.generations_dir = self.data_root / "generations"
        self.segments_dir = self.data_root / "segments"
        self.staging_dir = self.data_root / "staging"
        self.scratch_dir = self.data_root / "scratch"
        self.current_path = self.data_root / "CURRENT"
        for path in (
            self.generations_dir,
            self.segments_dir,
            self.staging_dir,
            self.scratch_dir,
        ):
            path.mkdir(parents=True, exist_ok=True)
        self.catalog = catalog
        self.fault_hook = fault_hook
        self.writer_lock = writer_lock or CrossProcessFileLock(
            self.data_root / "locks" / "writer.lock",
            busy_code="writer_busy",
        )
        self.lease_registry_lock = lease_registry_lock or CrossProcessFileLock(
            self.data_root / "locks" / "leases.lock",
            busy_code="lease_registry_busy",
        )
        self.lease_ttl_seconds = float(lease_ttl_seconds)
        self.postings_mode = postings_mode
        if self.lease_ttl_seconds <= 0:
            raise ValueError("lease_ttl_seconds must be positive")
        self.lease_root = self.data_root / "leases"
        self.lease_root.mkdir(parents=True, exist_ok=True)
        self.cursor_pin_root = self.lease_root / "cursors"
        self.cursor_pin_root.mkdir(parents=True, exist_ok=True)
        self.owner_id = f"{os.getpid()}-{uuid.uuid4().hex}"
        self.owner_epoch = self.catalog.begin_owner_epoch()
        self.recovery_error: str | None = None
        self.recovery_error_detail: dict[str, str] | None = None
        self.reconciliation: dict[str, list[str]] = {
            "failed_import_ids": [],
            "abandoned_generation_ids": [],
        }
        self._startup_lock = threading.RLock()
        self._started = False
        self._validated_manifest: dict[str, Any] | None = None
        self._migration_fence_error: Phase1Error | None = None
        if auto_start:
            self.start()

    def start(self) -> dict[str, Any] | None:
        """Run recovery exactly once and return the trusted serving manifest."""

        with self._startup_lock:
            if self._started:
                return self._validated_manifest
            with self.writer_lock:
                self._recover_stale_migration_fence()
                self.reconciliation = self.catalog.reconcile_startup()
                self.recover()
                self._reconcile_filesystem_artifacts()
                self.reclaim_unreferenced_generations()
            self._started = True
            return self._validated_manifest

    @property
    def migration_fence_path(self) -> Path:
        return self.data_root / "locks" / _MIGRATION_FENCE_NAME

    @property
    def migration_fence(self) -> dict[str, Any] | None:
        return self._read_migration_fence()

    @property
    def migration_fence_error(self) -> Phase1Error | None:
        return self._migration_fence_error

    def _read_migration_fence(self) -> dict[str, Any] | None:
        path = self.migration_fence_path
        if not path.exists():
            return None
        try:
            value = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise RecoveryRequired(
                "repair_required",
                "storage-location migration fence is unreadable",
            ) from exc
        source_root = value.get("source_root") if isinstance(value, dict) else None
        target_root = value.get("target_root") if isinstance(value, dict) else None
        operation_id = value.get("operation_id") if isinstance(value, dict) else None
        source_matches = (
            isinstance(source_root, str)
            and bool(source_root.strip())
            and os.path.normcase(os.path.abspath(source_root))
            == os.path.normcase(os.path.abspath(str(self.data_root)))
        )
        paths_are_absolute = all(
            isinstance(item, str) and Path(item).is_absolute()
            for item in (source_root, target_root)
        )
        if (
            not isinstance(value, dict)
            or value.get("version") != 1
            or value.get("state") not in {"migrating", "cutover"}
            or not isinstance(operation_id, str)
            or not operation_id.strip()
            or not isinstance(target_root, str)
            or not target_root.strip()
            or not source_matches
            or not paths_are_absolute
        ):
            raise RecoveryRequired(
                "repair_required",
                "storage-location migration fence is invalid",
            )
        return value

    def assert_migration_writable(self) -> None:
        """Reject writes from a process bound to a root superseded by migration."""

        try:
            fence = self._read_migration_fence()
        except Phase1Error as exc:
            raise StorageError(
                "restart_required",
                "файл защиты переноса повреждён; требуется проверить расположение базы",
            ) from exc
        if fence is None:
            return
        raise StorageError(
            "restart_required",
            "storage location migration changed this root; restart is required",
        )

    def begin_migration_fence(self, *, operation_id: str, target_root: Path) -> None:
        """Publish a durable source-root write fence before copying begins."""

        if self._read_migration_fence() is not None:
            raise StorageError(
                "restart_required",
                "another storage location migration already owns this root",
            )
        payload = (
            canonical_json(
                {
                    "version": 1,
                    "state": "migrating",
                    "operation_id": operation_id,
                    "source_root": str(self.data_root.resolve()),
                    "target_root": str(target_root.resolve()),
                    "created_at": time.time(),
                }
            )
            + "\n"
        ).encode("utf-8")
        _atomic_write(self.migration_fence_path, payload)

    def mark_migration_cutover(
        self,
        *,
        operation_id: str,
        target_root: Path,
        target_manifest_sha256: str | None,
    ) -> None:
        """Make the source fence durable before the external config commit."""

        fence = self._read_migration_fence()
        if fence is None or fence["operation_id"] != operation_id:
            raise StorageError(
                "migration_fence_invalid",
                "storage-location migration fence is missing or belongs to another operation",
            )
        payload = (
            canonical_json(
                {
                    **fence,
                    "state": "cutover",
                    "target_root": str(target_root.resolve()),
                    "target_manifest_sha256": target_manifest_sha256,
                    "cutover_at": time.time(),
                }
            )
            + "\n"
        ).encode("utf-8")
        _atomic_write(self.migration_fence_path, payload)

    def clear_migration_fence(self) -> None:
        try:
            self.migration_fence_path.unlink(missing_ok=True)
            _sync_directory(self.migration_fence_path.parent)
        except OSError as exc:
            raise StorageError(
                "migration_fence_cleanup_failed",
                "storage-location migration fence could not be removed",
            ) from exc

    def _recover_stale_migration_fence(self) -> None:
        """Clear only an interrupted pre-cutover fence during startup recovery."""

        try:
            fence = self._read_migration_fence()
        except Phase1Error as exc:
            self._migration_fence_error = exc
            return
        if fence is not None and fence["state"] == "migrating":
            self.clear_migration_fence()

    @property
    def validated_manifest(self) -> dict[str, Any] | None:
        """The manifest accepted by the last completed startup recovery."""

        return self._validated_manifest

    def _reconcile_filesystem_artifacts(self) -> None:
        """Remove only artifacts proven to be abandoned by the catalog."""

        for path in self.generations_dir.iterdir():
            if path.name.startswith(".tmp-") and path.is_dir():
                shutil.rmtree(path, ignore_errors=True)
                continue
            if not path.is_dir():
                continue
            generation = self.catalog.get_generation(path.name)
            if generation is None:
                continue
            if generation["state"] in {"PREPARED", "ABANDONED"}:
                shutil.rmtree(path, ignore_errors=True)

        for path in self.staging_dir.iterdir():
            if not path.is_dir():
                continue
            imported = self.catalog.get_import(path.name)
            if imported is None:
                continue
            if imported["state"] in {"READY", "FAILED", "DELETED"}:
                shutil.rmtree(path, ignore_errors=True)

        # Phase 10 briefly experimented with an unbound persistent
        # ``index.c4.v3`` cache beside legacy compact indexes. It was never
        # part of a manifest, so it could inflate the ledger without being
        # covered by artifact validation. Remove only these exact, known
        # auxiliary names while holding the writer lock; the canonical
        # ``payload.lcr`` and ``index.c4`` are untouched.
        if self.segments_dir.is_dir():
            for segment_dir in self.segments_dir.iterdir():
                if not segment_dir.is_dir() or segment_dir.name.startswith("."):
                    continue
                for child in segment_dir.iterdir():
                    if (
                        child.name == "index.c4.v3"
                        or child.name.startswith(".index.c4.v3.")
                    ):
                        try:
                            if child.is_file() or child.is_symlink():
                                child.unlink()
                        except OSError:
                            # An unreadable auxiliary file is not promoted
                            # into the serving graph; leave diagnostics for
                            # the next reconciliation pass.
                            continue

        cert_root = self.data_root / "catalog" / "validation-certs"
        if cert_root.is_dir():
            for certificate in cert_root.glob("*.json"):
                generation_id = certificate.stem
                if not (self.generations_dir / generation_id).exists():
                    _remove_validation_cert(self.data_root, generation_id)

    def _fault(self, event: str) -> None:
        if self.fault_hook is not None:
            self.fault_hook(event)

    def _new_reader_lease(self, generation_id: str) -> DurableReaderLease:
        lease_id = f"{self.owner_id}-{uuid.uuid4().hex}"
        return DurableReaderLease(
            self.lease_root / generation_id / f"{lease_id}.json",
            generation_id=generation_id,
            owner_id=self.owner_id,
            owner_epoch=self.owner_epoch,
            ttl_seconds=self.lease_ttl_seconds,
            registry_lock=self.lease_registry_lock,
        )

    def _reap_expired_leases_locked(self) -> None:
        now = time.time()
        for generation_dir in self.lease_root.iterdir():
            if not generation_dir.is_dir():
                continue
            for lease_path in generation_dir.glob("*.json"):
                try:
                    value = json.loads(lease_path.read_text(encoding="utf-8"))
                    expires_at = value.get("expires_at")
                    expired = (
                        isinstance(value, dict)
                        and type(expires_at) in {int, float}
                        and float(expires_at) <= now
                    )
                except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                    expired = False
                if expired:
                    lease_path.unlink(missing_ok=True)

    def _has_active_lease_locked(self, generation_id: str) -> bool:
        now = time.time()
        lease_dir = self.lease_root / generation_id
        if not lease_dir.is_dir():
            return False
        for lease_path in lease_dir.glob("*.json"):
            try:
                value = json.loads(lease_path.read_text(encoding="utf-8"))
                if (
                    not isinstance(value, dict)
                    or value.get("version") != 1
                    or value.get("generation_id") != generation_id
                    or not isinstance(value.get("owner_id"), str)
                    or type(value.get("owner_epoch")) is not int
                    or value["owner_epoch"] <= 0
                    or type(value.get("expires_at")) not in {int, float}
                    or float(value["expires_at"]) <= now
                ):
                    continue
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                # An unreadable lease protects the snapshot. Reclamation can
                # never turn uncertain reader state into data loss.
                return True
            return True
        return False

    @staticmethod
    def _cursor_digest(token: str) -> str:
        return hashlib.sha256(token.encode("utf-8")).hexdigest()

    def _cursor_pin_path(self, generation_id: str, token: str) -> Path:
        return (
            self.cursor_pin_root
            / generation_id
            / f"{self._cursor_digest(token)}.json"
        )

    def pin_cursor(
        self,
        generation_id: str,
        token: str,
        expires_at: int,
    ) -> None:
        """Durably retain a generation for a cursor's signed lifetime."""

        if type(expires_at) is not int or expires_at <= int(time.time()):
            raise RecoveryRequired("cursor_expired", "cursor has expired")
        path = self._cursor_pin_path(generation_id, token)
        with self.lease_registry_lock:
            generation = self.catalog.get_generation(generation_id)
            if generation is None or generation["state"] != "READY":
                raise RecoveryRequired(
                    "snapshot_expired",
                    "cursor generation is no longer retained",
                )
            payload = (
                canonical_json(
                    {
                        "version": 1,
                        "generation_id": generation_id,
                        "token_sha256": self._cursor_digest(token),
                        "expires_at": expires_at,
                    }
                )
                + "\n"
            ).encode("utf-8")
            path.parent.mkdir(parents=True, exist_ok=True)
            _atomic_write(path, payload)

    def cursor_pin_active(self, generation_id: str, token: str) -> bool:
        """Check a cursor pin atomically with generation reclamation."""

        with self.lease_registry_lock:
            # CURRENT is never reclaimable. This also keeps a cursor issued
            # before a clean backup/restore valid while the restored snapshot
            # is still current, even though lease sidecars are intentionally
            # excluded from backups.
            try:
                if self.current_id() == generation_id:
                    return True
            except Phase1Error:
                return False
            path = self._cursor_pin_path(generation_id, token)
            try:
                generation = self.catalog.get_generation(generation_id)
                if generation is None or generation["state"] != "READY":
                    path.unlink(missing_ok=True)
                    return False
                value = json.loads(path.read_text(encoding="utf-8"))
                valid = (
                    isinstance(value, dict)
                    and value.get("version") == 1
                    and value.get("generation_id") == generation_id
                    and value.get("token_sha256") == self._cursor_digest(token)
                    and type(value.get("expires_at")) is int
                    and value["expires_at"] > int(time.time())
                )
            except (OSError, UnicodeDecodeError, json.JSONDecodeError):
                return False
            if not valid:
                try:
                    path.unlink(missing_ok=True)
                except OSError:
                    pass
                return False
            return True

    def _active_cursor_generation_ids_locked(self) -> set[str]:
        """Return generations protected by unexpired cursor pins.

        A malformed or unreadable pin is conservative: it protects the
        generation instead of turning uncertain retention state into data
        loss.
        """

        protected: set[str] = set()
        now = int(time.time())
        if not self.cursor_pin_root.is_dir():
            return protected
        for generation_dir in self.cursor_pin_root.iterdir():
            if not generation_dir.is_dir():
                continue
            generation_id = generation_dir.name
            generation = self.catalog.get_generation(generation_id)
            if generation is None or generation["state"] != "READY":
                for path in generation_dir.glob("*.json"):
                    path.unlink(missing_ok=True)
                continue
            for path in generation_dir.glob("*.json"):
                try:
                    value = json.loads(path.read_text(encoding="utf-8"))
                    if (
                        not isinstance(value, dict)
                        or value.get("version") != 1
                        or value.get("generation_id") != generation_id
                        or not isinstance(value.get("token_sha256"), str)
                        or len(value["token_sha256"]) != 64
                        or any(
                            char not in _HEX_DIGEST
                            for char in value["token_sha256"]
                        )
                        or type(value.get("expires_at")) is not int
                    ):
                        raise ValueError("invalid cursor pin")
                    if value["expires_at"] <= now:
                        path.unlink(missing_ok=True)
                    else:
                        protected.add(generation_id)
                except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
                    protected.add(generation_id)
        return protected

    def _read_pointer(self) -> tuple[str, str]:
        try:
            value = json.loads(self.current_path.read_text(encoding="utf-8"))
            if not isinstance(value, dict):
                raise ValueError
            generation_id = value["generation_id"]
            manifest_hash = value["manifest_sha256"]
            if not isinstance(generation_id, str) or not isinstance(manifest_hash, str):
                raise ValueError
            return generation_id, manifest_hash
        except Exception as exc:
            raise RecoveryRequired("repair_required", "CURRENT pointer is invalid") from exc

    def _write_pointer(self, generation_id: str, manifest_hash: str) -> None:
        payload = (
            canonical_json(
                {
                    "version": 1,
                    "generation_id": generation_id,
                    "manifest_sha256": manifest_hash,
                }
            )
            + "\n"
        ).encode("utf-8")
        _atomic_write(self.current_path, payload)

    def recover(self) -> None:
        self.recovery_error = None
        self.recovery_error_detail = None
        self._validated_manifest = None
        preferred_fallbacks: list[str] = []
        if not self.current_path.exists():
            for generation_id in self.catalog.ready_generation_ids():
                try:
                    manifest = validate_generation(
                        self.generations_dir / generation_id,
                        storage_root=self.data_root,
                    )
                except Phase1Error:
                    continue
                manifest_bytes = (self.generations_dir / generation_id / "manifest.json").read_bytes()
                self._write_pointer(generation_id, hashlib.sha256(manifest_bytes).hexdigest())
                self.catalog.set_current_generation(generation_id)
                self._validated_manifest = manifest
                return
            return

        generation_id: str | None = None
        try:
            generation_id, manifest_hash = self._read_pointer()
            _log(f"[startup] checking generation {generation_id}...")
            manifest = validate_generation(
                self.generations_dir / generation_id,
                expected_manifest_hash=manifest_hash,
                storage_root=self.data_root,
            )
            catalog_generation = self.catalog.get_generation(generation_id)
            if (
                catalog_generation is None
                or catalog_generation["state"] != "READY"
                or catalog_generation["manifest_hash"] != manifest_hash
            ):
                raise RecoveryRequired(
                    "repair_required",
                    "CURRENT is not backed by a committed catalog generation",
                )
            self.catalog.set_current_generation(generation_id)
            self._validated_manifest = manifest
            return
        except Phase1Error as exc:
            self.recovery_error = exc.code
            self.recovery_error_detail = {
                "code": exc.code,
                "message": exc.message,
            }
            catalog_generation = (
                self.catalog.get_generation(generation_id)
                if generation_id is not None
                else None
            )
            if catalog_generation is not None:
                parent_id = catalog_generation.get("parent_generation_id")
                if isinstance(parent_id, str):
                    preferred_fallbacks.append(parent_id)

        candidates = preferred_fallbacks + self.catalog.ready_generation_ids()
        seen: set[str] = set()
        for generation_id in candidates:
            if generation_id in seen:
                continue
            seen.add(generation_id)
            try:
                _log(f"[startup] checking generation {generation_id}...")
                manifest = validate_generation(
                    self.generations_dir / generation_id,
                    storage_root=self.data_root,
                )
            except Phase1Error:
                continue
            manifest_bytes = (self.generations_dir / generation_id / "manifest.json").read_bytes()
            self._write_pointer(generation_id, hashlib.sha256(manifest_bytes).hexdigest())
            self.catalog.set_current_generation(generation_id)
            self.recovery_error = None
            self.recovery_error_detail = None
            self._validated_manifest = manifest
            return

    def current_id(self) -> str | None:
        if self.recovery_error:
            return None
        if not self.current_path.exists():
            return None
        generation_id, _ = self._read_pointer()
        return generation_id

    def current_binding(self) -> tuple[str, str] | None:
        """Read the small CURRENT binding without opening generation artifacts."""

        if not self.current_path.exists():
            return None
        return self._read_pointer()

    def open(
        self,
        generation_id: str | None = None,
        *,
        validated_manifest: dict[str, Any] | None = None,
    ) -> GenerationReader:
        explicit = generation_id is not None
        if not self._started:
            raise RecoveryRequired(
                "index_not_ready",
                "storage startup validation is still in progress",
            )
        selected = generation_id or self.current_id()
        if selected is None:
            if self.recovery_error:
                raise RecoveryRequired("repair_required", "no validated generation is available")
            raise RecoveryRequired("search_unavailable", "no generation has been published")
        with self.lease_registry_lock:
            catalog_generation = self.catalog.get_generation(selected)
            if catalog_generation is None or catalog_generation["state"] != "READY":
                raise RecoveryRequired(
                    "snapshot_expired" if explicit else "repair_required",
                    "requested snapshot is no longer retained"
                    if explicit
                    else "requested generation is not catalog-committed",
                )
            lease = self._new_reader_lease(selected)
            try:
                lease.acquire()
                return GenerationReader(
                    self.generations_dir / selected,
                    storage_root=self.data_root,
                    lease=lease,
                    postings_mode=self.postings_mode,
                    validated_manifest=(
                        validated_manifest
                        if validated_manifest is not None
                        and str(validated_manifest.get("generation_id")) == selected
                        else None
                    ),
                )
            except BaseException:
                lease.close()
                raise

    def reclaim_unreferenced_generations(self) -> tuple[str, ...]:
        """Remove sealed snapshots that contain no currently live imports.

        A retired snapshot is not a serving snapshot anymore. It is safe to
        reclaim once every import it contains is no longer READY and no reader
        lease is holding the directory open. Invalid artifacts are left in
        place for fail-closed recovery diagnostics.
        """
        with self.writer_lock:
            if self.recovery_error:
                return ()
            current = self.current_id()
            if current is None:
                return ()
            protected = {current}

            candidates = [
                (generation_id, True)
                for generation_id in self.catalog.ready_generation_ids()
            ]
            candidates.extend(
                (generation_id, False)
                for generation_id in self.catalog.retired_generation_ids()
            )
            validated_candidates: list[tuple[str, bool]] = []
            for generation_id, is_ready in candidates:
                if generation_id in protected:
                    continue
                generation_dir = self.generations_dir / generation_id
                if is_ready:
                    try:
                        validate_generation(
                            generation_dir,
                            storage_root=self.data_root,
                        )
                    except Phase1Error:
                        continue
                validated_candidates.append((generation_id, is_ready))

            reclaimed: list[str] = []
            with self.lease_registry_lock:
                self._reap_expired_leases_locked()
                protected.update(self._active_cursor_generation_ids_locked())
                for generation_id, is_ready in validated_candidates:
                    if generation_id in protected:
                        continue
                    if self._has_active_lease_locked(generation_id):
                        continue
                    generation_dir = self.generations_dir / generation_id
                    try:
                        self.catalog.retire_generation(generation_id)
                        if generation_dir.exists():
                            shutil.rmtree(generation_dir)
                        if generation_dir.exists():
                            continue
                        _remove_validation_cert(self.data_root, generation_id)
                    except (OSError, Phase1Error):
                        continue
                    reclaimed.append(generation_id)
                self._reclaim_unreferenced_segments_locked()
                return tuple(reclaimed)

    def _reclaim_unreferenced_segments_locked(self) -> tuple[str, ...]:
        referenced: set[str] = set()
        for generation_dir in self.generations_dir.iterdir():
            if not generation_dir.is_dir() or generation_dir.name.startswith("."):
                continue
            try:
                manifest = validate_generation(
                    generation_dir,
                    storage_root=self.data_root,
                )
            except Phase1Error:
                continue
            for segment in manifest.get("segments", []):
                if isinstance(segment, dict) and isinstance(
                    segment.get("segment_id"), str
                ):
                    referenced.add(segment["segment_id"])
        reclaimed: list[str] = []
        if not self.segments_dir.exists():
            return ()
        for segment_dir in self.segments_dir.iterdir():
            if not segment_dir.is_dir() or segment_dir.name.startswith("."):
                continue
            if segment_dir.name in referenced:
                continue
            try:
                shutil.rmtree(segment_dir)
            except OSError:
                continue
            reclaimed.append(segment_dir.name)
        return tuple(reclaimed)

    def reclaim_unreferenced_segments(self) -> tuple[str, ...]:
        with self.writer_lock:
            with self.lease_registry_lock:
                self._reap_expired_leases_locked()
                return self._reclaim_unreferenced_segments_locked()

    def publish(
        self,
        generation_dir: Path,
        manifest: dict[str, Any],
        *,
        visible_import_ids: list[str],
        deleted_import_id: str | None = None,
        expected_parent_generation_id: str | None | object = _UNSET,
        writer_epoch: int | None = None,
    ) -> str:
        manifest_bytes = (canonical_json(manifest) + "\n").encode("utf-8")
        manifest_hash = hashlib.sha256(manifest_bytes).hexdigest()
        generation_id = str(manifest["generation_id"])
        expected_parent = (
            manifest.get("parent_generation_id")
            if expected_parent_generation_id is _UNSET
            else expected_parent_generation_id
        )
        self.catalog.register_generation(
            generation_id=generation_id,
            parent_generation_id=manifest.get("parent_generation_id"),
            manifest_hash=manifest_hash,
            row_count=int(manifest["row_count"]),
        )
        previous_pointer = (
            self.current_path.read_bytes() if self.current_path.exists() else None
        )
        catalog_committed = False
        try:
            self._write_pointer(generation_id, manifest_hash)
            self._fault("publish.after_current_replace")
            self.catalog.publish_generation(
                generation_id=generation_id,
                manifest_hash=manifest_hash,
                visible_import_ids=visible_import_ids,
                deleted_import_id=deleted_import_id,
                expected_parent_generation_id=expected_parent,
                writer_epoch=writer_epoch,
            )
            catalog_committed = True
            self._validated_manifest = manifest
            self._fault("publish.after_catalog_commit")
        except Exception as exc:
            if catalog_committed:
                raise
            try:
                if previous_pointer is None:
                    self.current_path.unlink(missing_ok=True)
                else:
                    _atomic_write(self.current_path, previous_pointer)
            except Exception as restore_exc:
                self.recovery_error = "repair_required"
                raise StorageError(
                    "publication_rollback_failed",
                    "publication failed and the previous CURRENT pointer could not be restored",
                ) from restore_exc
            if isinstance(exc, StorageError) and exc.code == "stale_writer":
                try:
                    self.catalog.abandon_generation(generation_id)
                except Phase1Error:
                    self.recovery_error = "repair_required"
            raise
        return generation_id

    def verify_current(self) -> dict[str, Any]:
        with self.open() as reader:
            return reader.manifest
