from __future__ import annotations

import base64
import gzip
import hashlib
import json
import sqlite3
import stat
import tarfile
import zipfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Any, BinaryIO, Iterator

from .errors import IngestError
from .ids import sha256_json
from .io import write_all


JSON_NULL = object()
DEFAULT_MAX_EXPANDED_BYTES = 50_000_000_000
DEFAULT_MAX_ARCHIVE_DEPTH = 4
_JSON_CHUNK_CHARS = 64 * 1024


def _preserve_json_pairs(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    counts: dict[str, int] = {}
    for key, value in pairs:
        count = counts.get(key, 0) + 1
        counts[key] = count
        result[key if count == 1 else f"{key} #{count}"] = value
    return result


@dataclass(frozen=True, slots=True)
class SourceMember:
    member_id: str
    logical_path: str
    path: Path
    format: str
    parser_profile: str
    encoding: str
    delimiter: str
    member_digest: str
    member_bytes: int | None
    container: str | None = None
    table_name: str | None = None

    def to_json(self, *, schema_fp: str) -> dict[str, Any]:
        value: dict[str, Any] = {
            "member_id": self.member_id,
            "logical_path": self.logical_path,
            "member_digest": self.member_digest,
            "member_bytes": self.member_bytes,
            "format": self.format,
            "parser_profile": self.parser_profile,
            "encoding": self.encoding,
            "delimiter": self.delimiter,
            "member_schema_fp": schema_fp,
        }
        if self.container is not None:
            value["container"] = self.container
        if self.table_name is not None:
            value["table_name"] = self.table_name
        return value


@dataclass(frozen=True, slots=True)
class FormatRoute:
    source_format: str
    parser_profile: str
    encoding: str
    delimiter: str
    members: tuple[SourceMember, ...]


def json_cell(value: Any) -> str | object:
    """Convert JSON/SQLite values without collapsing explicit null."""

    if value is None:
        return JSON_NULL
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, str):
        return value
    if isinstance(value, bytes):
        return "base64:" + base64.b64encode(value).decode("ascii")
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        return repr(value)
    try:
        return json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
    except (TypeError, ValueError) as exc:
        raise IngestError(
            "invalid_value",
            f"value cannot be represented deterministically: {type(value).__name__}",
        ) from exc


def _format_kind(label: str) -> str:
    lowered = label.casefold()
    if lowered.endswith((".tar.gz", ".tgz", ".tar")):
        return "tar"
    if lowered.endswith(".zip"):
        return "zip"
    if lowered.endswith(".gz"):
        return "gzip"
    if lowered.endswith((".jsonl", ".ndjson")):
        return "jsonl"
    if lowered.endswith(".json"):
        return "json"
    if lowered.endswith((".sqlite", ".sqlite3", ".db")):
        return "sqlite"
    if lowered.endswith((".xlsx", ".xlsm")):
        return "xlsx"
    if lowered.endswith(".xls"):
        return "xls"
    if lowered.endswith(".sql"):
        return "sql"
    return "csv"


def _parser_profile(kind: str) -> str:
    return {
        "csv": "csv-rfc4180-v1",
        "json": "json-array-v1",
        "jsonl": "jsonl-object-v1",
        "sqlite-table": "sqlite-readonly-v1",
        "xlsx": "xlsx-openpyxl-v1",
        "xls": "xls-xlrd-v1",
        "sql": "mysql-insert-dump-v1",
    }.get(kind, "format-router-v1")


def _safe_member_name(value: str) -> str:
    name = str(value).replace("\\", "/")
    if "\x00" in name:
        raise IngestError("unsafe_archive_member", "archive member contains NUL")
    if name.startswith("/"):
        raise IngestError("unsafe_archive_member", "archive member is absolute")
    parts = PurePosixPath(name).parts
    if not parts or any(part in {"", ".", ".."} for part in parts):
        raise IngestError("unsafe_archive_member", "archive member path is not normalized")
    return "/".join(parts)


def _readonly_uri(path: Path) -> str:
    return f"file:{path.resolve().as_posix()}?mode=ro"


def _quote_identifier(value: str) -> str:
    return '"' + value.replace('"', '""') + '"'


class FormatRouter:
    """Route one staged source into immutable, provenance-bearing members."""

    def __init__(
        self,
        *,
        max_expanded_bytes: int = DEFAULT_MAX_EXPANDED_BYTES,
        max_archive_depth: int = DEFAULT_MAX_ARCHIVE_DEPTH,
    ):
        self.max_expanded_bytes = int(max_expanded_bytes)
        self.max_archive_depth = int(max_archive_depth)
        self._expanded_bytes = 0

    def route(
        self,
        source_path: str | Path,
        *,
        source_label: str,
        source_digest: str,
        source_bytes: int,
        staging_dir: str | Path,
    ) -> FormatRoute:
        self._expanded_bytes = 0
        root = Path(source_path)
        kind = _format_kind(source_label)
        members = tuple(
            self._route_path(
                root,
                logical_path=source_label,
                kind=kind,
                source_digest=source_digest,
                source_bytes=source_bytes,
                staging_dir=Path(staging_dir),
                depth=0,
                container_chain=(),
                is_root=True,
                materialized_digest=source_digest,
                materialized_bytes=source_bytes,
            )
        )
        if not members:
            raise IngestError("empty_source", "source contains no readable members")
        if kind in {"zip", "tar", "gzip"}:
            return FormatRoute(
                source_format=kind,
                parser_profile="format-router-v1",
                encoding="mixed",
                delimiter="archive",
                members=members,
            )
        return FormatRoute(
            source_format=kind,
            parser_profile=_parser_profile(members[0].format),
            encoding=members[0].encoding,
            delimiter=members[0].delimiter,
            members=members,
        )

    def _route_path(
        self,
        path: Path,
        *,
        logical_path: str,
        kind: str,
        source_digest: str,
        source_bytes: int,
        staging_dir: Path,
        depth: int,
        container_chain: tuple[str, ...],
        is_root: bool,
        materialized_digest: str | None = None,
        materialized_bytes: int | None = None,
    ) -> Iterator[SourceMember]:
        if depth > self.max_archive_depth:
            raise IngestError("archive_depth_exceeded", "nested archive depth is too large")
        if kind == "zip":
            yield from self._route_zip(
                path,
                logical_path=logical_path,
                source_digest=source_digest,
                staging_dir=staging_dir,
                depth=depth,
                container_chain=container_chain + ("zip",),
                is_root=is_root,
            )
            return
        if kind == "tar":
            yield from self._route_tar(
                path,
                logical_path=logical_path,
                source_digest=source_digest,
                staging_dir=staging_dir,
                depth=depth,
                container_chain=container_chain + ("tar",),
                is_root=is_root,
            )
            return
        if kind == "gzip":
            yield from self._route_gzip(
                path,
                logical_path=logical_path,
                source_digest=source_digest,
                staging_dir=staging_dir,
                depth=depth,
                container_chain=container_chain + ("gzip",),
                is_root=is_root,
            )
            return
        if kind == "sqlite":
            yield from self._route_sqlite(
                path,
                logical_path=logical_path,
                source_digest=source_digest,
                container_chain=container_chain,
            )
            return

        digest = materialized_digest
        byte_length = materialized_bytes
        if digest is None or byte_length is None:
            digest, byte_length = self._file_digest(path)
        member_key = sha256_json(
            {
                "source_digest": source_digest,
                "logical_path": logical_path,
                "member_digest": digest,
            }
        )
        yield SourceMember(
            member_id=f"member-{member_key[:32]}",
            logical_path=logical_path,
            path=path,
            format=kind,
            parser_profile=_parser_profile(kind),
            encoding="auto",
            delimiter="auto",
            member_digest=digest,
            member_bytes=byte_length,
            container=">".join(container_chain) if container_chain else None,
        )

    def _route_zip(
        self,
        path: Path,
        *,
        logical_path: str,
        source_digest: str,
        staging_dir: Path,
        depth: int,
        container_chain: tuple[str, ...],
        is_root: bool,
    ) -> Iterator[SourceMember]:
        try:
            archive = zipfile.ZipFile(path)
        except (OSError, zipfile.BadZipFile) as exc:
            raise IngestError("invalid_zip", "ZIP container could not be opened") from exc
        names: set[str] = set()
        try:
            for info in archive.infolist():
                if info.is_dir():
                    continue
                name = _safe_member_name(info.filename)
                if name in names:
                    raise IngestError("duplicate_archive_member", f"duplicate member: {name}")
                names.add(name)
                mode = (info.external_attr >> 16) & 0xFFFF
                if stat.S_ISLNK(mode):
                    raise IngestError("unsafe_archive_member", f"symlink member: {name}")
                if info.file_size > self.max_expanded_bytes:
                    raise IngestError("archive_member_too_large", f"member is too large: {name}")
                child_logical = name if is_root else f"{logical_path}/{name}"
                target = self._member_target(staging_dir, child_logical)
                with archive.open(info, "r") as source:
                    digest, byte_length = self._materialize(source, target)
                yield from self._route_path(
                    target,
                    logical_path=child_logical,
                    kind=_format_kind(name),
                    source_digest=source_digest,
                    source_bytes=byte_length,
                    staging_dir=staging_dir,
                    depth=depth + 1,
                    container_chain=container_chain,
                    is_root=False,
                    materialized_digest=digest,
                    materialized_bytes=byte_length,
                )
        finally:
            archive.close()

    def _route_tar(
        self,
        path: Path,
        *,
        logical_path: str,
        source_digest: str,
        staging_dir: Path,
        depth: int,
        container_chain: tuple[str, ...],
        is_root: bool,
    ) -> Iterator[SourceMember]:
        try:
            archive = tarfile.open(path, mode="r:*")
        except (OSError, tarfile.TarError) as exc:
            raise IngestError("invalid_tar", "TAR container could not be opened") from exc
        names: set[str] = set()
        try:
            for info in archive:
                if info.isdir():
                    continue
                name = _safe_member_name(info.name)
                if name in names:
                    raise IngestError("duplicate_archive_member", f"duplicate member: {name}")
                names.add(name)
                if info.issym() or info.islnk() or not info.isfile():
                    raise IngestError("unsafe_archive_member", f"unsupported TAR member: {name}")
                if info.size > self.max_expanded_bytes:
                    raise IngestError("archive_member_too_large", f"member is too large: {name}")
                source = archive.extractfile(info)
                if source is None:
                    raise IngestError("invalid_tar", f"member could not be read: {name}")
                child_logical = name if is_root else f"{logical_path}/{name}"
                target = self._member_target(staging_dir, child_logical)
                try:
                    digest, byte_length = self._materialize(source, target)
                    yield from self._route_path(
                        target,
                        logical_path=child_logical,
                        kind=_format_kind(name),
                        source_digest=source_digest,
                        source_bytes=byte_length,
                        staging_dir=staging_dir,
                        depth=depth + 1,
                        container_chain=container_chain,
                        is_root=False,
                        materialized_digest=digest,
                        materialized_bytes=byte_length,
                    )
                finally:
                    source.close()
        finally:
            archive.close()

    def _route_gzip(
        self,
        path: Path,
        *,
        logical_path: str,
        source_digest: str,
        staging_dir: Path,
        depth: int,
        container_chain: tuple[str, ...],
        is_root: bool,
    ) -> Iterator[SourceMember]:
        base_name = Path(logical_path).name
        child_name = (
            base_name[:-3]
            if base_name.casefold().endswith(".gz")
            else base_name
        )
        child_logical = (
            child_name
            if is_root
            else f"{logical_path}/{child_name}"
        )
        target = self._member_target(staging_dir, child_logical)
        try:
            source = gzip.open(path, "rb")
        except OSError as exc:
            raise IngestError("invalid_gzip", "GZIP container could not be opened") from exc
        with source:
            digest, byte_length = self._materialize(source, target)
        yield from self._route_path(
            target,
            logical_path=child_logical,
            kind=_format_kind(child_logical),
            source_digest=source_digest,
            source_bytes=byte_length,
            staging_dir=staging_dir,
            depth=depth + 1,
            container_chain=container_chain,
            is_root=False,
            materialized_digest=digest,
            materialized_bytes=byte_length,
        )

    def _route_sqlite(
        self,
        path: Path,
        *,
        logical_path: str,
        source_digest: str,
        container_chain: tuple[str, ...],
    ) -> Iterator[SourceMember]:
        try:
            connection = sqlite3.connect(_readonly_uri(path), uri=True)
            rows = connection.execute(
                """
                SELECT name
                FROM sqlite_master
                WHERE type = 'table' AND name NOT LIKE 'sqlite_%'
                ORDER BY name
                """
            ).fetchall()
            for (table_name,) in rows:
                table_name = str(table_name)
                columns = [
                    str(row[1])
                    for row in connection.execute(
                        f"PRAGMA table_info({_quote_identifier(table_name)})"
                    ).fetchall()
                ]
                if not columns:
                    continue
                member_digest = sha256_json(
                    {
                        "source_digest": source_digest,
                        "table_name": table_name,
                        "columns": columns,
                    }
                )
                member_key = sha256_json(
                    {
                        "source_digest": source_digest,
                        "logical_path": table_name,
                        "member_digest": member_digest,
                    }
                )
                member_logical = (
                    table_name
                    if not container_chain
                    else f"{logical_path}/{table_name}"
                )
                yield SourceMember(
                    member_id=f"member-{member_key[:32]}",
                    logical_path=member_logical,
                    path=path,
                    format="sqlite-table",
                    parser_profile=_parser_profile("sqlite-table"),
                    encoding="binary",
                    delimiter=f"sqlite:{table_name}",
                    member_digest=member_digest,
                    member_bytes=None,
                    container=">".join(container_chain + ("sqlite",)),
                    table_name=table_name,
                )
        except (OSError, sqlite3.Error) as exc:
            raise IngestError("invalid_sqlite", "SQLite source could not be read") from exc
        finally:
            try:
                connection.close()
            except UnboundLocalError:
                pass

    def _member_target(self, staging_dir: Path, logical_path: str) -> Path:
        suffixes = Path(logical_path).suffixes
        suffix = "".join(suffixes[-2:]) if suffixes[-2:] in [[".tar", ".gz"]] else (suffixes[-1] if suffixes else ".bin")
        target = staging_dir / "router-members" / f"{sha256_json(logical_path)[:32]}{suffix}"
        target.parent.mkdir(parents=True, exist_ok=True)
        return target

    def _materialize(self, source: BinaryIO, target: Path) -> tuple[str, int]:
        digest = hashlib.sha256()
        total = 0
        try:
            with target.open("wb") as handle:
                while True:
                    chunk = source.read(1024 * 1024)
                    if not chunk:
                        break
                    if not isinstance(chunk, bytes):
                        raise IngestError("invalid_archive", "archive member stream returned non-bytes")
                    total += len(chunk)
                    self._expanded_bytes += len(chunk)
                    if (
                        total > self.max_expanded_bytes
                        or self._expanded_bytes > self.max_expanded_bytes
                    ):
                        raise IngestError("archive_member_too_large", "expanded archive data exceeds the limit")
                    write_all(handle, chunk)
                    digest.update(chunk)
                handle.flush()
        except Exception:
            target.unlink(missing_ok=True)
            raise
        return digest.hexdigest(), total

    @staticmethod
    def _file_digest(path: Path) -> tuple[str, int]:
        digest = hashlib.sha256()
        total = 0
        with path.open("rb") as handle:
            while chunk := handle.read(1024 * 1024):
                total += len(chunk)
                digest.update(chunk)
        return digest.hexdigest(), total


class _JsonStream:
    def __init__(self, handle: Any):
        self.handle = handle
        self.decoder = json.JSONDecoder(object_pairs_hook=_preserve_json_pairs)
        self.buffer = ""
        self.eof = False

    def _fill(self) -> None:
        if self.eof:
            return
        chunk = self.handle.read(_JSON_CHUNK_CHARS)
        if chunk == "":
            self.eof = True
            return
        self.buffer += chunk

    def _skip_whitespace(self) -> None:
        while True:
            index = 0
            while index < len(self.buffer) and self.buffer[index].isspace():
                index += 1
            if index:
                self.buffer = self.buffer[index:]
            if self.buffer or self.eof:
                return
            self._fill()

    def peek(self) -> str | None:
        self._skip_whitespace()
        if not self.buffer and not self.eof:
            self._fill()
            self._skip_whitespace()
        return self.buffer[0] if self.buffer else None

    def take(self, expected: str) -> None:
        if self.peek() != expected:
            raise IngestError("invalid_json", f"expected {expected!r} in JSON source")
        self.buffer = self.buffer[1:]

    def value(self) -> tuple[Any, int]:
        self._skip_whitespace()
        while True:
            try:
                value, end = self.decoder.raw_decode(self.buffer)
            except json.JSONDecodeError as exc:
                if self.eof:
                    raise IngestError("invalid_json", f"JSON parsing failed: {exc.msg}") from exc
                self._fill()
                continue
            self.buffer = self.buffer[end:]
            return value, end


def iter_json_objects(
    path: str | Path,
    *,
    encoding: str,
    max_record_bytes: int,
) -> Iterator[dict[str, Any]]:
    try:
        with Path(path).open("r", encoding=encoding, newline="") as handle:
            stream = _JsonStream(handle)
            first = stream.peek()
            if first == "[":
                stream.take("[")
                if stream.peek() == "]":
                    stream.take("]")
                else:
                    while True:
                        value, size = stream.value()
                        if size > max_record_bytes:
                            raise IngestError("record_too_large", "JSON record exceeds the configured byte limit")
                        if not isinstance(value, dict):
                            raise IngestError("invalid_json_schema", "JSON array entries must be objects")
                        yield value
                        separator = stream.peek()
                        if separator == ",":
                            stream.take(",")
                            continue
                        if separator == "]":
                            stream.take("]")
                            break
                        raise IngestError("invalid_json", "JSON array separator is invalid")
            elif first == "{":
                value, size = stream.value()
                if size > max_record_bytes:
                    raise IngestError("record_too_large", "JSON record exceeds the configured byte limit")
                if not isinstance(value, dict):
                    raise IngestError("invalid_json_schema", "JSON root must be an object or array")
                yield value
            else:
                raise IngestError("invalid_json_schema", "JSON root must be an object or array")
            if stream.peek() is not None:
                raise IngestError("invalid_json", "trailing data after JSON document")
    except UnicodeDecodeError as exc:
        raise IngestError("invalid_encoding", "JSON source contains invalid encoded bytes") from exc


def iter_jsonl_objects(
    path: str | Path,
    *,
    encoding: str,
    max_record_bytes: int,
) -> Iterator[dict[str, Any]]:
    try:
        with Path(path).open("r", encoding=encoding, newline="") as handle:
            for line_number, line in enumerate(handle, start=1):
                if not line.strip():
                    continue
                if len(line.encode(encoding, errors="replace")) > max_record_bytes:
                    raise IngestError("record_too_large", f"JSONL record {line_number} is too large")
                try:
                    value = json.loads(
                        line,
                        object_pairs_hook=_preserve_json_pairs,
                    )
                except json.JSONDecodeError as exc:
                    raise IngestError(
                        "invalid_jsonl",
                        f"JSONL record {line_number} is invalid",
                    ) from exc
                if not isinstance(value, dict):
                    raise IngestError(
                        "invalid_json_schema",
                        f"JSONL record {line_number} must be an object",
                    )
                yield value
    except UnicodeDecodeError as exc:
        raise IngestError("invalid_encoding", "JSONL source contains invalid encoded bytes") from exc


def sqlite_table_columns(path: str | Path, table_name: str) -> tuple[str, ...]:
    try:
        connection = sqlite3.connect(_readonly_uri(Path(path)), uri=True)
        rows = connection.execute(
            f"PRAGMA table_info({_quote_identifier(table_name)})"
        ).fetchall()
        return tuple(str(row[1]) for row in rows)
    except (OSError, sqlite3.Error) as exc:
        raise IngestError(
            "invalid_sqlite",
            f"SQLite table could not be inspected: {table_name}",
        ) from exc
    finally:
        try:
            connection.close()
        except UnboundLocalError:
            pass


def iter_sqlite_table_rows(
    path: str | Path,
    table_name: str,
    *,
    batch_size: int = 1000,
) -> Iterator[dict[str, Any]]:
    try:
        connection = sqlite3.connect(_readonly_uri(Path(path)), uri=True)
        connection.row_factory = sqlite3.Row
        cursor = connection.execute(
            f"SELECT * FROM {_quote_identifier(table_name)}"
        )
        columns = tuple(str(item) for item in cursor.description or ())
        while True:
            batch = cursor.fetchmany(batch_size)
            if not batch:
                break
            for row in batch:
                yield {
                    column: row[index]
                    for index, column in enumerate(columns)
                }
    except (OSError, sqlite3.Error) as exc:
        raise IngestError(
            "invalid_sqlite",
            f"SQLite table could not be streamed: {table_name}",
        ) from exc
    finally:
        try:
            connection.close()
        except UnboundLocalError:
            pass
