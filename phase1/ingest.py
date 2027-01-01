from __future__ import annotations

import csv
import codecs
import hashlib
import io
import os
import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, time
from pathlib import Path
from typing import Any, BinaryIO, Iterator

from phase0.contract import Record
from phase0.contract import FieldValue, Presence
from phase0.planner import normalize_text

from .errors import IngestError
from .formats import (
    JSON_NULL,
    FormatRoute,
    FormatRouter,
    SourceMember,
    iter_json_objects,
    iter_jsonl_objects,
    json_cell,
    iter_sqlite_table_rows,
    sqlite_table_columns,
)
from .ids import new_id, sha256_json
from .io import write_all
from .lcr import LCRWriter, payload_format_for_path
from .payload_codec import (
    ShadowWriteConfig,
    shadow_context,
    shadow_write_and_compare,
)
from .schema import SchemaDescriptor, make_field_value_json
from .schema_payload import (
    SchemaShadowWriteConfig,
    schema_payload_shadow_context,
    schema_payload_shadow_write_and_compare,
)
from .sql_dump import (
    SQL_PARSER_PROFILE,
    SqlDumpInfo,
    inspect_sql_dump,
    iter_sql_rows,
)


DEFAULT_MAX_FIELD_BYTES = 16 * 1024 * 1024
DEFAULT_MAX_RECORD_BYTES = 64 * 1024 * 1024


def _canonical_encoding_name(value: str) -> str:
    normalized = value.strip().lower().replace("_", "-")
    aliases = {
        "utf8": "utf-8",
        "utf-8-sig": "utf-8-sig",
        "utf16": "utf-16",
        "utf-16le": "utf-16-le",
        "utf16le": "utf-16-le",
        "utf-16be": "utf-16-be",
        "utf16be": "utf-16-be",
        "utf32": "utf-32",
        "utf-32le": "utf-32-le",
        "utf32le": "utf-32-le",
        "utf-32be": "utf-32-be",
        "utf32be": "utf-32-be",
        "windows-1251": "cp1251",
        "win-1251": "cp1251",
        "x-cp1251": "cp1251",
        "1251": "cp1251",
    }
    return aliases.get(normalized, normalized)


def _legacy_text_score(value: str) -> tuple[int, int, int, int]:
    """Score a strict legacy decode without accepting a blind guess."""

    cyrillic = sum(
        1
        for char in value
        if "\u0400" <= char <= "\u052f"
    )
    letters = sum(1 for char in value if char.isalpha())
    controls = sum(
        1
        for char in value
        if ord(char) < 32 and char not in "\r\n\t"
    )
    common_russian = sum(
        value.casefold().count(char)
        for char in "оеаинтсрвлкмдпуя"
    )
    return cyrillic, common_russian, letters, -controls


@dataclass(frozen=True, slots=True)
class StagedImport:
    import_id: str
    source_id: str
    source_label: str
    source_digest: str
    source_bytes: int
    schema: SchemaDescriptor
    payload_path: Path
    records_count: int
    rejected_count: int
    source_format: str
    parser_profile: str
    members: tuple[dict[str, Any], ...]
    payload_format: str = "lcr2-blocked-zlib"
    payload_shadow_report: dict[str, Any] | None = None
    schema_payload_shadow_report: dict[str, Any] | None = None


@dataclass(frozen=True, slots=True)
class ParsedRow:
    values: dict[str, str | None | object]
    member: SourceMember
    member_row_ordinal: int
    provenance: dict[str, Any]
    rejected: bool = False


@dataclass(frozen=True, slots=True)
class MemberParseInfo:
    headers: tuple[str, ...]
    encoding: str
    delimiter: str
    parser_profile: str
    member_schema_fp: str
    sql_info: SqlDumpInfo | None = None


def stage_source(
    source: BinaryIO,
    directory: str | Path,
    *,
    max_bytes: int | None = None,
) -> tuple[Path, str, int]:
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"source-{new_id('stage')}.bin"
    digest = hashlib.sha256()
    total = 0
    with target.open("wb") as handle:
        while True:
            chunk = source.read(1024 * 1024)
            if not chunk:
                break
            if not isinstance(chunk, bytes):
                raise IngestError("invalid_source", "source stream must return bytes")
            total += len(chunk)
            if max_bytes is not None and total > max_bytes:
                raise IngestError("source_too_large", "source exceeds the configured byte limit")
            write_all(handle, chunk)
            digest.update(chunk)
        handle.flush()
        os.fsync(handle.fileno())
    return target, digest.hexdigest(), total


def encoding_for_path(path: str | Path, explicit: str | None = None) -> str:
    if explicit:
        return explicit
    with Path(path).open("rb") as handle:
        sample = handle.read(256 * 1024)
    if sample.startswith(b"\xff\xfe\x00\x00") or sample.startswith(b"\x00\x00\xfe\xff"):
        return "utf-32"
    if sample.startswith(b"\xff\xfe") or sample.startswith(b"\xfe\xff"):
        return "utf-16"
    if sample.startswith(b"\xef\xbb\xbf"):
        return "utf-8-sig"

    try:
        sample.decode("utf-8")
    except UnicodeDecodeError:
        pass
    else:
        return "utf-8"

    # A CSV exported by older Russian Windows tools is commonly CP1251
    # without a BOM. Prefer the declared detector when available, then use
    # an optional detector and deterministic legacy-codec probes.
    detector_encoding: str | None = None
    try:
        from chardet import detect

        detected = detect(sample)
        if (
            detected.get("encoding")
            and float(detected.get("confidence") or 0.0) >= 0.75
        ):
            detector_encoding = _canonical_encoding_name(
                str(detected["encoding"])
            )
    except (ImportError, UnicodeError, LookupError):
        pass

    try:
        from charset_normalizer import from_bytes

        matches = from_bytes(sample)
        coherent = [
            item
            for item in matches
            if item.encoding
            and float(getattr(item, "percent_coherence", 0.0)) >= 10.0
        ]
        if coherent:
            return _canonical_encoding_name(str(coherent[0].encoding))
    except (ImportError, UnicodeError, LookupError):
        pass

    legacy_candidates: list[tuple[tuple[int, int, int, int], str]] = []
    for candidate in ("cp1251", "koi8-r", "cp866", "cp1252", "latin-1"):
        try:
            decoded = sample.decode(candidate)
        except UnicodeDecodeError:
            continue
        score = _legacy_text_score(decoded)
        if score[0] >= 4 and score[0] * 4 >= max(score[2], 1):
            legacy_candidates.append((score, candidate))

    if legacy_candidates:
        return max(legacy_candidates, key=lambda item: item[0])[1]

    # A detector-only answer is not enough for an ambiguous short sample:
    # accepting it would turn a wrong code page into apparently valid data.
    # Keep it only as diagnostic context in the typed failure.
    raise IngestError(
        "ambiguous_encoding",
        "source encoding could not be determined safely"
        + (
            f" (detector suggested {detector_encoding})"
            if detector_encoding
            else ""
        )
        + "; specify it explicitly",
    )


def detect_delimiter(path: str | Path, encoding: str) -> str:
    with Path(path).open("rb") as handle:
        sample_bytes = handle.read(64 * 1024)
    try:
        decoder = codecs.getincrementaldecoder(encoding)(errors="strict")
        sample = decoder.decode(sample_bytes, final=False)
    except UnicodeDecodeError as exc:
        raise IngestError("invalid_encoding", "source is not valid under the selected encoding") from exc

    candidates = [",", "\t", ";", "|"]
    try:
        dialect = csv.Sniffer().sniff(sample, delimiters="," + "\t;|")
        if dialect.delimiter in candidates:
            return dialect.delimiter
    except csv.Error:
        pass

    counts = {candidate: sample.count(candidate) for candidate in candidates}
    best = max(candidates, key=lambda item: counts[item])
    if counts[best] == 0:
        if "\n" in sample or "\r" in sample:
            return ","
        raise IngestError("delimiter_not_found", "could not determine a CSV/TSV delimiter")
    return best


def _iter_rows(
    path: str | Path,
    *,
    encoding: str,
    delimiter: str,
    max_field_bytes: int,
    max_record_bytes: int,
) -> Iterator[list[str]]:
    csv.field_size_limit(max_field_bytes)
    try:
        with Path(path).open("r", encoding=encoding, newline="") as handle:
            reader = csv.reader(
                handle,
                delimiter=delimiter,
                quotechar='"',
                doublequote=True,
                strict=True,
            )
            for row in reader:
                if not row:
                    continue
                # Avoid re-encoding every ordinary cell just to prove a
                # generous record-size limit.  The conservative multiplier
                # keeps this fail-closed: exact encoding is only needed when
                # the character-count upper bound is near the limit.
                character_count = sum(map(len, row))
                normalized_encoding = encoding.casefold().replace("_", "-")
                max_bytes_per_character = (
                    4
                    if (
                        normalized_encoding.startswith("utf-")
                        or normalized_encoding.startswith("utf16")
                        or normalized_encoding.startswith("utf32")
                    )
                    else 4
                    if normalized_encoding not in {"ascii", "cp1251", "latin-1"}
                    else 1
                )
                if character_count * max_bytes_per_character > max_record_bytes:
                    approximate_bytes = sum(
                        len(cell.encode(encoding, errors="replace"))
                        for cell in row
                    )
                    if approximate_bytes > max_record_bytes:
                        raise IngestError(
                            "record_too_large",
                            "CSV record exceeds the configured byte limit",
                        )
                yield row
    except csv.Error as exc:
        raise IngestError("invalid_csv", f"CSV parsing failed: {exc}") from exc
    except UnicodeDecodeError as exc:
        raise IngestError("invalid_encoding", "source contains invalid encoded bytes") from exc


def _spreadsheet_cell(value: Any) -> str | None:
    """Render a spreadsheet cell deterministically without inventing digits."""

    if value is None:
        return None
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, datetime):
        if value.time() == time(0, 0):
            return value.strftime("%d.%m.%Y")
        return value.isoformat(sep=" ", timespec="seconds")
    if isinstance(value, date):
        return value.strftime("%d.%m.%Y")
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if value.is_integer() and abs(value) < 2**53:
            return str(int(value))
        return repr(value)
    return str(value)


def _xlsx_sheet_rows(path: Path) -> Iterator[tuple[int, list[Any]]]:
    try:
        import openpyxl
    except ImportError as exc:
        raise IngestError("missing_dependency", "openpyxl is required for .xlsx") from exc
    handle = Path(path).open("rb")
    try:
        try:
            workbook = openpyxl.load_workbook(handle, read_only=True, data_only=True)
        except Exception as exc:
            raise IngestError("invalid_xlsx", f"could not open XLSX: {exc}") from exc
        try:
            for sheet_index, sheet in enumerate(workbook.worksheets):
                for row in sheet.iter_rows(values_only=True):
                    yield sheet_index, list(row)
        finally:
            workbook.close()
    finally:
        handle.close()


def _xls_sheet_rows(path: Path) -> Iterator[tuple[int, list[Any]]]:
    try:
        import xlrd
    except ImportError as exc:
        raise IngestError("missing_dependency", "xlrd is required for .xls") from exc
    try:
        workbook = xlrd.open_workbook(str(path), on_demand=True)
    except Exception as exc:
        raise IngestError("invalid_xls", f"could not open XLS: {exc}") from exc
    try:
        for sheet_index in range(workbook.nsheets):
            sheet = workbook.sheet_by_index(sheet_index)
            for row_index in range(sheet.nrows):
                yield sheet_index, list(sheet.row_values(row_index))
            workbook.unload_sheet(sheet_index)
    finally:
        workbook.release_resources()


def _iter_spreadsheet(
    source_path: Path,
    *,
    sheet_rows: Any,
) -> tuple[list[str], Iterator[list[str | None]]]:
    """Union headers across sheets; rows align to the union, missing stays missing."""

    headers: list[str] = []
    header_position: dict[str, int] = {}
    sheet_headers: dict[int, list[str | None]] = {}

    for sheet_index, row in sheet_rows(source_path):
        if sheet_index in sheet_headers:
            continue
        normalized: list[str] = []
        had_named_header = False
        for cell_index, cell in enumerate(row):
            name = _spreadsheet_cell(cell)
            name = name.strip() if name is not None else ""
            if not name or name.casefold() in ("nan", "none", "null"):
                # Excel permits a populated column with no header. Dropping
                # that position silently loses source data, so give it a
                # deterministic field name tied to its original column.
                name = f"Колонка {cell_index + 1}"
            else:
                had_named_header = True
            normalized.append(name)
        if normalized and had_named_header:
            normalized = _dedupe_headers(normalized)
            for name in normalized:
                if name not in header_position:
                    header_position[name] = len(headers)
                    headers.append(name)
            sheet_headers[sheet_index] = normalized

    if not headers:
        raise IngestError("empty_source", "spreadsheet contains no header row")

    def rows() -> Iterator[list[str | None]]:
        header_seen: set[int] = set()
        for sheet_index, row in sheet_rows(source_path):
            mapping = sheet_headers.get(sheet_index)
            if mapping is None:
                continue
            if not any(v is not None for v in row):
                continue
            if sheet_index not in header_seen:
                header_seen.add(sheet_index)
                continue
            out: list[str | None] = [None] * len(headers)
            any_value = False
            for cell_index, cell in enumerate(row):
                if cell_index >= len(mapping):
                    break
                name = mapping[cell_index]
                value = _spreadsheet_cell(cell)
                if value is not None and value != "":
                    any_value = True
                out[header_position[name]] = value
            if any_value:
                yield out

    return headers, rows()


def _header_key(value: str) -> str:
    return normalize_text(str(value))


def _dedupe_headers(names: Iterator[str] | list[str] | tuple[str, ...]) -> list[str]:
    """Rename duplicate headers deterministically: ?, ? #2, ? #3…

    Real-world bases repeat the same header (often '?'). Rejecting the whole
    import for that is worse than keeping both columns under stable names;
    field values and row identity are unchanged.
    """

    seen: dict[str, int] = {}
    result: list[str] = []
    for name in names:
        key = _header_key(name)
        count = seen.get(key, 0) + 1
        seen[key] = count
        result.append(name if count == 1 else f"{name} #{count}")
    return result


def _validated_headers(values: Iterator[str] | list[str] | tuple[str, ...]) -> tuple[str, ...]:
    headers = tuple(str(value).strip() for value in values)
    if not headers:
        raise IngestError("empty_source", "source contains no header fields")
    # Real-world exports (including huge ones) ship unnamed columns: "", "?",
    # whitespace. Rejecting the whole import is worse than assigning stable
    # synthetic names; row identity and values are untouched.
    named = [name if name else f"Колонка {index}" for index, name in enumerate(headers, 1)]
    return tuple(_dedupe_headers(named))


def _member_schema_fp(
    headers: tuple[str, ...],
    *,
    parser_profile: str,
    encoding: str,
    delimiter: str,
) -> str:
    return f"member-schema-{sha256_json({'headers': headers, 'parser_profile': parser_profile, 'encoding': encoding, 'delimiter': delimiter})[:32]}"


def _inspect_member(
    member: SourceMember,
    *,
    encoding: str | None,
    delimiter: str | None,
    max_field_bytes: int,
    max_record_bytes: int,
) -> MemberParseInfo:
    if member.format == "csv":
        encoding_value = encoding_for_path(member.path, encoding)
        delimiter_value = delimiter or detect_delimiter(member.path, encoding_value)
        rows = _iter_rows(
            member.path,
            encoding=encoding_value,
            delimiter=delimiter_value,
            max_field_bytes=max_field_bytes,
            max_record_bytes=max_record_bytes,
        )
        try:
            headers = _validated_headers(next(rows))
        except StopIteration as exc:
            raise IngestError("empty_source", f"member is missing a header: {member.logical_path}") from exc
        parser_profile = "csv-rfc4180-v1"
    elif member.format == "xlsx":
        headers, _ = _iter_spreadsheet(member.path, sheet_rows=_xlsx_sheet_rows)
        headers = list(_validated_headers(iter(headers)))
        encoding_value = "binary"
        delimiter_value = "xlsx"
        parser_profile = "xlsx-openpyxl-v1"
    elif member.format == "xls":
        headers, _ = _iter_spreadsheet(member.path, sheet_rows=_xls_sheet_rows)
        headers = list(_validated_headers(iter(headers)))
        encoding_value = "binary"
        delimiter_value = "xls"
        parser_profile = "xls-xlrd-v1"
    elif member.format == "json":
        encoding_value = encoding_for_path(member.path, encoding)
        headers_set: dict[str, str] = {}
        for value in iter_json_objects(
            member.path,
            encoding=encoding_value,
            max_record_bytes=max_record_bytes,
        ):
            for key in value:
                key_text = str(key)
                headers_set.setdefault(key_text, key_text)
        headers = list(_validated_headers(iter(headers_set.values())))
        delimiter_value = "json"
        parser_profile = "json-array-v1"
    elif member.format == "jsonl":
        encoding_value = encoding_for_path(member.path, encoding)
        headers_set = {}
        for value in iter_jsonl_objects(
            member.path,
            encoding=encoding_value,
            max_record_bytes=max_record_bytes,
        ):
            for key in value:
                key_text = str(key)
                headers_set.setdefault(key_text, key_text)
        headers = list(_validated_headers(iter(headers_set.values())))
        delimiter_value = "jsonl"
        parser_profile = "jsonl-object-v1"
    elif member.format == "sqlite-table":
        headers = list(_validated_headers(iter(sqlite_table_columns(member.path, member.table_name or ""))))
        encoding_value = "binary"
        delimiter_value = member.delimiter
        parser_profile = "sqlite-readonly-v1"
    elif member.format == "sql":
        encoding_value = encoding_for_path(member.path, encoding)
        sql_info = inspect_sql_dump(
            member.path,
            encoding=encoding_value,
            max_statement_bytes=max_record_bytes * 4,
        )
        headers = list(_validated_headers(iter(sql_info.headers)))
        delimiter_value = "sql"
        parser_profile = SQL_PARSER_PROFILE
    else:
        raise IngestError("unsupported_format", f"unsupported member format: {member.format}")
    header_tuple = tuple(headers)
    return MemberParseInfo(
        headers=header_tuple,
        encoding=encoding_value,
        delimiter=delimiter_value,
        parser_profile=parser_profile,
        member_schema_fp=_member_schema_fp(
            header_tuple,
            parser_profile=parser_profile,
            encoding=encoding_value,
            delimiter=delimiter_value,
        ),
        sql_info=sql_info if member.format == "sql" else None,
    )


def _member_provenance(member: SourceMember, info: MemberParseInfo, row_ordinal: int) -> dict[str, Any]:
    return {
        "source_member_id": member.member_id,
        "source_member_path": member.logical_path,
        "source_member_digest": member.member_digest,
        "source_member_bytes": member.member_bytes,
        "source_member_format": member.format,
        "source_member_parser_profile": info.parser_profile,
        "source_member_encoding": info.encoding,
        "source_member_delimiter": info.delimiter,
        "source_member_schema_fp": info.member_schema_fp,
        "member_row_ordinal": row_ordinal,
    }


def _iter_member_rows(
    member: SourceMember,
    info: MemberParseInfo,
    *,
    header_mapping: dict[str, str],
    encoding: str | None,
    delimiter: str | None,
    max_field_bytes: int,
    max_record_bytes: int,
) -> Iterator[ParsedRow]:
    def mapped(values: dict[str, str | None | object], row_ordinal: int, *, rejected: bool = False) -> ParsedRow:
        json_keys = info.parser_profile in {"json-array-v1", "jsonl-object-v1"}
        output: dict[str, str | None | object] = {}
        used_headers: set[str] = set()
        for key, value in values.items():
            lookup = key if json_keys else _header_key(key)
            target = header_mapping.get(lookup)
            if target is None and json_keys:
                candidates = [
                    header
                    for header in info.headers
                    if (
                        header == key
                        or (
                            header.startswith(f"{key} #")
                            and header not in used_headers
                        )
                    )
                ]
                target = next(
                    (header for header in candidates if header not in used_headers),
                    None,
                )
            if target is not None:
                output[target] = value
                used_headers.add(target)
        return ParsedRow(
            values=output,
            member=member,
            member_row_ordinal=row_ordinal,
            provenance=_member_provenance(member, info, row_ordinal),
            rejected=rejected,
        )

    if member.format == "csv":
        rows = _iter_rows(
            member.path,
            encoding=info.encoding,
            delimiter=info.delimiter,
            max_field_bytes=max_field_bytes,
            max_record_bytes=max_record_bytes,
        )
        next(rows, None)
        for row_ordinal, row in enumerate(rows):
            if len(row) > len(info.headers):
                yield mapped({}, row_ordinal, rejected=True)
                continue
            yield mapped(
                {
                    info.headers[index]: value
                    for index, value in enumerate(row)
                },
                row_ordinal,
            )
        return
    if member.format in {"xlsx", "xls"}:
        sheet_rows = _xlsx_sheet_rows if member.format == "xlsx" else _xls_sheet_rows
        _, rows = _iter_spreadsheet(member.path, sheet_rows=sheet_rows)
        for row_ordinal, row in enumerate(rows):
            yield mapped(
                {
                    info.headers[index]: value
                    for index, value in enumerate(row)
                    if index < len(info.headers)
                },
                row_ordinal,
            )
        return
    if member.format == "json":
        objects = iter_json_objects(
            member.path,
            encoding=info.encoding,
            max_record_bytes=max_record_bytes,
        )
    elif member.format == "jsonl":
        objects = iter_jsonl_objects(
            member.path,
            encoding=info.encoding,
            max_record_bytes=max_record_bytes,
        )
    elif member.format == "sqlite-table":
        objects = iter_sqlite_table_rows(member.path, member.table_name or "")
    elif member.format == "sql":
        if info.sql_info is None:
            raise IngestError("invalid_sql", "SQL member schema was not inspected")
        for sql_row in iter_sql_rows(
            member.path,
            info=info.sql_info,
            max_record_bytes=max_record_bytes,
            max_statement_bytes=max_record_bytes * 4,
        ):
            if sql_row.rejected:
                yield mapped({}, sql_row.row_ordinal, rejected=True)
                continue
            yield mapped(
                {
                    column: value
                    for column, value in zip(sql_row.columns, sql_row.values)
                },
                sql_row.row_ordinal,
            )
        return
    else:
        raise IngestError("unsupported_format", f"unsupported member format: {member.format}")
    for row_ordinal, value in enumerate(objects):
        yield mapped(
            {
                str(key): json_cell(cell)
                for key, cell in value.items()
            },
            row_ordinal,
        )


def _write_payload(
    schema: SchemaDescriptor,
    rows: Iterator[ParsedRow],
    *,
    import_id: str,
    payload_path: Path,
    payload_codec: str = "zlib",
    payload_block_target: int = 1 << 20,
) -> tuple[
    int,
    int,
    dict[str, Any] | None,
    dict[str, Any] | None,
]:
    payload_path.parent.mkdir(parents=True, exist_ok=True)
    records_count = 0
    rejected_count = 0
    shadow_config = ShadowWriteConfig.from_environment()
    shadow_path = payload_path.with_suffix(".lcr3")
    shadow_report: dict[str, Any] | None = None
    schema_shadow_config = SchemaShadowWriteConfig.from_environment()
    schema_shadow_path = payload_path.with_suffix(".lcr4")
    schema_shadow_report: dict[str, Any] | None = None
    shadow_manifest = {
        "normalizer_version": "phase0-planner-v1",
        "schema_fps": [schema.schema_fp],
    }
    with LCRWriter(
        payload_path,
        compression=payload_codec,
        block_target=payload_block_target,
    ) as writer:
        shadow_writer_context = shadow_context(
            shadow_path,
            schema=schema,
            manifest=shadow_manifest,
            config=shadow_config,
        )
        with shadow_writer_context as shadow_writer:
            schema_shadow_writer_context = schema_payload_shadow_context(
                schema_shadow_path,
                schema=schema,
                manifest=shadow_manifest,
                config=schema_shadow_config,
            )
            with schema_shadow_writer_context as schema_shadow_writer:
                for parsed in rows:
                    if parsed.rejected:
                        rejected_count += 1
                        continue
                    fields = {}
                    for index, field in enumerate(schema.view.fields):
                        raw = parsed.values.get(field.name)
                        if raw is JSON_NULL:
                            field_value = {"presence": Presence.NULL.value}
                        elif raw is None:
                            field_value = make_field_value_json(None, field)
                        else:
                            source_format = parsed.provenance.get("source_member_format")
                            field_value = make_field_value_json(
                                raw if isinstance(raw, str) else str(raw),
                                field,
                                backslash_n_is_null=source_format
                                not in {"json", "jsonl", "sqlite-table", "sql"},
                            )
                        fields[field.name] = field_value
                    canonical_record_id = f"record-{sha256_json({'schema_fp': schema.schema_fp, 'fields': fields})[:32]}"
                    record = {
                        "occurrence_id": f"occ-{import_id}-{records_count}",
                        "canonical_record_id": canonical_record_id,
                        "import_id": import_id,
                        "row_ordinal": records_count,
                        "schema_fp": schema.schema_fp,
                        "fields": fields,
                        "provenance": parsed.provenance,
                    }
                    writer.append(record)
                    if shadow_writer is not None:
                        shadow_writer.append(record)
                    if schema_shadow_writer is not None:
                        schema_shadow_writer.append(record)
                    records_count += 1
    if records_count == 0:
        payload_path.unlink(missing_ok=True)
        shadow_path.unlink(missing_ok=True)
        schema_shadow_path.unlink(missing_ok=True)
        raise IngestError("empty_source", "source contains no accepted data rows")
    if shadow_config.enabled:
        try:
            if shadow_config.differential_check:
                shadow_report = shadow_write_and_compare(
                    payload_path,
                    shadow_path,
                )
            else:
                shadow_report = {
                    "status": "NOT_RUN",
                    "format_id": "lcr3-shadow-zlib-v1",
                    "rows": records_count,
                    "reason": "differential_check_disabled",
                }
            shadow_report["artifact_retained"] = shadow_config.retain_artifact
        finally:
            if not shadow_config.retain_artifact:
                shadow_path.unlink(missing_ok=True)
    if schema_shadow_config.enabled:
        try:
            if schema_shadow_config.differential_check:
                schema_shadow_report = schema_payload_shadow_write_and_compare(
                    payload_path,
                    schema_shadow_path,
                )
            else:
                schema_shadow_report = {
                    "status": "NOT_RUN",
                    "format_id": "lcr4-schema-aware-zlib-v1",
                    "rows": records_count,
                    "reason": "differential_check_disabled",
                }
            schema_shadow_report["artifact_retained"] = (
                schema_shadow_config.retain_artifact
            )
        finally:
            if not schema_shadow_config.retain_artifact:
                schema_shadow_path.unlink(missing_ok=True)
    return records_count, rejected_count, shadow_report, schema_shadow_report


def build_staged_import(
    source_path: str | Path,
    *,
    source_digest: str,
    source_bytes: int,
    source_label: str,
    import_id: str,
    staging_dir: str | Path,
    encoding: str | None = None,
    delimiter: str | None = None,
    payload_codec: str = "zlib",
    payload_block_target: int = 1 << 20,
    max_field_bytes: int = DEFAULT_MAX_FIELD_BYTES,
    max_record_bytes: int = DEFAULT_MAX_RECORD_BYTES,
) -> StagedImport:
    source_path = Path(source_path)
    payload_path = Path(staging_dir) / f"import-{import_id}.lcr"
    route = FormatRouter().route(
        source_path,
        source_label=source_label,
        source_digest=source_digest,
        source_bytes=source_bytes,
        staging_dir=staging_dir,
    )
    infos = [
        _inspect_member(
            member,
            encoding=encoding,
            delimiter=delimiter,
            max_field_bytes=max_field_bytes,
            max_record_bytes=max_record_bytes,
        )
        for member in route.members
    ]
    headers: list[str] = []
    header_positions: dict[str, str] = {}
    for info in infos:
        for header in info.headers:
            key = (
                header
                if info.parser_profile in {"json-array-v1", "jsonl-object-v1"}
                else _header_key(header)
            )
            if key not in header_positions:
                header_positions[key] = header
                headers.append(header)
    if not headers:
        raise IngestError("empty_source", "source contains no header row")

    if len(route.members) == 1:
        parser_profile = infos[0].parser_profile
        encoding_value = infos[0].encoding
        delimiter_value = infos[0].delimiter
    else:
        parser_profile = route.parser_profile
        encoding_value = route.encoding
        delimiter_value = route.delimiter
    schema = SchemaDescriptor.from_headers(
        headers,
        parser_profile=parser_profile,
        encoding=encoding_value,
        delimiter=delimiter_value,
    )
    member_descriptors: list[dict[str, Any]] = []

    def rows() -> Iterator[ParsedRow]:
        for member, info in zip(route.members, infos):
            member_descriptors.append(
                {
                    **member.to_json(schema_fp=info.member_schema_fp),
                    "parser_profile": info.parser_profile,
                    "encoding": info.encoding,
                    "delimiter": info.delimiter,
                }
            )
            yield from _iter_member_rows(
                member,
                info,
                header_mapping=header_positions,
                encoding=encoding,
                delimiter=delimiter,
                max_field_bytes=max_field_bytes,
                max_record_bytes=max_record_bytes,
            )

    (
        records_count,
        rejected_count,
        payload_shadow_report,
        schema_payload_shadow_report,
    ) = _write_payload(
        schema,
        rows(),
        import_id=import_id,
        payload_path=payload_path,
        payload_codec=payload_codec,
        payload_block_target=payload_block_target,
    )
    return StagedImport(
        import_id=import_id,
        source_id=f"source-{source_digest[:32]}",
        source_label=source_label,
        source_digest=source_digest,
        source_bytes=source_bytes,
        schema=schema,
        payload_path=payload_path,
        records_count=records_count,
        rejected_count=rejected_count,
        source_format=route.source_format,
        parser_profile=parser_profile,
        members=tuple(member_descriptors),
        payload_format=payload_format_for_path(payload_path),
        payload_shadow_report=payload_shadow_report,
        schema_payload_shadow_report=schema_payload_shadow_report,
    )
