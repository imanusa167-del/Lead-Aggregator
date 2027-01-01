from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Iterator, TextIO

from phase0.planner import normalize_text

from .errors import IngestError
from .formats import JSON_NULL


SQL_PARSER_PROFILE = "mysql-insert-dump-v1"
DEFAULT_MAX_SQL_STATEMENT_BYTES = 256 * 1024 * 1024

_IDENTIFIER_CHARS = frozenset(
    "abcdefghijklmnopqrstuvwxyz"
    "ABCDEFGHIJKLMNOPQRSTUVWXYZ"
    "0123456789_$"
)
_CREATE_COLUMN_PREFIXES = (
    "primary",
    "unique",
    "key",
    "index",
    "constraint",
    "foreign",
    "check",
    "fulltext",
    "spatial",
)
_CREATE_COLUMN_PREFIX_SET = frozenset(_CREATE_COLUMN_PREFIXES)
_NUMERIC_LITERAL = re.compile(
    r"^[+-]?(?:(?:\d+(?:\.\d*)?)|(?:\.\d+))(?:[eE][+-]?\d+)?$"
)
_HEX_LITERAL = re.compile(r"^[+-]?(?:0[xX][0-9a-fA-F]+|[xX]'[0-9a-fA-F]*'|[bB]'[01]*')$")


@dataclass(frozen=True, slots=True)
class SqlDumpInfo:
    """The schema facts discovered from one SQL dump member."""

    headers: tuple[str, ...]
    table_columns: tuple[tuple[str, tuple[str, ...]], ...]
    insert_count: int
    encoding: str
    parser_profile: str = SQL_PARSER_PROFILE
    delimiter: str = "sql"


@dataclass(frozen=True, slots=True)
class SqlDumpRow:
    """One SQL VALUES tuple after deterministic literal decoding."""

    columns: tuple[str, ...]
    values: tuple[str | object, ...]
    row_ordinal: int
    rejected: bool = False


@dataclass(frozen=True, slots=True)
class _InsertStatement:
    table_name: str
    columns: tuple[str, ...] | None
    values_sql: str


class _TextCharReader:
    """Chunked character reader used by the statement scanner."""

    def __init__(self, handle: TextIO, *, chunk_chars: int = 64 * 1024):
        self.handle = handle
        self.chunk_chars = chunk_chars
        self.buffer = ""
        self.position = 0
        self.eof = False

    def _fill(self) -> None:
        if self.eof:
            return
        chunk = self.handle.read(self.chunk_chars)
        if chunk == "":
            self.eof = True
            return
        self.buffer = chunk
        self.position = 0

    def read(self) -> str | None:
        if self.position >= len(self.buffer):
            self._fill()
        if self.position >= len(self.buffer):
            return None
        value = self.buffer[self.position]
        self.position += 1
        return value

    def peek(self) -> str | None:
        if self.position >= len(self.buffer):
            self._fill()
        if self.position >= len(self.buffer):
            return None
        return self.buffer[self.position]


def _iter_sql_statements(
    path: str | Path,
    *,
    encoding: str,
    max_statement_bytes: int = DEFAULT_MAX_SQL_STATEMENT_BYTES,
) -> Iterator[str]:
    """Yield semicolon-delimited SQL statements without loading the file."""

    try:
        handle = Path(path).open("r", encoding=encoding, newline="")
    except UnicodeDecodeError as exc:
        raise IngestError("invalid_encoding", "SQL source contains invalid encoded bytes") from exc
    except OSError as exc:
        raise IngestError("invalid_sql", "SQL source could not be opened") from exc

    reader = _TextCharReader(handle)
    statement: list[str] = []
    estimated_bytes = 0
    quote: str | None = None
    escaped = False
    line_comment = False
    block_comment = False
    block_comment_previous = ""

    def append(value: str) -> None:
        nonlocal estimated_bytes
        statement.append(value)
        estimated_bytes += len(value.encode(encoding, errors="replace"))
        if estimated_bytes > max_statement_bytes:
            raise IngestError(
                "sql_statement_too_large",
                "SQL statement exceeds the configured byte limit",
            )

    def flush() -> str | None:
        nonlocal statement, estimated_bytes
        if not statement:
            return None
        value = "".join(statement)
        statement = []
        estimated_bytes = 0
        if value.strip():
            return value
        return None

    try:
        while True:
            char = reader.read()
            if char is None:
                break

            if line_comment:
                append(char)
                if char in "\r\n":
                    line_comment = False
                continue

            if block_comment:
                append(char)
                if block_comment_previous == "*" and char == "/":
                    block_comment = False
                block_comment_previous = char
                continue

            if quote is not None:
                append(char)
                if escaped:
                    escaped = False
                elif char == "\\":
                    escaped = True
                elif char == quote:
                    if reader.peek() == quote:
                        append(reader.read() or "")
                    else:
                        quote = None
                continue

            if char in ("'", '"', "`"):
                quote = char
                append(char)
                continue
            if char == "#":
                line_comment = True
                append(char)
                continue
            if char == "-" and reader.peek() == "-":
                append(char)
                append(reader.read() or "")
                line_comment = True
                continue
            if char == "/" and reader.peek() == "*":
                append(char)
                append(reader.read() or "")
                block_comment = True
                block_comment_previous = ""
                continue
            if char == ";":
                append(char)
                value = flush()
                if value is not None:
                    yield value
                continue
            append(char)

        if block_comment:
            raise IngestError("invalid_sql", "SQL source contains an unterminated block comment")
        if quote is not None:
            raise IngestError("invalid_sql", "SQL source contains an unterminated quoted value")
        value = flush()
        if value is not None:
            yield value
    except UnicodeDecodeError as exc:
        raise IngestError("invalid_encoding", "SQL source contains invalid encoded bytes") from exc
    finally:
        handle.close()


def _strip_sql_comments(statement: str) -> str:
    """Remove comments while respecting quoted strings and identifiers."""

    output: list[str] = []
    index = 0
    quote: str | None = None
    escaped = False
    while index < len(statement):
        char = statement[index]
        if quote is not None:
            output.append(char)
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                if index + 1 < len(statement) and statement[index + 1] == quote:
                    output.append(statement[index + 1])
                    index += 1
                else:
                    quote = None
            index += 1
            continue

        if char in ("'", '"', "`"):
            quote = char
            output.append(char)
            index += 1
            continue
        if char == "#":
            while index < len(statement) and statement[index] not in "\r\n":
                index += 1
            if index < len(statement):
                output.append(statement[index])
                index += 1
            continue
        if (
            char == "-"
            and index + 1 < len(statement)
            and statement[index + 1] == "-"
        ):
            index += 2
            while index < len(statement) and statement[index] not in "\r\n":
                index += 1
            if index < len(statement):
                output.append(statement[index])
                index += 1
            continue
        if (
            char == "/"
            and index + 1 < len(statement)
            and statement[index + 1] == "*"
        ):
            index += 2
            while index + 1 < len(statement):
                if statement[index] == "*" and statement[index + 1] == "/":
                    index += 2
                    break
                index += 1
            output.append(" ")
            continue
        output.append(char)
        index += 1
    return "".join(output)


def _skip_space(value: str, index: int) -> int:
    while index < len(value) and value[index].isspace():
        index += 1
    return index


def _is_identifier_char(char: str) -> bool:
    return char in _IDENTIFIER_CHARS


def _unquote_identifier(value: str, quote: str) -> str:
    if len(value) < 2 or value[0] != quote or value[-1] != quote:
        raise IngestError("invalid_sql", "SQL identifier is not properly quoted")
    body = value[1:-1]
    return body.replace(quote + quote, quote)


def _read_identifier(value: str, index: int) -> tuple[str, int]:
    index = _skip_space(value, index)
    if index >= len(value):
        raise IngestError("invalid_sql", "SQL identifier is missing")
    quote = value[index] if value[index] in ("`", '"') else None
    if quote is not None:
        start = index
        index += 1
        while index < len(value):
            if value[index] == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    index += 2
                    continue
                index += 1
                return _unquote_identifier(value[start:index], quote), index
            index += 1
        raise IngestError("invalid_sql", "SQL identifier has no closing quote")

    start = index
    while index < len(value) and _is_identifier_char(value[index]):
        index += 1
    if start == index:
        raise IngestError("invalid_sql", "SQL identifier is invalid")
    return value[start:index], index


def _read_qualified_identifier(value: str, index: int) -> tuple[str, int]:
    parts: list[str] = []
    index = _skip_space(value, index)
    while True:
        part, index = _read_identifier(value, index)
        parts.append(part)
        index = _skip_space(value, index)
        if index >= len(value) or value[index] != ".":
            break
        index += 1
    return ".".join(parts), index


def _keyword_at(value: str, index: int, keyword: str) -> bool:
    end = index + len(keyword)
    if value[index:end].casefold() != keyword.casefold():
        return False
    before = value[index - 1] if index else ""
    after = value[end] if end < len(value) else ""
    return not _is_identifier_char(before) and not _is_identifier_char(after)


def _find_keyword(value: str, keyword: str, start: int) -> int:
    index = start
    depth = 0
    quote: str | None = None
    escaped = False
    while index < len(value):
        char = value[index]
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    index += 1
                else:
                    quote = None
            index += 1
            continue
        if char in ("'", '"', "`"):
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth = max(0, depth - 1)
        elif depth == 0 and _keyword_at(value, index, keyword):
            return index
        index += 1
    return -1


def _matching_close(value: str, opening: int) -> int:
    if opening >= len(value) or value[opening] != "(":
        raise IngestError("invalid_sql", "SQL value list must start with '('")
    depth = 0
    quote: str | None = None
    escaped = False
    index = opening
    while index < len(value):
        char = value[index]
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    index += 1
                else:
                    quote = None
            index += 1
            continue
        if char in ("'", '"', "`"):
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth == 0:
                return index
            if depth < 0:
                break
        index += 1
    raise IngestError("invalid_sql", "SQL parenthesis is not balanced")


def _split_top_level(value: str, delimiter: str = ",") -> list[str]:
    parts: list[str] = []
    start = 0
    depth = 0
    quote: str | None = None
    escaped = False
    index = 0
    while index < len(value):
        char = value[index]
        if quote is not None:
            if escaped:
                escaped = False
            elif char == "\\":
                escaped = True
            elif char == quote:
                if index + 1 < len(value) and value[index + 1] == quote:
                    index += 1
                else:
                    quote = None
            index += 1
            continue
        if char in ("'", '"', "`"):
            quote = char
        elif char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                raise IngestError("invalid_sql", "SQL parenthesis is not balanced")
        elif char == delimiter and depth == 0:
            parts.append(value[start:index])
            start = index + 1
        index += 1
    if quote is not None or depth != 0:
        raise IngestError("invalid_sql", "SQL value list is not balanced")
    if value[start:].strip() or parts:
        parts.append(value[start:])
    return parts


def _parse_identifier_list(value: str) -> tuple[str, ...]:
    parts = _split_top_level(value)
    if not parts or any(not part.strip() for part in parts):
        raise IngestError("invalid_sql", "SQL column list is empty or malformed")
    columns: list[str] = []
    seen: set[str] = set()
    for part in parts:
        column, end = _read_identifier(part, 0)
        if part[end:].strip():
            raise IngestError("invalid_sql", "SQL column list contains unexpected tokens")
        key = normalize_text(column)
        if key in seen:
            raise IngestError("invalid_sql", "SQL INSERT column list contains duplicates")
        seen.add(key)
        columns.append(column)
    return tuple(columns)


def _parse_insert_statement(statement: str) -> _InsertStatement | None:
    clean = _strip_sql_comments(statement).strip()
    if not clean:
        return None
    match = re.match(r"(?is)^(INSERT|REPLACE)\b", clean)
    if match is None:
        return None
    position = match.end()
    modifiers: list[str] = []
    while True:
        position = _skip_space(clean, position)
        if _keyword_at(clean, position, "INTO"):
            into_index = position
            break
        modifier, next_position = _read_identifier(clean, position)
        modifiers.append(normalize_text(modifier))
        position = next_position
    operation = match.group(1).casefold()
    allowed_modifier_sequences = (
        {
            (),
            ("delayed",),
            ("high_priority",),
            ("ignore",),
            ("low_priority",),
            ("high_priority", "ignore"),
            ("low_priority", "ignore"),
        }
        if operation == "insert"
        else {
            (),
            ("delayed",),
            ("low_priority",),
        }
    )
    if tuple(modifiers) not in allowed_modifier_sequences:
        raise IngestError("invalid_sql", "SQL statement has an unsupported modifier sequence")
    table_name, after_table = _read_qualified_identifier(clean, into_index + len("INTO"))

    columns: tuple[str, ...] | None = None
    column_start = _skip_space(clean, after_table)
    if column_start < len(clean) and clean[column_start] == "(":
        column_end = _matching_close(clean, column_start)
        columns = _parse_identifier_list(clean[column_start + 1 : column_end])
        values_index = _skip_space(clean, column_end + 1)
    else:
        values_index = column_start
    if not _keyword_at(clean, values_index, "VALUES"):
        raise IngestError(
            "unsupported_sql_insert",
            "only INSERT ... VALUES statements are supported",
        )

    values_sql = clean[values_index + len("VALUES") :].strip()
    if values_sql.endswith(";"):
        values_sql = values_sql[:-1].rstrip()
    if not values_sql:
        raise IngestError("invalid_sql", "INSERT statement contains no VALUES tuples")
    return _InsertStatement(
        table_name=table_name,
        columns=columns,
        values_sql=values_sql,
    )


def _parse_create_table(statement: str) -> tuple[str, tuple[str, ...]] | None:
    clean = _strip_sql_comments(statement).strip()
    if not re.match(r"(?is)^CREATE\s+(?:TEMPORARY\s+)?TABLE\b", clean):
        return None
    table_index = _find_keyword(clean, "TABLE", 0)
    table_start = _skip_space(clean, table_index + len("TABLE"))
    if _keyword_at(clean, table_start, "IF"):
        not_index = _find_keyword(clean, "NOT", table_start)
        exists_index = _find_keyword(clean, "EXISTS", not_index + len("NOT"))
        if not_index < 0 or exists_index < 0:
            raise IngestError("invalid_sql", "CREATE TABLE IF NOT EXISTS is malformed")
        table_start = _skip_space(clean, exists_index + len("EXISTS"))
    table_name, after_table = _read_qualified_identifier(clean, table_start)
    opening = _skip_space(clean, after_table)
    if opening >= len(clean) or clean[opening] != "(":
        return None
    closing = _matching_close(clean, opening)
    columns: list[str] = []
    seen_columns: set[str] = set()
    for definition in _split_top_level(clean[opening + 1 : closing]):
        start = _skip_space(definition, 0)
        if start >= len(definition):
            continue
        first_word = definition[start:].split(None, 1)[0].casefold()
        if first_word in _CREATE_COLUMN_PREFIX_SET:
            continue
        column, _ = _read_identifier(definition, start)
        key = normalize_text(column)
        if key in seen_columns:
            raise IngestError("invalid_sql", "CREATE TABLE contains duplicate columns")
        seen_columns.add(key)
        columns.append(column)
    if not columns:
        return None
    return table_name, tuple(columns)


def _table_key(table_name: str) -> str:
    return normalize_text(table_name)


def _resolve_columns(
    insert: _InsertStatement,
    table_columns: dict[str, tuple[str, ...]],
) -> tuple[str, ...]:
    if insert.columns is not None:
        return insert.columns
    columns = table_columns.get(_table_key(insert.table_name))
    if columns is None:
        raise IngestError(
            "sql_columns_missing",
            f"INSERT for {insert.table_name!r} has no column list and no CREATE TABLE schema",
        )
    return columns


def inspect_sql_dump(
    path: str | Path,
    *,
    encoding: str,
    max_statement_bytes: int = DEFAULT_MAX_SQL_STATEMENT_BYTES,
) -> SqlDumpInfo:
    """Discover all INSERT column shapes before rows are written."""

    table_columns: dict[str, tuple[str, ...]] = {}
    unresolved_tables: dict[str, str] = {}
    headers: list[str] = []
    seen_headers: set[str] = set()
    insert_count = 0
    for statement in _iter_sql_statements(
        path,
        encoding=encoding,
        max_statement_bytes=max_statement_bytes,
    ):
        created = _parse_create_table(statement)
        if created is not None:
            table_name, columns = created
            key = _table_key(table_name)
            previous = table_columns.get(key)
            if previous is not None and previous != columns:
                raise IngestError(
                    "sql_schema_conflict",
                    f"SQL source defines conflicting schemas for {table_name!r}",
                )
            table_columns[key] = columns
        insert = _parse_insert_statement(statement)
        if insert is not None:
            insert_count += 1
            if insert.columns is None:
                unresolved_tables[_table_key(insert.table_name)] = insert.table_name
            else:
                for column in insert.columns:
                    key = normalize_text(column)
                    if key not in seen_headers:
                        seen_headers.add(key)
                        headers.append(column)

    if insert_count == 0:
        raise IngestError("empty_source", "SQL source contains no INSERT ... VALUES statements")

    for table_key, table_name in unresolved_tables.items():
        columns = table_columns.get(table_key)
        if columns is None:
            raise IngestError(
                "sql_columns_missing",
                f"INSERT for {table_name!r} has no column list and no CREATE TABLE schema",
            )
        for column in columns:
            key = normalize_text(column)
            if key not in seen_headers:
                seen_headers.add(key)
                headers.append(column)

    if not headers:
        raise IngestError("empty_source", "SQL source contains no columns")
    return SqlDumpInfo(
        headers=tuple(headers),
        table_columns=tuple(sorted(table_columns.items())),
        insert_count=insert_count,
        encoding=encoding,
    )


def _starts_keyword(value: str, index: int, keyword: str) -> bool:
    index = _skip_space(value, index)
    return index < len(value) and _keyword_at(value, index, keyword)


def _decode_sql_string(body: str) -> str:
    escapes = {
        "0": "\x00",
        "b": "\b",
        "n": "\n",
        "r": "\r",
        "t": "\t",
        "Z": "\x1a",
        "\\": "\\",
        "'": "'",
        '"': '"',
    }
    output: list[str] = []
    index = 0
    while index < len(body):
        char = body[index]
        if char == "\\" and index + 1 < len(body):
            next_char = body[index + 1]
            output.append(escapes.get(next_char, "\\" + next_char))
            index += 2
            continue
        if char in ("'", '"') and index + 1 < len(body) and body[index + 1] == char:
            output.append(char)
            index += 2
            continue
        output.append(char)
        index += 1
    return "".join(output)


def _quoted_value(token: str) -> str | None:
    match = re.match(r"(?is)^((?:_[a-z0-9]+)|[n])?(['\"])", token)
    if match is None:
        return None
    prefix = (match.group(1) or "").casefold()
    quote = match.group(2)
    opening = match.end() - 1
    index = opening + 1
    escaped = False
    while index < len(token):
        char = token[index]
        if escaped:
            escaped = False
        elif char == "\\":
            escaped = True
        elif char == quote:
            if index + 1 < len(token) and token[index + 1] == quote:
                index += 1
            else:
                if token[index + 1 :].strip():
                    return None
                if prefix in {"_binary", "_varbinary"}:
                    return token
                return _decode_sql_string(token[opening + 1 : index])
        index += 1
    raise IngestError("invalid_sql", "SQL string literal is not terminated")


def _parse_sql_value(value: str) -> str | object:
    token = value.strip()
    if not token:
        raise IngestError("invalid_sql", "SQL VALUES tuple contains an empty expression")
    if token.casefold() == "null":
        return JSON_NULL
    if token[0] in ("'", '"') or re.match(r"(?is)^(?:_[a-z0-9]+|n)['\"]", token):
        quoted = _quoted_value(token)
        if quoted is None:
            raise IngestError("invalid_sql", "SQL string literal has trailing unexpected text")
        return quoted
    if _NUMERIC_LITERAL.fullmatch(token) or _HEX_LITERAL.fullmatch(token):
        return token
    raise IngestError(
        "unsupported_sql_value",
        f"SQL value expression is not a supported literal: {token[:64]!r}",
    )


def _iter_value_tuples(values_sql: str) -> Iterator[tuple[str | object, ...]]:
    index = 0
    emitted = False
    after_comma = False
    while True:
        index = _skip_space(values_sql, index)
        if index >= len(values_sql):
            if after_comma:
                raise IngestError("invalid_sql", "SQL VALUES list ends after a comma")
            break
        if _starts_keyword(values_sql, index, "ON"):
            raise IngestError(
                "unsupported_sql_insert",
                "ON DUPLICATE KEY UPDATE tails are not supported",
            )
        if values_sql[index] != "(":
            raise IngestError("invalid_sql", "SQL VALUES list contains an unexpected token")
        closing = _matching_close(values_sql, index)
        values = tuple(
            _parse_sql_value(part)
            for part in _split_top_level(values_sql[index + 1 : closing])
        )
        emitted = True
        yield values
        index = _skip_space(values_sql, closing + 1)
        after_comma = False
        if index >= len(values_sql):
            break
        if values_sql[index] == ",":
            index += 1
            after_comma = True
            continue
        if _starts_keyword(values_sql, index, "ON"):
            raise IngestError(
                "unsupported_sql_insert",
                "ON DUPLICATE KEY UPDATE tails are not supported",
            )
        raise IngestError("invalid_sql", "SQL VALUES list has trailing unexpected text")
    if not emitted:
        raise IngestError("invalid_sql", "SQL INSERT contains no VALUES tuples")


def _value_size(value: str | object, encoding: str) -> int:
    if value is JSON_NULL:
        return 4
    return len(str(value).encode(encoding, errors="replace"))


def iter_sql_rows(
    path: str | Path,
    *,
    info: SqlDumpInfo,
    max_record_bytes: int,
    max_statement_bytes: int = DEFAULT_MAX_SQL_STATEMENT_BYTES,
) -> Iterator[SqlDumpRow]:
    """Stream INSERT tuples and fail closed on syntax, but count bad widths."""

    table_columns = dict(info.table_columns)
    row_ordinal = 0
    for statement in _iter_sql_statements(
        path,
        encoding=info.encoding,
        max_statement_bytes=max_statement_bytes,
    ):
        insert = _parse_insert_statement(statement)
        if insert is None:
            continue
        columns = _resolve_columns(insert, table_columns)
        for values in _iter_value_tuples(insert.values_sql):
            too_large = sum(_value_size(value, info.encoding) for value in values) > max_record_bytes
            rejected = len(values) != len(columns) or too_large
            yield SqlDumpRow(
                columns=columns,
                values=values,
                row_ordinal=row_ordinal,
                rejected=rejected,
            )
            row_ordinal += 1
