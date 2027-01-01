from __future__ import annotations

import hashlib
import heapq
import re
import sqlite3
import struct
import tempfile
import unicodedata
from bisect import bisect_left, bisect_right
from collections import defaultdict
from contextlib import ExitStack
from functools import lru_cache
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping

from phase0.contract import FieldValue, Presence

from .compact import CompactIndexReader, _wire_indexable_raw
from .errors import IntegrityError, StorageError
from .ids import canonical_json
from .lcr import LCRReader
from .schema import SchemaDescriptor
from .semantic_digest import (
    RelationDigest as _RelationDigest,
    combined_digest,
    relation_seed as _relation_seed,
)


COMPACT_SEMANTIC_METHOD = "compact-payload-semantic-differential-v1"
COMPACT_ORACLE_NORMALIZER_VERSION = "phase0-planner-v1"
_ORACLE_TOKEN_MARKERS = ("CJK", "HIRAGANA", "KATAKANA", "HANGUL")
_ORACLE_ASCII_TOKEN_RE = re.compile(r"[A-Za-z0-9]+")
_ORACLE_UNICODE_TOKEN_RE = re.compile(r"[^\W_]+", re.UNICODE)
_ORACLE_SAFE_LATIN_CYRILLIC_RE = re.compile(
    r"^[\x00-\x02FF\u0400-\u052F]*$"
)


@lru_cache(maxsize=8192)
def _oracle_unicode_category(value: str) -> str:
    return unicodedata.category(value)


@lru_cache(maxsize=8192)
def _oracle_is_token_break_char(value: str) -> bool:
    name = unicodedata.name(value, "")
    return any(marker in name for marker in _ORACLE_TOKEN_MARKERS)


def _oracle_safe_latin_cyrillic_token_text(value: str) -> bool:
    return bool(_ORACLE_SAFE_LATIN_CYRILLIC_RE.fullmatch(value))


def _oracle_normalize_text(value: str) -> str:
    return unicodedata.normalize("NFC", value).casefold()


@lru_cache(maxsize=32768)
def _oracle_tokenize_text(value: str) -> tuple[str, ...]:
    normalized = _oracle_normalize_text(value)
    if normalized.isascii():
        return tuple(_ORACLE_ASCII_TOKEN_RE.findall(normalized))
    if _oracle_safe_latin_cyrillic_token_text(normalized):
        return tuple(_ORACLE_UNICODE_TOKEN_RE.findall(normalized))
    tokens: list[str] = []
    current: list[str] = []

    def flush() -> None:
        if current:
            tokens.append("".join(current))
            current.clear()

    for char in normalized:
        category = _oracle_unicode_category(char)
        if category.startswith(("L", "N", "M")):
            if _oracle_is_token_break_char(char):
                flush()
                tokens.append(char)
            else:
                current.append(char)
        else:
            flush()
    flush()
    return tuple(token for token in tokens if token)


@lru_cache(maxsize=32768)
def _oracle_tokenize_text_set(value: str) -> frozenset[str]:
    return frozenset(_oracle_tokenize_text(value))


@lru_cache(maxsize=32768)
def _oracle_exact_key(profile: str, value: str) -> str:
    profile = profile.casefold()
    if profile == "email" and "@" in value:
        local, domain = value.rsplit("@", 1)
        return f"{local}@{_oracle_normalize_text(domain)}"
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
        result = _oracle_normalize_text(value).strip()
        return result.rstrip(".") if profile == "domain" else result
    return value


def _oracle_encode_postings(values: list[int]) -> bytes:
    output = bytearray()
    output.extend(_oracle_uvarint(len(values)))
    previous = 0
    for value in values:
        if value <= previous:
            raise IntegrityError(
                "compact_index_incomplete",
                "oracle posting occurrences are not strictly increasing",
            )
        output.extend(_oracle_uvarint(value - previous))
        previous = value
    return bytes(output)


def _oracle_uvarint(value: int) -> bytes:
    output = bytearray()
    while value >= 0x80:
        output.append((value & 0x7F) | 0x80)
        value >>= 7
    output.append(value)
    return bytes(output)


def _oracle_read_uvarint(value: bytes, position: int) -> tuple[int, int]:
    result = 0
    shift = 0
    while True:
        if position >= len(value):
            raise IntegrityError(
                "compact_index_incomplete",
                "oracle posting varint is truncated",
            )
        byte = value[position]
        position += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, position
        shift += 7


def _oracle_decode_postings(value: bytes) -> tuple[int, ...]:
    position = 0
    count, position = _oracle_read_uvarint(value, position)
    output: list[int] = []
    previous = 0
    for _ in range(count):
        delta, position = _oracle_read_uvarint(value, position)
        if delta <= 0:
            raise IntegrityError(
                "compact_index_incomplete",
                "oracle posting delta is invalid",
            )
        previous += delta
        output.append(previous)
    if position != len(value):
        raise IntegrityError(
            "compact_index_incomplete",
            "oracle posting blob has trailing bytes",
        )
    return tuple(output)


def _oracle_posting_count(value: bytes) -> int:
    position = 0
    result = 0
    shift = 0
    while True:
        byte = value[position]
        position += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result
        shift += 7


def _schema_for(
    schemas: dict[str, SchemaDescriptor | dict[str, Any]],
    schema_fp: str,
) -> SchemaDescriptor:
    value = schemas.get(schema_fp)
    if value is None:
        raise IntegrityError(
            "invalid_payload",
            f"payload references unknown schema: {schema_fp}",
        )
    if isinstance(value, SchemaDescriptor):
        return value
    return SchemaDescriptor.from_json(value)


class _LegacySemanticOracleStore:
    """Disk-backed expected posting store for bounded RAM use.

    Each bounded batch is emitted as a sorted append-only run.  The old
    implementation put every run entry into a disposable SQLite B-tree and
    paid for a second global sort at the end of every import.  That was the
    dominant cost on high-cardinality sources.  Sorted runs retain the same
    independent relation and fail-closed comparison, but replace random
    scratch-table writes with sequential writes plus a small k-way merge.
    """

    def __init__(self, index_path: str | Path):
        parent = Path(index_path).parent
        try:
            self._temporary = tempfile.TemporaryDirectory(
                prefix=".compact-oracle-",
                dir=parent,
            )
        except OSError as exc:
            raise StorageError(
                "compact_oracle_scratch_unavailable",
                "compact semantic oracle scratch could not be allocated inside the segment",
            ) from exc
        self.connection = sqlite3.connect(
            self._temporary.name + "/oracle.sqlite3"
        )
        # This database is disposable append-only scratch. It deliberately
        # has no primary keys or secondary indexes: each batch is already
        # sorted in memory, so SQLite only needs to append the blobs.
        self.connection.execute("PRAGMA journal_mode=OFF")
        self.connection.execute("PRAGMA synchronous=OFF")
        self.connection.execute("PRAGMA temp_store=MEMORY")
        self.connection.execute("PRAGMA locking_mode=EXCLUSIVE")
        self.connection.executescript(
            """
            CREATE TABLE expected_exact_runs(
                chunk INTEGER NOT NULL,
                profile TEXT NOT NULL,
                field TEXT NOT NULL,
                key TEXT NOT NULL,
                postings BLOB NOT NULL
            );
            CREATE TABLE expected_token_runs(
                chunk INTEGER NOT NULL,
                field TEXT NOT NULL,
                token TEXT NOT NULL,
                postings BLOB NOT NULL
            );
            """
        )
        self._chunk = 0
        self._field_order: list[str] = []
        self._field_numbers: dict[str, int] = {}
        self._fields: set[str] = set()
        self._profiles: set[str] = set()
        self._chunks: list[int] = []
        self._expected_exact = _RelationDigest()
        self._expected_tokens = _RelationDigest()

    def close(self) -> None:
        try:
            self.connection.close()
        finally:
            self._temporary.cleanup()

    def _register_fields(self, fields: Iterable[str]) -> None:
        for raw_field in fields:
            field = str(raw_field)
            self._fields.add(field)
            if field not in self._field_numbers:
                self._field_numbers[field] = len(self._field_order)
                self._field_order.append(field)

    def _write_run(
        self,
        *,
        table: str,
        chunk: int,
        entries: Mapping[tuple[str, ...], list[int]],
    ) -> None:
        if not entries:
            return
        ordered = sorted(
            entries.items(),
            key=lambda item: (
                (
                    str(item[0][0]).encode("utf-8"),
                    self._field_numbers.get(str(item[0][1]), len(self._field_order)),
                    str(item[0][2]).encode("utf-8"),
                )
                if table == "exact"
                else (
                    self._field_numbers.get(str(item[0][0]), len(self._field_order)),
                    str(item[0][1]).encode("utf-8"),
                )
            ),
        )
        if table == "exact":
            self.connection.executemany(
                """
                INSERT INTO expected_exact_runs(
                    chunk, profile, field, key, postings
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    (
                        chunk,
                        str(key[0]),
                        str(key[1]),
                        str(key[2]),
                        _oracle_encode_postings(postings),
                    )
                    for key, postings in ordered
                ),
            )
        else:
            self.connection.executemany(
                """
                INSERT INTO expected_token_runs(
                    chunk, field, token, postings
                ) VALUES (?, ?, ?, ?)
                """,
                (
                    (
                        chunk,
                        str(key[0]),
                        str(key[1]),
                        _oracle_encode_postings(postings),
                    )
                    for key, postings in ordered
                ),
            )

    def insert_expected_record(
        self,
        *,
        occurrence: int,
        fields: Iterable[str],
        exact: Iterable[tuple[str, str, str]],
        tokens: Iterable[tuple[str, str]],
    ) -> None:
        self.insert_expected_records(
            [
                (
                    occurrence,
                    list(fields),
                    list(exact),
                    list(tokens),
                )
            ]
        )

    def insert_expected_records(
        self,
        records: Iterable[
            tuple[
                int,
                Iterable[str],
                Iterable[tuple[str, str, str]],
                Iterable[tuple[str, str]],
            ]
        ],
    ) -> None:
        """Accumulate the independent expected relations in one pass."""

        batch = list(records)
        if not batch:
            return
        chunk = self._chunk
        self._chunk += 1
        exact: defaultdict[tuple[str, str, str], list[int]] = defaultdict(list)
        tokens: defaultdict[tuple[str, str], list[int]] = defaultdict(list)
        for occurrence, present, exact_rows, token_rows in batch:
            self._register_fields(present)
            for profile, field, key in exact_rows:
                self._profiles.add(str(profile))
                self._register_fields((field,))
                self._expected_exact.add(
                    "e",
                    (str(profile), str(field), str(key)),
                    occurrence,
                )
            for field, token in token_rows:
                self._register_fields((field,))
                self._expected_tokens.add(
                    "t",
                    (str(field), str(token)),
                    occurrence,
                )

    def _iter_run(
        self,
        chunk: int,
        *,
        table: str,
    ) -> Iterator[tuple[tuple[str, ...], bytes]]:
        if table == "exact":
            rows = self.connection.execute(
                """
                SELECT profile, field, key, postings
                FROM expected_exact_runs
                WHERE chunk = ?
                ORDER BY rowid
                """,
                (chunk,),
            )
        else:
            rows = self.connection.execute(
                """
                SELECT field, token, postings
                FROM expected_token_runs
                WHERE chunk = ?
                ORDER BY rowid
                """,
                (chunk,),
            )
        for row in rows:
            key_length = 3 if table == "exact" else 2
            yield (
                tuple(str(value) for value in row[:key_length]),
                bytes(row[key_length]),
            )

    def _run_sort_key(
        self,
        table: str,
        key: tuple[str, ...],
        *,
        field_order: tuple[str, ...],
        profile_order: tuple[str, ...],
    ) -> tuple[Any, ...]:
        field_numbers = {
            value: index
            for index, value in enumerate(field_order)
        }
        if table == "exact":
            profile_numbers = {
                value: index
                for index, value in enumerate(profile_order)
            }
            return (
                profile_numbers.get(key[0], len(profile_numbers)),
                field_numbers.get(key[1], len(field_numbers)),
                key[2].encode("utf-8"),
            )
        return (
            field_numbers.get(key[0], len(field_numbers)),
            key[1].encode("utf-8"),
        )

    def _merge_runs(
        self,
        table: str,
        *,
        field_order: tuple[str, ...],
        profile_order: tuple[str, ...] = (),
    ) -> Iterator[tuple[tuple[str, ...], int, bytes]]:
        iterators: list[Iterator[tuple[tuple[str, ...], bytes]]] = []
        heap: list[
            tuple[
                tuple[Any, ...],
                int,
                int,
                tuple[str, ...],
                bytes,
            ]
        ] = []
        for run_number, chunk in enumerate(self._chunks):
            iterator = self._iter_run(chunk, table=table)
            iterators.append(iterator)
            first = next(iterator, None)
            if first is not None:
                key, blob = first
                heapq.heappush(
                    heap,
                    (
                        self._run_sort_key(
                            table,
                            key,
                            field_order=field_order,
                            profile_order=profile_order,
                        ),
                        chunk,
                        run_number,
                        key,
                        blob,
                    ),
                )
        while heap:
            _sort_key, chunk, run_number, key, blob = heapq.heappop(heap)
            yield key, chunk, blob
            next_value = next(iterators[run_number], None)
            if next_value is not None:
                next_key, next_blob = next_value
                heapq.heappush(
                    heap,
                    (
                        self._run_sort_key(
                            table,
                            next_key,
                            field_order=field_order,
                            profile_order=profile_order,
                        ),
                        chunk,
                        run_number,
                        next_key,
                        next_blob,
                    ),
                )

    def _expected(
        self,
        table: str,
        key_count: int,
        *,
        field_order: tuple[str, ...],
        profile_order: tuple[str, ...] = (),
    ) -> Iterator[tuple[tuple[str, ...], tuple[int, ...]]]:
        current: tuple[str, ...] | None = None
        postings: list[int] = []
        for key, _chunk, blob in self._merge_runs(
            table,
            field_order=field_order,
            profile_order=profile_order,
        ):
            if current is not None and key != current:
                yield current, tuple(postings)
                postings = []
            current = key
            decoded = _oracle_decode_postings(blob)
            if postings and decoded and decoded[0] <= postings[-1]:
                raise IntegrityError(
                    "compact_index_incomplete",
                    "oracle chunks overlap",
                )
            postings.extend(decoded)
        if current is not None:
            yield current, tuple(postings)

    def _compare(
        self,
        expected: Iterator[tuple[tuple[str, ...], tuple[int, ...]]],
        actual: Iterable[tuple[tuple[str, ...], tuple[int, ...]]],
        label: str,
        on_match: Any | None = None,
    ) -> None:
        left = iter(expected)
        right = iter(actual)
        while True:
            a = next(left, None)
            b = next(right, None)
            if a is None and b is None:
                return
            if a != b:
                raise StorageError(
                    "compact_index_incomplete",
                    f"compact {label} postings differ from the payload oracle",
                )
            if on_match is not None:
                on_match(a)

    def _expected_chunks(
        self,
        table: str,
        *,
        field_order: tuple[str, ...],
        profile_order: tuple[str, ...] = (),
    ) -> Iterator[tuple[tuple[str, ...], int, bytes]]:
        yield from self._merge_runs(
            table,
            field_order=field_order,
            profile_order=profile_order,
        )

    def _compare_chunked(
        self,
        expected: Iterator[tuple[tuple[str, ...], int, bytes]],
        actual: Iterable[tuple[tuple[str, ...], tuple[int, ...]]],
        label: str,
        on_chunk: Any | None = None,
    ) -> tuple[int, int]:
        expected_row = next(expected, None)
        entry_count = 0
        posting_count = 0
        for raw_key, postings in actual:
            actual_key = tuple(str(value) for value in raw_key)
            if expected_row is None or expected_row[0] != actual_key:
                raise StorageError(
                    "compact_index_incomplete",
                    f"compact {label} postings differ from the payload oracle",
                )
            entry_count += 1
            posting_count += len(postings)
            covered_postings = 0
            last_chunk = -1
            while expected_row is not None and expected_row[0] == actual_key:
                chunk = expected_row[1]
                if chunk <= last_chunk:
                    raise StorageError(
                        "compact_index_incomplete",
                        f"compact {label} posting chunks are not ordered",
                    )
                lower = (
                    chunk * CompactSemanticAccumulator._BATCH_SIZE
                ) + 1
                upper = (
                    (chunk + 1) * CompactSemanticAccumulator._BATCH_SIZE
                )
                start = bisect_left(postings, lower)
                end = bisect_right(postings, upper)
                actual_blob = _oracle_encode_postings(
                    list(postings[start:end])
                )
                if expected_row[2] != actual_blob:
                    raise StorageError(
                        "compact_index_incomplete",
                        f"compact {label} postings differ from the payload oracle",
                    )
                if on_chunk is not None:
                    on_chunk(actual_key, chunk, expected_row[2])
                covered_postings += end - start
                expected_row = next(expected, None)
                last_chunk = chunk
            if covered_postings != len(postings):
                raise StorageError(
                    "compact_index_incomplete",
                    f"compact {label} has unproved posting occurrences",
                )
        if expected_row is not None:
            raise StorageError(
                "compact_index_incomplete",
                f"compact {label} has postings missing from the payload oracle",
            )
        return entry_count, posting_count

    def _compare_wire_chunked(
        self,
        expected: Iterator[tuple[tuple[str, ...], int, bytes]],
        actual: Iterable[tuple[tuple[str, ...], bytes]],
        label: str,
        on_chunk: Any | None = None,
    ) -> tuple[int, int]:
        """Compare sealed posting wire data without tuple materialization."""

        expected_row = next(expected, None)
        entry_count = 0
        posting_count = 0
        batch_size = CompactSemanticAccumulator._BATCH_SIZE
        for raw_key, actual_blob in actual:
            actual_key = tuple(str(value) for value in raw_key)
            if expected_row is None or expected_row[0] != actual_key:
                raise StorageError(
                    "compact_index_incomplete",
                    f"compact {label} postings differ from the payload oracle",
                )
            entry_count += 1
            actual_count, position = _oracle_read_uvarint(actual_blob, 0)
            posting_count += actual_count
            actual_occurrence = 0
            actual_seen = 0
            last_chunk = -1
            while actual_seen < actual_count:
                if expected_row is None or expected_row[0] != actual_key:
                    raise StorageError(
                        "compact_index_incomplete",
                        f"compact {label} has postings missing from the payload oracle",
                    )
                chunk = expected_row[1]
                if chunk <= last_chunk:
                    raise StorageError(
                        "compact_index_incomplete",
                        f"compact {label} posting chunks are not ordered",
                    )
                expected_blob = expected_row[2]
                expected_count, expected_position = _oracle_read_uvarint(
                    expected_blob,
                    0,
                )
                expected_seen = 0
                expected_occurrence = 0
                while expected_seen < expected_count:
                    delta, expected_position = _oracle_read_uvarint(
                        expected_blob,
                        expected_position,
                    )
                    expected_occurrence += delta
                    actual_delta, position = _oracle_read_uvarint(
                        actual_blob,
                        position,
                    )
                    actual_occurrence += actual_delta
                    if actual_occurrence != expected_occurrence:
                        raise StorageError(
                            "compact_index_incomplete",
                            f"compact {label} postings differ from the payload oracle",
                        )
                    expected_seen += 1
                    actual_seen += 1
                if expected_position != len(expected_blob):
                    raise IntegrityError(
                        "compact_index_incomplete",
                        "oracle posting chunk has trailing bytes",
                    )
                if on_chunk is not None:
                    on_chunk(actual_key, chunk, expected_blob)
                expected_row = next(expected, None)
                last_chunk = chunk
            if position != len(actual_blob):
                raise IntegrityError(
                    "invalid_index",
                    "compact posting blob has trailing bytes",
                )
            if expected_row is not None and expected_row[0] == actual_key:
                raise StorageError(
                    "compact_index_incomplete",
                    f"compact {label} has duplicate posting chunks",
                )
        if expected_row is not None:
            raise StorageError(
                "compact_index_incomplete",
                f"compact {label} has postings missing from the payload oracle",
            )
        return entry_count, posting_count

    def assert_equal(
        self,
        *,
        fields: Iterable[str],
        profiles: Iterable[str],
        exact: Iterable[tuple[str, str, str, tuple[int, ...]]],
        tokens: Iterable[tuple[str, str, tuple[int, ...]]],
        exact_blobs: Iterable[tuple[str, str, str, bytes]] | None = None,
        token_blobs: Iterable[tuple[str, str, bytes]] | None = None,
        digest_mode: str = "fast",
    ) -> dict[str, Any] | None:
        field_order = tuple(str(value) for value in fields)
        profile_order = tuple(str(value) for value in profiles)
        if self._fields != set(field_order):
            raise StorageError(
                "compact_index_incomplete",
                "compact field set differs from the payload oracle",
            )
        if digest_mode == "legacy":
            self._compare(
                self._expected(
                    "exact",
                    3,
                    field_order=field_order,
                    profile_order=profile_order,
                ),
                (
                    ((str(profile), str(field), str(key)), tuple(postings))
                    for profile, field, key, postings in exact
                ),
                "exact",
            )
            self._compare(
                self._expected(
                    "token",
                    2,
                    field_order=field_order,
                ),
                (
                    ((str(field), str(token)), tuple(postings))
                    for field, token, postings in tokens
                ),
                "token",
            )
            return self.semantic_metrics()
        if digest_mode != "fast":
            raise ValueError(f"unsupported semantic digest mode: {digest_mode}")

        actual_exact = _RelationDigest()
        actual_tokens = _RelationDigest()
        exact_entry_count = 0
        exact_posting_count = 0
        token_entry_count = 0
        token_posting_count = 0

        if exact_blobs is not None:
            exact_rows = exact_blobs
        else:
            exact_rows = (
                (
                    str(profile),
                    str(field),
                    str(key),
                    _oracle_encode_postings(list(postings)),
                )
                for profile, field, key, postings in exact
            )
        for profile, field, key, blob in exact_rows:
            exact_entry_count += 1
            count, position = _oracle_read_uvarint(blob, 0)
            occurrence = 0
            for _ in range(count):
                delta, position = _oracle_read_uvarint(blob, position)
                if delta <= 0:
                    raise IntegrityError(
                        "invalid_index",
                        "compact exact posting delta is invalid",
                    )
                occurrence += delta
                actual_exact.add(
                    "e",
                    (str(profile), str(field), str(key)),
                    occurrence,
                )
            if position != len(blob):
                raise IntegrityError(
                    "invalid_index",
                    "compact exact posting blob has trailing bytes",
                )
            exact_posting_count += count

        if token_blobs is not None:
            token_rows = token_blobs
        else:
            token_rows = (
                (
                    str(field),
                    str(token),
                    _oracle_encode_postings(list(postings)),
                )
                for field, token, postings in tokens
            )
        for field, token, blob in token_rows:
            token_entry_count += 1
            count, position = _oracle_read_uvarint(blob, 0)
            occurrence = 0
            for _ in range(count):
                delta, position = _oracle_read_uvarint(blob, position)
                if delta <= 0:
                    raise IntegrityError(
                        "invalid_index",
                        "compact token posting delta is invalid",
                    )
                occurrence += delta
                actual_tokens.add(
                    "t",
                    (str(field), str(token)),
                    occurrence,
                )
            if position != len(blob):
                raise IntegrityError(
                    "invalid_index",
                    "compact token posting blob has trailing bytes",
                )
            token_posting_count += count

        if (
            self._expected_exact.state() != actual_exact.state()
            or self._expected_tokens.state() != actual_tokens.state()
        ):
            raise StorageError(
                "compact_index_incomplete",
                "compact postings differ from the independent payload oracle",
            )
        return {
            "field_count": len(field_order),
            "exact_entry_count": exact_entry_count,
            "exact_posting_count": exact_posting_count,
            "token_entry_count": token_entry_count,
            "token_posting_count": token_posting_count,
            "semantic_sha256": hashlib.sha256(
                (
                    actual_exact.hexdigest()
                    + actual_tokens.hexdigest()
                ).encode("ascii")
            ).hexdigest(),
        }

        digest = hashlib.sha256()
        digest_buffer = bytearray()

        def update(kind: str, parts: tuple[str, ...], blob: bytes = b"") -> None:
            # Batch small deterministic records before handing them to
            # hashlib.  The previous one-update-per-key form made a
            # high-cardinality corpus spend seconds in Python call overhead.
            encoded_parts = b"\x1f".join(
                part.encode("utf-8") for part in parts
            )
            record = (
                kind.encode("utf-8")
                + b"\x1e"
                + encoded_parts
                + b"\x1e"
                + blob
            )
            digest_buffer.extend(_oracle_uvarint(len(record)))
            digest_buffer.extend(record)
            if len(digest_buffer) >= 1 << 20:
                digest.update(digest_buffer)
                digest_buffer.clear()

        for field in field_order:
            update("field", (field,))
        exact_entry_count, exact_posting_count = (
            self._compare_wire_chunked(
                self._expected_chunks(
                    "exact",
                    field_order=field_order,
                    profile_order=profile_order,
                ),
                (
                    ((str(profile), str(field), str(key)), postings)
                    for profile, field, key, postings in exact_blobs
                ),
                "exact",
                on_chunk=lambda key, chunk, blob: update(
                    "exact",
                    (*key, str(chunk)),
                    blob,
                ),
            )
            if exact_blobs is not None
            else self._compare_chunked(
            self._expected_chunks(
                "exact",
                field_order=field_order,
                profile_order=profile_order,
            ),
            (
                (
                    (str(profile), str(field), str(key)),
                    tuple(postings),
                )
                for profile, field, key, postings in exact
            ),
            "exact",
            on_chunk=lambda key, chunk, blob: update("exact", (*key, str(chunk)), blob),
            )
        )
        token_entry_count, token_posting_count = (
            self._compare_wire_chunked(
                self._expected_chunks(
                    "token",
                    field_order=field_order,
                ),
                (
                    ((str(field), str(token)), postings)
                    for field, token, postings in token_blobs
                ),
                "token",
                on_chunk=lambda key, chunk, blob: update(
                    "token",
                    (*key, str(chunk)),
                    blob,
                ),
            )
            if token_blobs is not None
            else self._compare_chunked(
            self._expected_chunks(
                "token",
                field_order=field_order,
            ),
            (
                (
                    (str(field), str(token)),
                    tuple(postings),
                )
                for field, token, postings in tokens
            ),
            "token",
            on_chunk=lambda key, chunk, blob: update(
                "token",
                (*key, str(chunk)),
                blob,
            ),
            )
        )
        if digest_buffer:
            digest.update(digest_buffer)
        return {
            "field_count": len(field_order),
            "exact_entry_count": exact_entry_count,
            "exact_posting_count": exact_posting_count,
            "token_entry_count": token_entry_count,
            "token_posting_count": token_posting_count,
            "semantic_sha256": digest.hexdigest(),
        }

    def fast_semantic_metrics(
        self,
        *,
        field_order: tuple[str, ...],
        exact_entry_count: int,
        exact_posting_count: int,
        token_entry_count: int,
        token_posting_count: int,
    ) -> dict[str, Any]:
        """Hash the verified oracle relation without re-encoding every posting.

        Differential comparison has already checked every logical posting.
        The fast proof digest can therefore authenticate the independent
        oracle's compact chunks directly, instead of walking every occurrence
        a second time just to serialize the digest.
        """

        digest = hashlib.sha256()

        def update(kind: str, parts: tuple[str, ...], blob: bytes = b"") -> None:
            kind_bytes = kind.encode("utf-8")
            digest.update(_oracle_uvarint(len(kind_bytes)))
            digest.update(kind_bytes)
            digest.update(_oracle_uvarint(len(parts)))
            for part in parts:
                encoded = part.encode("utf-8")
                digest.update(_oracle_uvarint(len(encoded)))
                digest.update(encoded)
            digest.update(_oracle_uvarint(len(blob)))
            digest.update(blob)

        for field in field_order:
            update("field", (field,))
        profile_order = tuple(
            sorted(self._profiles, key=lambda value: value.encode("utf-8"))
        )
        for (profile, field, key), chunk, postings in self._expected_chunks(
            "exact",
            field_order=field_order,
            profile_order=profile_order,
        ):
            update(
                "exact",
                (str(profile), str(field), str(key), str(chunk)),
                postings,
            )
        for (field, token), chunk, postings in self._expected_chunks(
            "token",
            field_order=field_order,
        ):
            update(
                "token",
                (str(field), str(token), str(chunk)),
                postings,
            )
        return {
            "field_count": len(field_order),
            "exact_entry_count": exact_entry_count,
            "exact_posting_count": exact_posting_count,
            "token_entry_count": token_entry_count,
            "token_posting_count": token_posting_count,
            "semantic_sha256": digest.hexdigest(),
        }

    def semantic_metrics(self) -> dict[str, Any]:
        digest = hashlib.sha256()

        def update(value: dict[str, Any]) -> None:
            encoded = (canonical_json(value) + "\n").encode("utf-8")
            digest.update(len(encoded).to_bytes(8, "big"))
            digest.update(encoded)

        fields = list(self._field_order)
        for field in fields:
            update({"kind": "field", "field": field})
        exact_entries = exact_postings = 0
        for (profile, field, key), postings in self._expected(
            "exact",
            3,
            field_order=tuple(fields),
            profile_order=tuple(
                sorted(self._profiles, key=lambda value: value.encode("utf-8"))
            ),
        ):
            exact_entries += 1
            exact_postings += len(postings)
            update({"kind": "exact", "profile": profile, "field": field, "key": key, "occurrences": list(postings)})
        token_entries = token_postings = 0
        for (field, token), postings in self._expected(
            "token",
            2,
            field_order=tuple(fields),
        ):
            token_entries += 1
            token_postings += len(postings)
            update({"kind": "token", "field": field, "token": token, "occurrences": list(postings)})
        return {
            "field_count": len(fields),
            "exact_entry_count": exact_entries,
            "exact_posting_count": exact_postings,
            "token_entry_count": token_entries,
            "token_posting_count": token_postings,
            "semantic_sha256": digest.hexdigest(),
        }


class _SemanticOracleStore:
    """Independent, bounded-memory semantic relation checker.

    The expected relation is accumulated from the payload through the oracle
    normalizer. The serving index is then decoded through a separate reader
    and accumulated independently. A keyed cryptographic multiset digest
    makes the comparison order-independent, so no SQLite scratch B-tree or
    second global sort is needed.
    """

    def __init__(self, index_path: str | Path):
        # Keep the constructor compatible with the previous scratch-backed
        # adapter. The proof itself must not allocate files proportional to
        # the number of distinct postings.
        self._index_path = Path(index_path)
        self._fields: set[str] = set()
        self._profiles: set[str] = set()
        self._expected_exact = _RelationDigest()
        self._expected_tokens = _RelationDigest()

    def close(self) -> None:
        return None

    def _register_fields(self, fields: Iterable[str]) -> None:
        self._fields.update(str(value) for value in fields)

    def insert_expected_record(
        self,
        *,
        occurrence: int,
        fields: Iterable[str],
        exact: Iterable[tuple[str, str, str]],
        tokens: Iterable[tuple[str, str]],
    ) -> None:
        self.insert_expected_records(
            [
                (
                    occurrence,
                    fields,
                    exact,
                    tokens,
                )
            ]
        )

    def insert_expected_records(
        self,
        records: Iterable[
            tuple[
                int,
                Iterable[str],
                Iterable[tuple[str, str, str]],
                Iterable[tuple[str, str]],
            ]
        ],
    ) -> None:
        exact_groups: dict[tuple[str, str, str], list[int]] = {}
        token_groups: dict[tuple[str, str], list[int]] = {}
        for occurrence, fields, exact_rows, token_rows in records:
            occurrence = int(occurrence)
            self._register_fields(fields)
            for profile, field, key in exact_rows:
                profile_text = str(profile)
                field_text = str(field)
                self._profiles.add(profile_text)
                exact_groups.setdefault(
                    (profile_text, field_text, str(key)),
                    [],
                ).append(occurrence)
            for field, token in token_rows:
                field_text = str(field)
                token_groups.setdefault(
                    (field_text, str(token)),
                    [],
                ).append(occurrence)
        for parts, occurrences in exact_groups.items():
            self._expected_exact.add_many("e", parts, occurrences)
        for parts, occurrences in token_groups.items():
            self._expected_tokens.add_many("t", parts, occurrences)

    @staticmethod
    def _consume_blob(
        digest: _RelationDigest,
        *,
        kind: str,
        parts: tuple[str, ...],
        blob: bytes,
    ) -> int:
        count, position = _oracle_read_uvarint(blob, 0)
        if count <= 0:
            raise IntegrityError(
                "invalid_index",
                "compact posting list is empty",
            )
        seed_left, seed_right = _relation_seed(kind, parts)
        occurrence = 0
        for _ in range(count):
            delta, position = _oracle_read_uvarint(blob, position)
            if delta <= 0:
                raise IntegrityError(
                    "invalid_index",
                    "compact posting delta is invalid",
                )
            occurrence += delta
            digest._sum_left += (
                seed_left
                + occurrence * 0x9E3779B185EBCA87F4A7C15F39CC0605
            )
            digest._sum_right += (
                seed_right
                + occurrence * 0xD1B54A32D192ED03A5A3564E27F2C7B1
            )
            digest.count += 1
        if position != len(blob):
            raise IntegrityError(
                "invalid_index",
                "compact posting blob has trailing bytes",
            )
        return count

    @staticmethod
    def _consume_postings(
        digest: _RelationDigest,
        *,
        kind: str,
        parts: tuple[str, ...],
        postings: Iterable[int],
    ) -> int:
        count = 0
        previous = 0
        for raw_occurrence in postings:
            occurrence = int(raw_occurrence)
            if occurrence <= previous:
                raise IntegrityError(
                    "invalid_index",
                    "compact postings are not strictly increasing",
                )
            digest.add(kind, parts, occurrence)
            previous = occurrence
            count += 1
        if count == 0:
            raise IntegrityError(
                "invalid_index",
                "compact posting list is empty",
            )
        return count

    def assert_relation(self, relation: Mapping[str, Any]) -> dict[str, Any]:
        fields = tuple(str(value) for value in relation.get("fields", ()))
        profiles = tuple(str(value) for value in relation.get("profiles", ()))
        if self._fields != set(fields):
            raise StorageError(
                "compact_index_incomplete",
                "compact field set differs from the payload oracle",
            )
        if self._profiles != set(profiles):
            raise StorageError(
                "compact_index_incomplete",
                "compact exact profile set differs from the payload oracle",
            )
        actual_exact = tuple(relation.get("exact", ()))
        actual_tokens = tuple(relation.get("tokens", ()))
        if (
            self._expected_exact.state() != actual_exact
            or self._expected_tokens.state() != actual_tokens
        ):
            raise StorageError(
                "compact_index_incomplete",
                "compact postings differ from the independent payload oracle",
            )
        semantic_sha256 = hashlib.sha256(
            (
                self._expected_exact.hexdigest()
                + self._expected_tokens.hexdigest()
            ).encode("ascii")
        ).hexdigest()
        if relation.get("semantic_sha256") != semantic_sha256:
            raise StorageError(
                "compact_index_incomplete",
                "compact semantic digest is inconsistent",
            )
        return {
            "field_count": len(fields),
            "exact_entry_count": int(relation["exact_entry_count"]),
            "exact_posting_count": int(relation["exact_posting_count"]),
            "token_entry_count": int(relation["token_entry_count"]),
            "token_posting_count": int(relation["token_posting_count"]),
            "semantic_sha256": semantic_sha256,
        }

    def assert_equal(
        self,
        *,
        fields: Iterable[str],
        profiles: Iterable[str],
        exact: Iterable[tuple[str, str, str, tuple[int, ...]]],
        tokens: Iterable[tuple[str, str, tuple[int, ...]]],
        exact_blobs: Iterable[tuple[str, str, str, bytes]] | None = None,
        token_blobs: Iterable[tuple[str, str, bytes]] | None = None,
        digest_mode: str = "fast",
    ) -> dict[str, Any]:
        if digest_mode not in {"fast", "legacy"}:
            raise ValueError(f"unsupported semantic digest mode: {digest_mode}")
        field_order = tuple(str(value) for value in fields)
        profile_order = tuple(str(value) for value in profiles)
        if self._fields != set(field_order):
            raise StorageError(
                "compact_index_incomplete",
                "compact field set differs from the payload oracle",
            )
        if self._profiles != set(profile_order):
            raise StorageError(
                "compact_index_incomplete",
                "compact exact profile set differs from the payload oracle",
            )

        actual_exact = _RelationDigest()
        actual_tokens = _RelationDigest()
        exact_entry_count = 0
        exact_posting_count = 0
        token_entry_count = 0
        token_posting_count = 0

        if exact_blobs is not None:
            for profile, field, key, blob in exact_blobs:
                parts = (str(profile), str(field), str(key))
                exact_entry_count += 1
                exact_posting_count += self._consume_blob(
                    actual_exact,
                    kind="e",
                    parts=parts,
                    blob=bytes(blob),
                )
        else:
            for profile, field, key, postings in exact:
                parts = (str(profile), str(field), str(key))
                exact_entry_count += 1
                exact_posting_count += self._consume_postings(
                    actual_exact,
                    kind="e",
                    parts=parts,
                    postings=postings,
                )

        if token_blobs is not None:
            for field, token, blob in token_blobs:
                parts = (str(field), str(token))
                token_entry_count += 1
                token_posting_count += self._consume_blob(
                    actual_tokens,
                    kind="t",
                    parts=parts,
                    blob=bytes(blob),
                )
        else:
            for field, token, postings in tokens:
                parts = (str(field), str(token))
                token_entry_count += 1
                token_posting_count += self._consume_postings(
                    actual_tokens,
                    kind="t",
                    parts=parts,
                    postings=postings,
                )

        if (
            self._expected_exact.state() != actual_exact.state()
            or self._expected_tokens.state() != actual_tokens.state()
        ):
            raise StorageError(
                "compact_index_incomplete",
                "compact postings differ from the independent payload oracle",
            )
        semantic_sha256 = hashlib.sha256(
            (
                actual_exact.hexdigest()
                + actual_tokens.hexdigest()
            ).encode("ascii")
        ).hexdigest()
        return {
            "field_count": len(field_order),
            "exact_entry_count": exact_entry_count,
            "exact_posting_count": exact_posting_count,
            "token_entry_count": token_entry_count,
            "token_posting_count": token_posting_count,
            "semantic_sha256": semantic_sha256,
        }


class CompactSemanticAccumulator:
    """Independent semantic oracle fed during the canonical build pass.

    The production writer and this accumulator use separate normalization and
    posting code. Feeding both from the same canonical record stream avoids a
    second full decompression/replay of a large payload while retaining the
    independent exact/token differential gate.
    """

    # A larger bounded batch keeps the disposable scratch relation compact:
    # one SQLite blob stores all postings for a key in the batch.  It reduces
    # transaction and row-index overhead without making the oracle unbounded.
    _BATCH_SIZE = 32768

    def __init__(
        self,
        index_path: str | Path,
        *,
        schemas: dict[str, SchemaDescriptor | dict[str, Any]],
    ):
        self.schemas = schemas
        self.oracle_store = _SemanticOracleStore(index_path)
        self.payload_rows = 0
        self._batch: list[
            tuple[
                int,
                list[str],
                list[tuple[str, str, str]],
                list[tuple[str, str]],
            ]
        ] = []
        self._closed = False

    def add_record(
        self,
        record: dict[str, Any],
        *,
        field_values: Mapping[str, FieldValue] | None = None,
        indexable_fields: Iterable[tuple[Any, str]] | None = None,
    ) -> None:
        self.payload_rows += 1
        schema = _schema_for(self.schemas, str(record.get("schema_fp")))
        raw_fields = record.get("fields")
        if field_values is None and not isinstance(raw_fields, dict):
            raise IntegrityError(
                "invalid_payload",
                "compact semantic oracle found invalid payload fields",
            )
        exact_rows: list[tuple[str, str, str]] = []
        token_rows: list[tuple[str, str]] = []
        present_fields: list[str] = []
        if indexable_fields is None:
            fields = (
                (
                    field,
                    _wire_indexable_raw(
                        field_values[field.name]
                        if field_values is not None
                        else raw_fields.get(
                            field.name,
                            {"presence": "missing"},
                        )
                    ),
                )
                for field in schema.view.fields
            )
        else:
            fields = indexable_fields
        for field, raw in fields:
            if raw is None:
                continue
            present_fields.append(field.name)
            if field.exact_profile:
                exact_rows.append(
                    (
                        field.exact_profile,
                        field.name,
                        _oracle_exact_key(
                            field.exact_profile,
                            raw,
                        ),
                    )
                )
            token_rows.extend(
                (field.name, token)
                for token in _oracle_tokenize_text_set(raw)
            )
        self._batch.append(
            (
                self.payload_rows,
                present_fields,
                exact_rows,
                token_rows,
            )
        )
        if len(self._batch) >= self._BATCH_SIZE:
            self._flush()

    def _flush(self) -> None:
        if self._batch:
            self.oracle_store.insert_expected_records(self._batch)
            self._batch.clear()

    def finish(
        self,
        index_path: str | Path,
        *,
        segment_id: str,
        payload_sha256: str,
        payload_byte_length: int,
        index_sha256: str,
        index_byte_length: int,
        normalizer_version: str = COMPACT_ORACLE_NORMALIZER_VERSION,
        index_relation: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        try:
            self._flush()
            if index_relation is not None:
                index_rows = int(index_relation["row_count"])
                metrics = self.oracle_store.assert_relation(index_relation)
            else:
                index = CompactIndexReader(Path(index_path))
                try:
                    index_rows = int(index.row_count)
                    metrics = self.oracle_store.assert_equal(
                        fields=index.field_names,
                        profiles=index.profile_names,
                        exact=index.iter_exact_postings(),
                        tokens=index.iter_token_postings(),
                    )
                finally:
                    close = getattr(index, "close", None)
                    if close is not None:
                        close()
            if self.payload_rows != index_rows:
                raise StorageError(
                    "compact_index_incomplete",
                    "compact row count differs from the payload oracle",
                )
            return {
                "status": "verified",
                "method": COMPACT_SEMANTIC_METHOD,
                "normalizer_version": normalizer_version,
                "segment_id": segment_id,
                "row_count": self.payload_rows,
                **metrics,
                "payload_sha256": payload_sha256,
                "payload_byte_length": int(payload_byte_length),
                "index_sha256": index_sha256,
                "index_byte_length": int(index_byte_length),
            }
        finally:
            self.close()

    def close(self) -> None:
        if not self._closed:
            self._closed = True
            self.oracle_store.close()


def verify_compact_index_semantics(
    payload_path: str | Path,
    index_path: str | Path,
    *,
    schemas: dict[str, SchemaDescriptor | dict[str, Any]],
    segment_id: str,
    payload_sha256: str | None = None,
    payload_byte_length: int | None = None,
    index_sha256: str | None = None,
    index_byte_length: int | None = None,
    normalizer_version: str = COMPACT_ORACLE_NORMALIZER_VERSION,
    semantic_digest_mode: str = "fast",
) -> dict[str, Any]:
    """Compare every compact exact/token posting with an independent payload oracle.

    The production compact writer is not used to build the expected maps. The
    canonical payload is replayed through the schema and normalization contract,
    then compared against the decoded sidecar entries by semantic field name.
    """

    oracle_store = _SemanticOracleStore(index_path)
    payload_rows = 0
    expected_batch: list[
        tuple[
            int,
            list[str],
            list[tuple[str, str, str]],
            list[tuple[str, str]],
        ]
    ] = []
    try:
        with LCRReader(Path(payload_path)) as payload:
            for _, _, record in payload.iter_records():
                payload_rows += 1
                schema = _schema_for(schemas, str(record.get("schema_fp")))
                raw_fields = record.get("fields")
                if not isinstance(raw_fields, dict):
                    raise IntegrityError(
                        "invalid_payload",
                        "compact semantic oracle found invalid payload fields",
                    )
                exact_rows: list[tuple[str, str, str]] = []
                token_rows: list[tuple[str, str]] = []
                present_fields: list[str] = []
                for field in schema.view.fields:
                    field_value = FieldValue.from_json(
                        raw_fields.get(field.name, {"presence": "missing"})
                    )
                    if (
                        field_value.presence
                        not in {Presence.VALUE, Presence.LITERAL_NULL}
                        or field_value.raw is None
                    ):
                        continue
                    present_fields.append(field.name)
                    if field.exact_profile:
                        exact_rows.append(
                            (
                                field.exact_profile,
                                field.name,
                                _oracle_exact_key(
                                    field.exact_profile,
                                    field_value.raw,
                                ),
                            )
                        )
                    token_rows.extend(
                        (field.name, token)
                        for token in set(_oracle_tokenize_text(field_value.raw))
                    )
                expected_batch.append(
                    (
                        payload_rows,
                        present_fields,
                        exact_rows,
                        token_rows,
                    )
                )
                if len(expected_batch) >= CompactSemanticAccumulator._BATCH_SIZE:
                    oracle_store.insert_expected_records(expected_batch)
                    expected_batch.clear()

        if expected_batch:
            oracle_store.insert_expected_records(expected_batch)
            expected_batch.clear()

        index = CompactIndexReader(Path(index_path))
        try:
            index_rows = int(index.row_count)
            if semantic_digest_mode == "fast":
                actual_exact = ()
                actual_tokens = ()
                actual_exact_blobs = index.iter_exact_posting_blobs()
                actual_token_blobs = index.iter_token_posting_blobs()
            else:
                actual_exact = index.iter_exact_postings()
                actual_tokens = index.iter_token_postings()
                actual_exact_blobs = None
                actual_token_blobs = None
            metrics = oracle_store.assert_equal(
                fields=index.field_names,
                profiles=index.profile_names,
                exact=actual_exact,
                tokens=actual_tokens,
                exact_blobs=actual_exact_blobs,
                token_blobs=actual_token_blobs,
                digest_mode=semantic_digest_mode,
            )
            if metrics is None:
                metrics = oracle_store.semantic_metrics()
        finally:
            close = getattr(index, "close", None)
            if close is not None:
                close()

        if payload_rows != index_rows:
            raise StorageError(
                "compact_index_incomplete",
                "compact row count differs from the payload oracle",
            )
        proof: dict[str, Any] = {
            "status": "verified",
            "method": COMPACT_SEMANTIC_METHOD,
            "normalizer_version": normalizer_version,
            "segment_id": segment_id,
            "row_count": payload_rows,
            **metrics,
        }
    finally:
        oracle_store.close()
    if payload_sha256 is not None:
        proof["payload_sha256"] = payload_sha256
    if payload_byte_length is not None:
        proof["payload_byte_length"] = int(payload_byte_length)
    if index_sha256 is not None:
        proof["index_sha256"] = index_sha256
    if index_byte_length is not None:
        proof["index_byte_length"] = int(index_byte_length)
    return proof
