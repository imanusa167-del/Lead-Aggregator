from __future__ import annotations

import bisect
import hashlib
import mmap
import os
import struct
import zlib
from collections import OrderedDict, defaultdict
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping

from phase0.contract import (
    CityClause,
    ExactClause,
    FieldValue,
    PrefixClause,
    QueryPlan,
    TextClause,
    YearClause,
)
from phase0.planner import exact_key, tokenize_text_set

from .errors import IntegrityError
from .ids import canonical_json
from .io import write_all
from .schema import SchemaDescriptor
from .semantic_digest import RelationDigest, combined_digest


MAGIC = b"LIX4\x00"
VERSION = 2
LEGACY_VERSION = 1
FRAMED_VERSION = 3
_HEADER = struct.Struct(">5sBQI")
_DIGEST_BYTES = 16
_FRAMED_HEADER = struct.Struct(">5sBBHQQQIII19s")
_FRAME_HEADER = struct.Struct(">4sBBHQQII")
_DIRECTORY_HEADER = struct.Struct(">4sBBHII")
_DIRECTORY_ENTRY = struct.Struct(">BBHIIQQQQQII")
_FRAME_MAGIC = b"FRM3"
_DIRECTORY_MAGIC = b"DIR3"
_FRAME_META = 0
_FRAME_ROWS = 1
_FRAME_EXACT = 2
_FRAME_TOKEN = 3
_NO_ID = 0xFFFFFFFF
_ROW_FRAME_SIZE = 4096
_POSTING_FRAME_ENTRIES = 256
_MAX_FRAME_RAW = 64 * 1024 * 1024
_MAX_DIRECTORY_BYTES = 256 * 1024 * 1024


def _uvarint(value: int) -> bytes:
    if value < 0:
        raise ValueError("uvarint cannot encode a negative value")
    output = bytearray()
    while value >= 0x80:
        output.append((value & 0x7F) | 0x80)
        value >>= 7
    output.append(value)
    return bytes(output)


def _read_uvarint(data: bytes, position: int) -> tuple[int, int]:
    value = 0
    shift = 0
    while True:
        if position >= len(data) or shift > 63:
            raise IntegrityError("invalid_index", "compact index varint is invalid")
        byte = data[position]
        position += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, position
        shift += 7


def _bytes(value: bytes) -> bytes:
    return _uvarint(len(value)) + value


def _read_bytes(data: bytes, position: int) -> tuple[bytes, int]:
    length, position = _read_uvarint(data, position)
    end = position + length
    if end > len(data):
        raise IntegrityError("truncated_index", "compact index string is truncated")
    return data[position:end], end


def _front_code(previous: bytes, current: bytes) -> bytes:
    common = 0
    maximum = min(len(previous), len(current))
    while common < maximum and previous[common] == current[common]:
        common += 1
    suffix = current[common:]
    return _uvarint(common) + _bytes(suffix)


def _front_decode(
    previous: bytes,
    data: bytes,
    position: int,
) -> tuple[bytes, int]:
    common, position = _read_uvarint(data, position)
    suffix, position = _read_bytes(data, position)
    if common > len(previous):
        raise IntegrityError("invalid_index", "compact index front code is invalid")
    return previous[:common] + suffix, position


def _ordered_postings(values: int | list[int] | set[int] | tuple[int, ...]) -> tuple[int, ...]:
    if type(values) is int:
        return (values,)
    if isinstance(values, list):
        if len(values) < 2 or values[-2] < values[-1]:
            return tuple(values)
        return tuple(sorted(set(int(value) for value in values)))
    if isinstance(values, tuple) and all(
        left < right for left, right in zip(values, values[1:])
    ):
        return values
    return tuple(sorted(set(int(value) for value in values)))


def _encode_postings(
    values: int | list[int] | set[int] | tuple[int, ...],
) -> bytes:
    ordered = _ordered_postings(values)
    if not ordered:
        raise ValueError("a compact posting list cannot be empty")
    output = bytearray(_uvarint(len(ordered)))
    previous = 0
    for value in ordered:
        if value <= previous:
            raise ValueError("compact postings must be strictly increasing")
        output.extend(_uvarint(value - previous))
        previous = value
    return bytes(output)


def _decode_postings(data: bytes, position: int) -> tuple[tuple[int, ...], int]:
    count, position = _read_uvarint(data, position)
    values: list[int] = []
    previous = 0
    for _ in range(count):
        delta, position = _read_uvarint(data, position)
        if delta <= 0:
            raise IntegrityError("invalid_index", "compact posting delta is invalid")
        previous += delta
        values.append(previous)
    return tuple(values), position


def _canonical_digest(value: Any) -> bytes:
    text = str(value)
    if text.startswith("record-") and len(text) == 39:
        try:
            return bytes.fromhex(text[7:])
        except ValueError:
            pass
    return hashlib.sha256(text.encode("utf-8")).digest()[:_DIGEST_BYTES]


def _wire_indexable_raw(value: Any) -> str | None:
    """Validate the compact field wire shape without allocating a dataclass."""

    if isinstance(value, FieldValue):
        presence = value.presence.value
        raw = value.raw
    else:
        if type(value) is not dict:
            raise IntegrityError("invalid_payload", "compact field value is invalid")
        presence = value.get("presence")
        raw = value.get("raw")
        if not isinstance(presence, str):
            raise IntegrityError("invalid_payload", "compact field presence is invalid")
        if raw is not None and not isinstance(raw, str):
            raise IntegrityError("invalid_payload", "compact field raw value is invalid")
        if presence in {"value", "invalid", "literal_null"} and raw is None:
            raise IntegrityError("invalid_payload", "compact field raw value is missing")
        if presence not in {
            "missing",
            "null",
            "empty",
            "literal_null",
            "value",
            "invalid",
        }:
            raise IntegrityError("invalid_payload", "compact field presence is invalid")
    if raw is None or presence not in {"value", "literal_null"}:
        return None
    return raw


class CompactIndexBuilder:
    """Build one compressed, self-contained immutable index sidecar.

    The sidecar deliberately contains only integer row locators and compact
    dictionaries. Canonical values remain in the payload and are verified by
    the existing search service before a result is returned.
    """

    def __init__(
        self,
        path: str | Path,
        *,
        schemas: dict[str, SchemaDescriptor],
        wire_version: int = VERSION,
    ):
        if wire_version not in {VERSION, FRAMED_VERSION}:
            raise ValueError("unsupported compact wire version")
        self.path = Path(path)
        self.schemas = schemas
        self.wire_version = wire_version
        self.import_ids: list[str] = []
        self._import_numbers: dict[str, int] = {}
        self.field_names: list[str] = []
        self._field_numbers: dict[str, int] = {}
        self.rows: list[tuple[int, int, int, int]] = []
        # Most real-world tokens occur once. Keeping singleton postings as an
        # int avoids allocating one set object per unique token; repeated
        # values promote to a list and preserve append order.
        self.exact: dict[tuple[str, int, str], int | list[int]] = {}
        self.tokens: dict[tuple[int, str], int | list[int]] = {}

    def semantic_relation(self) -> dict[str, Any]:
        exact_digest = RelationDigest()
        token_digest = RelationDigest()
        exact_entry_count = 0
        exact_posting_count = 0
        token_entry_count = 0
        token_posting_count = 0
        for (profile, field_id, key), postings in self.exact.items():
            field_name = self.field_names[field_id]
            values = (
                (postings,)
                if type(postings) is int
                else postings
            )
            exact_entry_count += 1
            exact_digest.add_many(
                "e",
                (profile, field_name, key),
                values,
            )
            exact_posting_count += len(values)
        for (field_id, token), postings in self.tokens.items():
            field_name = self.field_names[field_id]
            values = (
                (postings,)
                if type(postings) is int
                else postings
            )
            token_entry_count += 1
            token_digest.add_many(
                "t",
                (field_name, token),
                values,
            )
            token_posting_count += len(values)
        profiles = tuple(
            sorted(
                {profile for profile, _field_id, _key in self.exact},
                key=lambda value: value.encode("utf-8"),
            )
        )
        return {
            "row_count": len(self.rows),
            "fields": tuple(self.field_names),
            "profiles": profiles,
            "exact": exact_digest.state(),
            "tokens": token_digest.state(),
            "exact_entry_count": exact_entry_count,
            "exact_posting_count": exact_posting_count,
            "token_entry_count": token_entry_count,
            "token_posting_count": token_posting_count,
            "semantic_sha256": combined_digest(
                exact_digest,
                token_digest,
            ),
        }

    @staticmethod
    def _append_posting(
        mapping: dict[Any, int | list[int]],
        key: Any,
        occurrence: int,
    ) -> None:
        previous = mapping.get(key)
        if previous is None:
            mapping[key] = occurrence
        elif type(previous) is int:
            if previous == occurrence:
                return
            mapping[key] = [previous, occurrence]
        else:
            if previous and previous[-1] == occurrence:
                return
            previous.append(occurrence)

    def _import_id(self, value: str) -> int:
        number = self._import_numbers.get(value)
        if number is not None:
            return number
        number = len(self.import_ids)
        self.import_ids.append(value)
        self._import_numbers[value] = number
        return number

    def _field_id(self, value: str) -> int:
        number = self._field_numbers.get(value)
        if number is not None:
            return number
        number = len(self.field_names)
        self.field_names.append(value)
        self._field_numbers[value] = number
        return number

    def add(
        self,
        record: dict[str, Any],
        payload_offset: int,
        payload_length: int,
        *,
        field_values: Mapping[str, FieldValue] | None = None,
        indexable_fields: Iterable[tuple[Any, str]] | None = None,
    ) -> None:
        import_id = str(record["import_id"])
        import_number = self._import_id(import_id)
        occurrence_key = len(self.rows) + 1
        self.rows.append(
            (
                import_number,
                int(record["row_ordinal"]),
                int(payload_offset),
                int(payload_length),
            )
        )
        schema_fp = str(record["schema_fp"])
        schema = self.schemas[schema_fp]
        if indexable_fields is None:
            fields = (
                (
                    field,
                    _wire_indexable_raw(
                        field_values[field.name]
                        if field_values is not None
                        else record["fields"].get(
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
            field_id = self._field_id(field.name)
            if field.exact_profile:
                self._append_posting(
                    self.exact,
                    (
                        field.exact_profile,
                        field_id,
                        exact_key(field.exact_profile, raw),
                    ),
                    occurrence_key,
                )
            for token in tokenize_text_set(raw):
                self._append_posting(
                    self.tokens,
                    (field_id, token),
                    occurrence_key,
                )

    def _encode_body(self) -> bytes:
        body = bytearray()
        body.extend(_uvarint(len(self.import_ids)))
        for value in self.import_ids:
            body.extend(_bytes(value.encode("utf-8")))
        body.extend(_uvarint(len(self.field_names)))
        for value in self.field_names:
            body.extend(_bytes(value.encode("utf-8")))

        body.extend(_uvarint(len(self.rows)))
        previous_offset = 0
        for import_number, row_ordinal, offset, length in self.rows:
            body.extend(_uvarint(import_number))
            body.extend(_uvarint(row_ordinal))
            body.extend(_uvarint(offset - previous_offset))
            body.extend(_uvarint(length))
            previous_offset = offset

        exact_groups: dict[
            tuple[str, int],
            list[tuple[str, int | list[int]]],
        ] = defaultdict(list)
        for (profile, field_id, key), postings in self.exact.items():
            exact_groups[(profile, field_id)].append((key, postings))
        body.extend(_uvarint(len(exact_groups)))
        for (profile, field_id), entries in sorted(exact_groups.items()):
            body.extend(_bytes(profile.encode("utf-8")))
            body.extend(_uvarint(field_id))
            ordered = sorted(entries, key=lambda item: item[0].encode("utf-8"))
            body.extend(_uvarint(len(ordered)))
            previous = b""
            for key, postings in ordered:
                encoded = key.encode("utf-8")
                body.extend(_front_code(previous, encoded))
                body.extend(_encode_postings(postings))
                previous = encoded

        token_groups: dict[
            int,
            list[tuple[str, int | list[int]]],
        ] = defaultdict(list)
        for (field_id, token), postings in self.tokens.items():
            token_groups[field_id].append((token, postings))
        body.extend(_uvarint(len(token_groups)))
        for field_id, entries in sorted(token_groups.items()):
            body.extend(_uvarint(field_id))
            ordered = sorted(entries, key=lambda item: item[0].encode("utf-8"))
            body.extend(_uvarint(len(ordered)))
            previous = b""
            for token, postings in ordered:
                encoded = token.encode("utf-8")
                body.extend(_front_code(previous, encoded))
                body.extend(_encode_postings(postings))
                previous = encoded
        return bytes(body)

    def finish(self) -> Path:
        if self.wire_version == FRAMED_VERSION:
            return self._finish_framed()
        body = self._encode_body()
        compressed = zlib.compress(body, 6)
        header = _HEADER.pack(MAGIC, VERSION, len(body), zlib.crc32(body) & 0xFFFFFFFF)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with self.path.open("wb") as handle:
            write_all(handle, header + compressed)
            handle.flush()
            os.fsync(handle.fileno())
        return self.path

    def _finish_framed(self) -> Path:
        return _write_framed_index(self)


def _framed_meta(builder: CompactIndexBuilder, profiles: list[str]) -> bytes:
    raw = bytearray()
    raw.extend(_uvarint(len(builder.import_ids)))
    for value in builder.import_ids:
        raw.extend(_bytes(value.encode("utf-8")))
    raw.extend(_uvarint(len(builder.field_names)))
    for value in builder.field_names:
        raw.extend(_bytes(value.encode("utf-8")))
    raw.extend(_uvarint(len(profiles)))
    for value in profiles:
        raw.extend(_bytes(value.encode("utf-8")))
    return bytes(raw)


def _write_framed_index(builder: CompactIndexBuilder) -> Path:
    """Write a block-addressable compact sidecar.

    The legacy compact format is one zlib stream and therefore has to be
    decoded in full before the first query. Version 3 keeps the same logical
    rows and postings, but compresses independent metadata, row, exact, and
    token frames. The directory is uncompressed and lives at EOF, so opening
    the reader only maps metadata and frame descriptors.
    """

    profiles = sorted(
        {profile for profile, _, _ in builder.exact},
        key=lambda value: value.encode("utf-8"),
    )
    profile_ids = {value: index for index, value in enumerate(profiles)}
    entries: list[dict[str, Any]] = []
    frame_id = 0
    builder.path.parent.mkdir(parents=True, exist_ok=True)

    def write_frame(
        handle: Any,
        *,
        kind: int,
        raw: bytes,
        item_count: int,
        profile_id: int = _NO_ID,
        field_id: int = _NO_ID,
        first_occurrence: int = 0,
        first_key: bytes = b"",
        last_key: bytes = b"",
    ) -> None:
        nonlocal frame_id
        if len(raw) > _MAX_FRAME_RAW:
            raise ValueError("framed compact block is too large")
        compressed = zlib.compress(raw, 6)
        offset = handle.tell()
        frame_header = _FRAME_HEADER.pack(
            _FRAME_MAGIC,
            kind,
            1,
            0,
            len(raw),
            len(compressed),
            zlib.crc32(raw) & 0xFFFFFFFF,
            frame_id,
        )
        write_all(handle, frame_header + compressed)
        entries.append(
            {
                "kind": kind,
                "profile_id": profile_id,
                "field_id": field_id,
                "first_occurrence": first_occurrence,
                "item_count": item_count,
                "frame_offset": offset,
                "frame_length": len(frame_header) + len(compressed),
                "raw_length": len(raw),
                "first_key": first_key,
                "last_key": last_key,
            }
        )
        frame_id += 1

    with builder.path.open("w+b") as handle:
        write_all(handle, b"\x00" * _FRAMED_HEADER.size)
        write_frame(
            handle,
            kind=_FRAME_META,
            raw=_framed_meta(builder, profiles),
            item_count=1,
        )

        for start in range(0, len(builder.rows), _ROW_FRAME_SIZE):
            chunk = builder.rows[start : start + _ROW_FRAME_SIZE]
            raw = bytearray(_uvarint(len(chunk)))
            previous_frame_offset = 0
            for import_number, row_ordinal, offset, length in chunk:
                raw.extend(_uvarint(import_number))
                raw.extend(_uvarint(row_ordinal))
                if previous_frame_offset == 0:
                    delta = offset
                else:
                    delta = offset - previous_frame_offset
                raw.extend(_uvarint(delta))
                raw.extend(_uvarint(length))
                previous_frame_offset = offset
            write_frame(
                handle,
                kind=_FRAME_ROWS,
                raw=bytes(raw),
                item_count=len(chunk),
                first_occurrence=start + 1,
            )

        exact_groups: dict[
            tuple[str, int],
            list[tuple[str, set[int]]],
        ] = defaultdict(list)
        for (profile, field_id, key), postings in builder.exact.items():
            exact_groups[(profile, field_id)].append((key, postings))
        for (profile, field_id), values in sorted(
            exact_groups.items(),
            key=lambda item: (item[0][0].encode("utf-8"), item[0][1]),
        ):
            ordered = sorted(values, key=lambda item: item[0].encode("utf-8"))
            for start in range(0, len(ordered), _POSTING_FRAME_ENTRIES):
                chunk = ordered[start : start + _POSTING_FRAME_ENTRIES]
                raw = bytearray(_uvarint(len(chunk)))
                previous = b""
                for key, postings in chunk:
                    encoded = key.encode("utf-8")
                    raw.extend(_front_code(previous, encoded))
                    raw.extend(_encode_postings(postings))
                    previous = encoded
                write_frame(
                    handle,
                    kind=_FRAME_EXACT,
                    raw=bytes(raw),
                    item_count=len(chunk),
                    profile_id=profile_ids[profile],
                    field_id=field_id,
                    first_key=chunk[0][0].encode("utf-8"),
                    last_key=chunk[-1][0].encode("utf-8"),
                )

        token_groups: dict[int, list[tuple[str, set[int]]]] = defaultdict(list)
        for (field_id, token), postings in builder.tokens.items():
            token_groups[field_id].append((token, postings))
        for field_id, values in sorted(token_groups.items()):
            ordered = sorted(values, key=lambda item: item[0].encode("utf-8"))
            for start in range(0, len(ordered), _POSTING_FRAME_ENTRIES):
                chunk = ordered[start : start + _POSTING_FRAME_ENTRIES]
                raw = bytearray(_uvarint(len(chunk)))
                previous = b""
                for token, postings in chunk:
                    encoded = token.encode("utf-8")
                    raw.extend(_front_code(previous, encoded))
                    raw.extend(_encode_postings(postings))
                    previous = encoded
                write_frame(
                    handle,
                    kind=_FRAME_TOKEN,
                    raw=bytes(raw),
                    item_count=len(chunk),
                    field_id=field_id,
                    first_key=chunk[0][0].encode("utf-8"),
                    last_key=chunk[-1][0].encode("utf-8"),
                )

        directory_offset = handle.tell()
        directory = bytearray(
            _DIRECTORY_HEADER.pack(
                _DIRECTORY_MAGIC,
                1,
                0,
                0,
                len(entries),
                0,
            )
        )
        for entry in entries:
            first_key = bytes(entry["first_key"])
            last_key = bytes(entry["last_key"])
            directory.extend(
                _DIRECTORY_ENTRY.pack(
                    int(entry["kind"]),
                    1,
                    0,
                    int(entry["profile_id"]),
                    int(entry["field_id"]),
                    int(entry["first_occurrence"]),
                    int(entry["item_count"]),
                    int(entry["frame_offset"]),
                    int(entry["frame_length"]),
                    int(entry["raw_length"]),
                    len(first_key),
                    len(last_key),
                )
            )
            directory.extend(first_key)
            directory.extend(last_key)
        if len(directory) > _MAX_DIRECTORY_BYTES:
            raise ValueError("framed compact directory is too large")
        write_all(handle, directory)
        directory_length = len(directory)
        directory_crc = zlib.crc32(directory) & 0xFFFFFFFF
        header_without_crc = _FRAMED_HEADER.pack(
            MAGIC,
            FRAMED_VERSION,
            0,
            _FRAMED_HEADER.size,
            directory_offset,
            directory_length,
            len(builder.rows),
            len(entries),
            directory_crc,
            0,
            b"\x00" * 19,
        )
        header_crc = zlib.crc32(header_without_crc) & 0xFFFFFFFF
        header = _FRAMED_HEADER.pack(
            MAGIC,
            FRAMED_VERSION,
            0,
            _FRAMED_HEADER.size,
            directory_offset,
            directory_length,
            len(builder.rows),
            len(entries),
            directory_crc,
            header_crc,
            b"\x00" * 19,
        )
        handle.seek(0)
        write_all(handle, header)
        handle.flush()
        os.fsync(handle.fileno())
    return builder.path


class _LegacyCompactIndexReader:
    def __init__(self, path: str | Path):
        self.path = Path(path)
        self._candidate_cache: OrderedDict[str, set[int]] = OrderedDict()
        try:
            raw = self.path.read_bytes()
            if len(raw) < _HEADER.size:
                raise IntegrityError("truncated_index", "compact index header is truncated")
            magic, version, body_length, checksum = _HEADER.unpack(raw[: _HEADER.size])
            if magic != MAGIC or version not in {LEGACY_VERSION, VERSION}:
                raise IntegrityError("invalid_index", "compact index header is invalid")
            try:
                body = zlib.decompress(raw[_HEADER.size :])
            except zlib.error as exc:
                raise IntegrityError("invalid_index", "compact index cannot be decompressed") from exc
            if len(body) != body_length or (zlib.crc32(body) & 0xFFFFFFFF) != checksum:
                raise IntegrityError("invalid_index", "compact index checksum is invalid")
            self.version = version
            self._parse(body, with_digest=version == LEGACY_VERSION)
        except IntegrityError:
            raise
        except (OSError, struct.error, UnicodeDecodeError) as exc:
            raise IntegrityError("invalid_index", "compact index could not be opened") from exc

    def _parse(self, data: bytes, *, with_digest: bool) -> None:
        position = 0
        import_count, position = _read_uvarint(data, position)
        self.import_ids: list[str] = []
        for _ in range(import_count):
            value, position = _read_bytes(data, position)
            self.import_ids.append(value.decode("utf-8"))
        field_count, position = _read_uvarint(data, position)
        self.field_names: list[str] = []
        self.field_ids: dict[str, int] = {}
        for field_id in range(field_count):
            value, position = _read_bytes(data, position)
            name = value.decode("utf-8")
            self.field_names.append(name)
            self.field_ids[name] = field_id

        row_count, position = _read_uvarint(data, position)
        self.row_count = row_count
        self.rows: list[tuple[int, int, int, int, bytes]] = []
        offset = 0
        for _ in range(row_count):
            import_number, position = _read_uvarint(data, position)
            row_ordinal, position = _read_uvarint(data, position)
            delta, position = _read_uvarint(data, position)
            payload_length, position = _read_uvarint(data, position)
            offset += delta
            digest = None
            if with_digest:
                end = position + _DIGEST_BYTES
                if end > len(data):
                    raise IntegrityError("truncated_index", "compact row digest is truncated")
                digest = data[position:end]
                position = end
            self.rows.append(
                (
                    import_number,
                    row_ordinal,
                    offset,
                    payload_length,
                    digest,
                )
            )
        if any(item[0] >= len(self.import_ids) for item in self.rows):
            raise IntegrityError("invalid_index", "compact row import reference is invalid")

        exact_group_count, position = _read_uvarint(data, position)
        self.exact: dict[tuple[str, int, str], tuple[int, ...]] = {}
        for _ in range(exact_group_count):
            profile_bytes, position = _read_bytes(data, position)
            profile = profile_bytes.decode("utf-8")
            field_id, position = _read_uvarint(data, position)
            if field_id >= len(self.field_names):
                raise IntegrityError("invalid_index", "compact exact field reference is invalid")
            entry_count, position = _read_uvarint(data, position)
            previous = b""
            for _ in range(entry_count):
                encoded, position = _front_decode(previous, data, position)
                postings, position = _decode_postings(data, position)
                self.exact[(profile, field_id, encoded.decode("utf-8"))] = postings
                previous = encoded

        token_group_count, position = _read_uvarint(data, position)
        self.tokens: dict[int, list[tuple[str, tuple[int, ...]]]] = {}
        for _ in range(token_group_count):
            field_id, position = _read_uvarint(data, position)
            if field_id >= len(self.field_names):
                raise IntegrityError("invalid_index", "compact token field reference is invalid")
            entry_count, position = _read_uvarint(data, position)
            previous = b""
            entries: list[tuple[str, tuple[int, ...]]] = []
            for _ in range(entry_count):
                encoded, position = _front_decode(previous, data, position)
                postings, position = _decode_postings(data, position)
                entries.append((encoded.decode("utf-8"), postings))
                previous = encoded
            self.tokens[field_id] = entries
        if position != len(data):
            raise IntegrityError("invalid_index", "compact index has trailing bytes")

    def row_at(self, occurrence_key: int) -> tuple[int, int, int, int, bytes | None]:
        if occurrence_key <= 0 or occurrence_key > self.row_count:
            raise IntegrityError("invalid_locator", "compact occurrence key is invalid")
        return self.rows[occurrence_key - 1]

    def iter_rows(self) -> Iterator[tuple[int, int, int, int, bytes | None]]:
        yield from self.rows

    def close(self) -> None:
        # Legacy readers own only Python memory. Keep this method so callers
        # can close both compact wire versions through one public seam.
        self._candidate_cache.clear()
        return None

    def _fields(self, names: tuple[str, ...]) -> list[int]:
        return [
            self.field_ids[name]
            for name in names
            if name in self.field_ids
        ]

    def _exact(
        self,
        profile: str,
        names: tuple[str, ...],
        key: str,
    ) -> set[int]:
        result: set[int] = set()
        for field_id in self._fields(names):
            result.update(self.exact.get((profile, field_id, key), ()))
        return result

    def _tokens(self, names: tuple[str, ...], term: str) -> set[int]:
        result: set[int] = set()
        for field_id in self._fields(names):
            entries = self.tokens.get(field_id, [])
            tokens = [item[0] for item in entries]
            index = bisect.bisect_left(tokens, term)
            if index < len(entries) and entries[index][0] == term:
                result.update(entries[index][1])
        return result

    def _prefix(self, names: tuple[str, ...], prefix: str) -> set[int]:
        result: set[int] = set()
        for field_id in self._fields(names):
            entries = self.tokens.get(field_id, [])
            tokens = [item[0] for item in entries]
            index = bisect.bisect_left(tokens, prefix)
            while index < len(entries) and entries[index][0].startswith(prefix):
                result.update(entries[index][1])
                index += 1
        return result

    def iter_exact_postings(
        self,
    ) -> Iterator[tuple[str, str, str, tuple[int, ...]]]:
        for (profile, field_id, key), postings in sorted(
            self.exact.items(),
            key=lambda item: (
                str(item[0][0]).encode("utf-8"),
                int(item[0][1]),
                str(item[0][2]).encode("utf-8"),
            ),
        ):
            if field_id < 0 or field_id >= len(self.field_names):
                raise IntegrityError(
                    "invalid_index",
                    "compact exact field reference is invalid",
                )
            yield profile, self.field_names[field_id], key, tuple(postings)

    def iter_token_postings(
        self,
    ) -> Iterator[tuple[str, str, tuple[int, ...]]]:
        for field_id in sorted(self.tokens):
            if field_id < 0 or field_id >= len(self.field_names):
                raise IntegrityError(
                    "invalid_index",
                    "compact token field reference is invalid",
                )
            for token, postings in self.tokens[field_id]:
                yield self.field_names[field_id], token, tuple(postings)

    def candidate_occ_keys(self, plan: QueryPlan) -> set[int] | None:
        cache_key = plan.fingerprint
        cached = self._candidate_cache.get(cache_key)
        if cached is not None:
            self._candidate_cache.move_to_end(cache_key)
            return cached
        candidates: set[int] | None = None
        for clause in plan.clauses:
            if isinstance(clause, ExactClause):
                if clause.profile == "text":
                    # Raw exact is deliberately not indexed: return None so the
                    # reader falls back to a canonical payload scan instead of
                    # silently returning zero candidates.
                    return None
                current = self._exact(clause.profile, clause.fields, clause.value)
            elif isinstance(clause, YearClause):
                current = self._exact("year", clause.fields, str(clause.year))
            elif isinstance(clause, CityClause):
                current = self._exact("city", clause.fields, clause.canonical)
            elif isinstance(clause, TextClause):
                current: set[int] | None = None
                for term in dict.fromkeys(clause.terms):
                    term_ids = self._tokens(clause.fields, term)
                    current = term_ids if current is None else current & term_ids
                current = current or set()
            elif isinstance(clause, PrefixClause):
                current = self._prefix(clause.fields, clause.prefix)
            else:
                return None
            candidates = current if candidates is None else candidates & current
        result = candidates or set()
        self._candidate_cache[cache_key] = result
        self._candidate_cache.move_to_end(cache_key)
        while len(self._candidate_cache) > 2:
            self._candidate_cache.popitem(last=False)
        return result


class _FramedCompactIndexReader:
    """Lazy reader for compact wire version 3.

    Only the directory and the small metadata frame are read at open. Row,
    exact, and token frames are decompressed on demand and checked with their
    own length and CRC. The mapped file is immutable for the lifetime of the
    generation lease.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.version = FRAMED_VERSION
        self._handle: Any | None = None
        self._mapped: mmap.mmap | None = None
        self._row_cache: tuple[int, list[tuple[int, int, int, int, None]]] | None = None
        self._candidate_cache: OrderedDict[str, set[int]] = OrderedDict()
        try:
            self._handle = self.path.open("rb")
            size = self.path.stat().st_size
            if size < _FRAMED_HEADER.size:
                raise IntegrityError("truncated_index", "compact framed header is truncated")
            self._mapped = mmap.mmap(
                self._handle.fileno(),
                0,
                access=mmap.ACCESS_READ,
            )
            self._parse_directory(size)
            meta = self._decode_frame(self._meta_entry)
            self._parse_meta(meta)
        except IntegrityError:
            self.close()
            raise
        except (OSError, ValueError, struct.error, UnicodeDecodeError) as exc:
            self.close()
            raise IntegrityError(
                "invalid_index",
                "compact framed index could not be opened",
            ) from exc

    def _bytes(self) -> bytes:
        if self._mapped is None:
            raise IntegrityError("invalid_index", "compact framed index is closed")
        return self._mapped

    def _parse_directory(self, file_size: int) -> None:
        data = self._bytes()
        (
            magic,
            version,
            flags,
            header_size,
            directory_offset,
            directory_length,
            row_count,
            frame_count,
            directory_crc,
            header_crc,
            reserved,
        ) = _FRAMED_HEADER.unpack(data[: _FRAMED_HEADER.size])
        if magic != MAGIC or version != FRAMED_VERSION:
            raise IntegrityError("invalid_index", "compact framed header is invalid")
        if flags != 0 or header_size != _FRAMED_HEADER.size or reserved != b"\x00" * 19:
            raise IntegrityError("invalid_index", "compact framed header flags are invalid")
        if directory_length > _MAX_DIRECTORY_BYTES:
            raise IntegrityError("invalid_index", "compact framed directory is too large")
        if (
            directory_offset < _FRAMED_HEADER.size
            or directory_offset + directory_length != file_size
        ):
            raise IntegrityError("invalid_index", "compact framed directory range is invalid")
        header_without_crc = _FRAMED_HEADER.pack(
            magic,
            version,
            flags,
            header_size,
            directory_offset,
            directory_length,
            row_count,
            frame_count,
            directory_crc,
            0,
            reserved,
        )
        if (zlib.crc32(header_without_crc) & 0xFFFFFFFF) != header_crc:
            raise IntegrityError("invalid_index", "compact framed header checksum is invalid")
        directory = bytes(data[directory_offset:file_size])
        if (zlib.crc32(directory) & 0xFFFFFFFF) != directory_crc:
            raise IntegrityError("invalid_index", "compact framed directory checksum is invalid")
        if len(directory) < _DIRECTORY_HEADER.size:
            raise IntegrityError("truncated_index", "compact framed directory is truncated")
        (
            directory_magic,
            directory_version,
            directory_flags,
            directory_reserved,
            entry_count,
            metadata_entry,
        ) = _DIRECTORY_HEADER.unpack(directory[: _DIRECTORY_HEADER.size])
        if (
            directory_magic != _DIRECTORY_MAGIC
            or directory_version != 1
            or directory_flags != 0
            or directory_reserved != 0
            or entry_count != frame_count
            or metadata_entry >= entry_count
        ):
            raise IntegrityError("invalid_index", "compact framed directory header is invalid")

        position = _DIRECTORY_HEADER.size
        entries: list[dict[str, Any]] = []
        for _ in range(entry_count):
            end = position + _DIRECTORY_ENTRY.size
            if end > len(directory):
                raise IntegrityError("truncated_index", "compact framed directory entry is truncated")
            (
                kind,
                codec,
                entry_flags,
                profile_id,
                field_id,
                first_occurrence,
                item_count,
                frame_offset,
                frame_length,
                raw_length,
                first_length,
                last_length,
            ) = _DIRECTORY_ENTRY.unpack(directory[position:end])
            position = end
            key_end = position + first_length + last_length
            if key_end > len(directory):
                raise IntegrityError("truncated_index", "compact framed directory key is truncated")
            first_key = directory[position : position + first_length]
            position += first_length
            last_key = directory[position : position + last_length]
            position = key_end
            if codec != 1 or entry_flags != 0:
                raise IntegrityError("invalid_index", "compact framed entry flags are invalid")
            if frame_offset < _FRAMED_HEADER.size or frame_length < _FRAME_HEADER.size:
                raise IntegrityError("invalid_index", "compact framed entry range is invalid")
            if frame_offset + frame_length > directory_offset:
                raise IntegrityError("invalid_index", "compact framed entry escapes directory")
            if raw_length > _MAX_FRAME_RAW:
                raise IntegrityError("invalid_index", "compact framed block is too large")
            if kind not in {_FRAME_META, _FRAME_ROWS, _FRAME_EXACT, _FRAME_TOKEN}:
                raise IntegrityError("invalid_index", "compact framed entry kind is invalid")
            entries.append(
                {
                    "kind": kind,
                    "profile_id": profile_id,
                    "field_id": field_id,
                    "first_occurrence": first_occurrence,
                    "item_count": item_count,
                    "frame_offset": frame_offset,
                    "frame_length": frame_length,
                    "raw_length": raw_length,
                    "first_key": first_key,
                    "last_key": last_key,
                }
            )
        if position != len(directory):
            raise IntegrityError("invalid_index", "compact framed directory has trailing bytes")
        ranges = sorted(
            (int(entry["frame_offset"]), int(entry["frame_length"]))
            for entry in entries
        )
        previous_end = _FRAMED_HEADER.size
        for offset, length in ranges:
            if offset < previous_end:
                raise IntegrityError("invalid_index", "compact framed blocks overlap")
            previous_end = offset + length
        self.row_count = int(row_count)
        self._entries = entries
        self._meta_entry = entries[metadata_entry]
        self._row_entries = [
            entry for entry in entries if entry["kind"] == _FRAME_ROWS
        ]
        self._row_starts = [
            int(entry["first_occurrence"]) - 1 for entry in self._row_entries
        ]
        self._exact_entries: dict[tuple[int, int], list[dict[str, Any]]] = defaultdict(list)
        self._token_entries: dict[int, list[dict[str, Any]]] = defaultdict(list)
        for entry in entries:
            if entry["kind"] == _FRAME_EXACT:
                self._exact_entries[
                    (int(entry["profile_id"]), int(entry["field_id"]))
                ].append(entry)
            elif entry["kind"] == _FRAME_TOKEN:
                self._token_entries[int(entry["field_id"])].append(entry)
        metadata_entries = [
            entry for entry in entries if entry["kind"] == _FRAME_META
        ]
        if len(metadata_entries) != 1 or self._meta_entry["kind"] != _FRAME_META:
            raise IntegrityError("invalid_index", "compact framed metadata count is invalid")
        if self._meta_entry["item_count"] != 1:
            raise IntegrityError("invalid_index", "compact framed metadata count is invalid")
        if sum(int(entry["item_count"]) for entry in self._row_entries) != self.row_count:
            raise IntegrityError("row_count_mismatch", "compact framed row count is invalid")

    def _decode_frame(self, entry: dict[str, Any]) -> bytes:
        data = self._bytes()
        offset = int(entry["frame_offset"])
        end = offset + int(entry["frame_length"])
        if end > len(data):
            raise IntegrityError("truncated_index", "compact framed block is truncated")
        header_end = offset + _FRAME_HEADER.size
        (
            magic,
            kind,
            codec,
            flags,
            raw_length,
            stored_length,
            checksum,
            _frame_id,
        ) = _FRAME_HEADER.unpack(data[offset:header_end])
        if (
            magic != _FRAME_MAGIC
            or kind != entry["kind"]
            or codec != 1
            or flags != 0
            or raw_length != entry["raw_length"]
            or stored_length + _FRAME_HEADER.size != entry["frame_length"]
        ):
            raise IntegrityError("invalid_index", "compact framed block header is invalid")
        compressed = bytes(data[header_end : header_end + stored_length])
        try:
            raw = zlib.decompress(compressed)
        except zlib.error as exc:
            raise IntegrityError("invalid_index", "compact framed block cannot be decompressed") from exc
        if len(raw) != raw_length or (zlib.crc32(raw) & 0xFFFFFFFF) != checksum:
            raise IntegrityError("invalid_index", "compact framed block checksum is invalid")
        return raw

    def _parse_meta(self, data: bytes) -> None:
        position = 0
        import_count, position = _read_uvarint(data, position)
        self.import_ids: list[str] = []
        for _ in range(import_count):
            value, position = _read_bytes(data, position)
            self.import_ids.append(value.decode("utf-8"))
        field_count, position = _read_uvarint(data, position)
        self.field_names: list[str] = []
        self.field_ids: dict[str, int] = {}
        for field_id in range(field_count):
            value, position = _read_bytes(data, position)
            name = value.decode("utf-8")
            if name in self.field_ids:
                raise IntegrityError("invalid_index", "compact framed field is duplicated")
            self.field_names.append(name)
            self.field_ids[name] = field_id
        profile_count, position = _read_uvarint(data, position)
        self.profile_names: list[str] = []
        self.profile_ids: dict[str, int] = {}
        for profile_id in range(profile_count):
            value, position = _read_bytes(data, position)
            name = value.decode("utf-8")
            if name in self.profile_ids:
                raise IntegrityError("invalid_index", "compact framed profile is duplicated")
            self.profile_names.append(name)
            self.profile_ids[name] = profile_id
        if position != len(data):
            raise IntegrityError("invalid_index", "compact framed metadata has trailing bytes")
        for entry in self._entries:
            if entry["kind"] in {_FRAME_EXACT, _FRAME_TOKEN}:
                if entry["field_id"] >= len(self.field_names):
                    raise IntegrityError("invalid_index", "compact framed field reference is invalid")
            if entry["kind"] == _FRAME_EXACT and entry["profile_id"] >= len(self.profile_names):
                raise IntegrityError("invalid_index", "compact framed profile reference is invalid")

    def _parse_rows(
        self,
        entry: dict[str, Any],
    ) -> list[tuple[int, int, int, int, None]]:
        raw = self._decode_frame(entry)
        count, position = _read_uvarint(raw, 0)
        if count != entry["item_count"]:
            raise IntegrityError("index_payload_mismatch", "compact framed row count is invalid")
        rows: list[tuple[int, int, int, int, None]] = []
        offset = 0
        for _ in range(count):
            import_number, position = _read_uvarint(raw, position)
            row_ordinal, position = _read_uvarint(raw, position)
            delta, position = _read_uvarint(raw, position)
            length, position = _read_uvarint(raw, position)
            if import_number >= len(self.import_ids) or delta < 0:
                raise IntegrityError("invalid_index", "compact framed row locator is invalid")
            offset += delta
            rows.append((import_number, row_ordinal, offset, length, None))
        if position != len(raw):
            raise IntegrityError("invalid_index", "compact framed row block has trailing bytes")
        return rows

    def row_at(self, occurrence_key: int) -> tuple[int, int, int, int, None]:
        if occurrence_key <= 0 or occurrence_key > self.row_count:
            raise IntegrityError("invalid_locator", "compact occurrence key is invalid")
        zero_based = occurrence_key - 1
        block_index = bisect.bisect_right(self._row_starts, zero_based) - 1
        if block_index < 0:
            raise IntegrityError("invalid_locator", "compact row block is missing")
        if self._row_cache is None or self._row_cache[0] != block_index:
            self._row_cache = (block_index, self._parse_rows(self._row_entries[block_index]))
        rows = self._row_cache[1]
        local = zero_based - self._row_starts[block_index]
        if local >= len(rows):
            raise IntegrityError("invalid_locator", "compact row locator is out of range")
        return rows[local]

    def iter_rows(self) -> Iterator[tuple[int, int, int, int, None]]:
        for entry in self._row_entries:
            yield from self._parse_rows(entry)

    def _fields(self, names: tuple[str, ...]) -> list[int]:
        return [self.field_ids[name] for name in names if name in self.field_ids]

    def _posting_entries(
        self,
        entry: dict[str, Any],
    ) -> list[tuple[str, tuple[int, ...]]]:
        raw = self._decode_frame(entry)
        count, position = _read_uvarint(raw, 0)
        if count != entry["item_count"]:
            raise IntegrityError("index_payload_mismatch", "compact framed posting count is invalid")
        previous = b""
        output: list[tuple[str, tuple[int, ...]]] = []
        for _ in range(count):
            encoded, position = _front_decode(previous, raw, position)
            if output and encoded <= previous:
                raise IntegrityError("invalid_index", "compact framed keys are not ordered")
            postings, position = _decode_postings(raw, position)
            if any(value > self.row_count for value in postings):
                raise IntegrityError("invalid_index", "compact framed posting locator is invalid")
            output.append((encoded.decode("utf-8"), postings))
            previous = encoded
        if position != len(raw):
            raise IntegrityError("invalid_index", "compact framed posting block has trailing bytes")
        return output

    def _posting_blob_entries(
        self,
        entry: dict[str, Any],
    ) -> list[tuple[str, bytes]]:
        """Decode posting frames without allocating occurrence tuples.

        The normal search path needs integer tuples.  The semantic differential
        gate only needs the sealed posting wire bytes plus structural checks,
        so keeping this as a separate adapter avoids paying both decode and
        re-encode costs during large imports.
        """

        raw = self._decode_frame(entry)
        count, position = _read_uvarint(raw, 0)
        if count != entry["item_count"]:
            raise IntegrityError(
                "index_payload_mismatch",
                "compact framed posting count is invalid",
            )
        previous = b""
        output: list[tuple[str, bytes]] = []
        for _ in range(count):
            encoded, position = _front_decode(previous, raw, position)
            if output and encoded <= previous:
                raise IntegrityError(
                    "invalid_index",
                    "compact framed keys are not ordered",
                )
            posting_start = position
            posting_count, position = _read_uvarint(raw, position)
            previous_occurrence = 0
            for _ in range(posting_count):
                delta, position = _read_uvarint(raw, position)
                if delta <= 0:
                    raise IntegrityError(
                        "invalid_index",
                        "compact posting delta is invalid",
                    )
                previous_occurrence += delta
                if previous_occurrence > self.row_count:
                    raise IntegrityError(
                        "invalid_index",
                        "compact posting locator is invalid",
                    )
            output.append(
                (encoded.decode("utf-8"), raw[posting_start:position])
            )
            previous = encoded
        if position != len(raw):
            raise IntegrityError(
                "invalid_index",
                "compact framed posting block has trailing bytes",
            )
        return output

    def _exact(self, profile: str, names: tuple[str, ...], key: str) -> set[int]:
        profile_id = self.profile_ids.get(profile)
        if profile_id is None:
            return set()
        encoded_key = key.encode("utf-8")
        result: set[int] = set()
        for field_id in self._fields(names):
            for entry in self._exact_entries.get((profile_id, field_id), []):
                if entry["first_key"] <= encoded_key <= entry["last_key"]:
                    for candidate, postings in self._posting_entries(entry):
                        if candidate == key:
                            result.update(postings)
                            break
        return result

    def _tokens(self, names: tuple[str, ...], term: str) -> set[int]:
        result: set[int] = set()
        encoded_term = term.encode("utf-8")
        for field_id in self._fields(names):
            for entry in self._token_entries.get(field_id, []):
                if entry["first_key"] <= encoded_term <= entry["last_key"]:
                    for candidate, postings in self._posting_entries(entry):
                        if candidate == term:
                            result.update(postings)
                            break
        return result

    def _prefix(self, names: tuple[str, ...], prefix: str) -> set[int]:
        result: set[int] = set()
        encoded_prefix = prefix.encode("utf-8")
        upper = encoded_prefix + b"\xff"
        for field_id in self._fields(names):
            for entry in self._token_entries.get(field_id, []):
                if entry["last_key"] < encoded_prefix:
                    continue
                if entry["first_key"] >= upper:
                    break
                for candidate, postings in self._posting_entries(entry):
                    if candidate.startswith(prefix):
                        result.update(postings)
        return result

    def iter_exact_postings(
        self,
    ) -> Iterator[tuple[str, str, str, tuple[int, ...]]]:
        seen: set[tuple[str, str, str]] = set()
        for (profile_id, field_id), entries in sorted(self._exact_entries.items()):
            if profile_id >= len(self.profile_names) or field_id >= len(self.field_names):
                raise IntegrityError(
                    "invalid_index",
                    "compact framed posting reference is invalid",
                )
            profile = self.profile_names[profile_id]
            field_name = self.field_names[field_id]
            for entry in entries:
                for key, postings in self._posting_entries(entry):
                    semantic_key = (profile, field_name, key)
                    if semantic_key in seen:
                        raise IntegrityError(
                            "invalid_index",
                            "compact framed exact key is duplicated",
                        )
                    seen.add(semantic_key)
                    yield profile, field_name, key, tuple(postings)

    def iter_token_postings(
        self,
    ) -> Iterator[tuple[str, str, tuple[int, ...]]]:
        seen: set[tuple[str, str]] = set()
        for field_id, entries in sorted(self._token_entries.items()):
            if field_id >= len(self.field_names):
                raise IntegrityError(
                    "invalid_index",
                    "compact framed token field reference is invalid",
                )
            field_name = self.field_names[field_id]
            for entry in entries:
                for token, postings in self._posting_entries(entry):
                    semantic_key = (field_name, token)
                    if semantic_key in seen:
                        raise IntegrityError(
                            "invalid_index",
                            "compact framed token key is duplicated",
                        )
                    seen.add(semantic_key)
                    yield field_name, token, tuple(postings)

    def iter_exact_posting_blobs(
        self,
    ) -> Iterator[tuple[str, str, str, bytes]]:
        seen: set[tuple[str, str, str]] = set()
        for (profile_id, field_id), entries in sorted(self._exact_entries.items()):
            if profile_id >= len(self.profile_names) or field_id >= len(self.field_names):
                raise IntegrityError(
                    "invalid_index",
                    "compact framed posting reference is invalid",
                )
            profile = self.profile_names[profile_id]
            field_name = self.field_names[field_id]
            for entry in entries:
                for key, postings in self._posting_blob_entries(entry):
                    semantic_key = (profile, field_name, key)
                    if semantic_key in seen:
                        raise IntegrityError(
                            "invalid_index",
                            "compact framed exact key is duplicated",
                        )
                    seen.add(semantic_key)
                    yield profile, field_name, key, postings

    def iter_token_posting_blobs(
        self,
    ) -> Iterator[tuple[str, str, bytes]]:
        seen: set[tuple[str, str]] = set()
        for field_id, entries in sorted(self._token_entries.items()):
            if field_id >= len(self.field_names):
                raise IntegrityError(
                    "invalid_index",
                    "compact framed posting reference is invalid",
                )
            field_name = self.field_names[field_id]
            for entry in entries:
                for token, postings in self._posting_blob_entries(entry):
                    semantic_key = (field_name, token)
                    if semantic_key in seen:
                        raise IntegrityError(
                            "invalid_index",
                            "compact framed token key is duplicated",
                        )
                    seen.add(semantic_key)
                    yield field_name, token, postings

    def validate_all_frames(self) -> None:
        for entry in self._entries:
            if entry["kind"] == _FRAME_ROWS:
                self._parse_rows(entry)
            elif entry["kind"] in {_FRAME_EXACT, _FRAME_TOKEN}:
                self._posting_entries(entry)

    def candidate_occ_keys(self, plan: QueryPlan) -> set[int] | None:
        cache_key = plan.fingerprint
        cached = self._candidate_cache.get(cache_key)
        if cached is not None:
            self._candidate_cache.move_to_end(cache_key)
            return cached
        candidates: set[int] | None = None
        for clause in plan.clauses:
            if isinstance(clause, ExactClause):
                if clause.profile == "text":
                    return None
                current = self._exact(clause.profile, clause.fields, clause.value)
            elif isinstance(clause, YearClause):
                current = self._exact("year", clause.fields, str(clause.year))
            elif isinstance(clause, CityClause):
                current = self._exact("city", clause.fields, clause.canonical)
            elif isinstance(clause, TextClause):
                current: set[int] | None = None
                for term in dict.fromkeys(clause.terms):
                    term_ids = self._tokens(clause.fields, term)
                    current = term_ids if current is None else current & term_ids
                current = current or set()
            elif isinstance(clause, PrefixClause):
                current = self._prefix(clause.fields, clause.prefix)
            else:
                return None
            candidates = current if candidates is None else candidates & current
        result = candidates or set()
        self._candidate_cache[cache_key] = result
        self._candidate_cache.move_to_end(cache_key)
        while len(self._candidate_cache) > 2:
            self._candidate_cache.popitem(last=False)
        return result

    def close(self) -> None:
        self._candidate_cache.clear()
        if self._mapped is not None:
            self._mapped.close()
            self._mapped = None
        if self._handle is not None:
            self._handle.close()
            self._handle = None


def _compact_wire_version(path: str | Path) -> int:
    try:
        with Path(path).open("rb") as handle:
            prefix = handle.read(6)
        if len(prefix) < 6 or prefix[:5] != MAGIC:
            raise IntegrityError("invalid_index", "compact index magic is invalid")
        return int(prefix[5])
    except OSError as exc:
        raise IntegrityError("invalid_index", "compact index could not be opened") from exc


class CompactIndexReader:
    """Compatibility factory for eager v1/v2 and lazy v3 compact readers."""

    def __new__(cls, path: str | Path) -> Any:
        if _compact_wire_version(path) == FRAMED_VERSION:
            return _FramedCompactIndexReader(path)
        return _LegacyCompactIndexReader(path)
