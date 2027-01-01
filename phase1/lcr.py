from __future__ import annotations

import bisect
import hashlib
import json
import os
import struct
import threading
import zlib
from collections import OrderedDict
from pathlib import Path
from typing import Any, Iterator

from .errors import IntegrityError
from .ids import canonical_json
from .io import write_all


MAGIC = b"LCR1\x00"
MAGIC2 = b"LCR2\x00"
MAGIC_BROTLI = b"LCRB\x00"
MAGIC_COLUMNAR = b"LCRX\x00"
MAX_FRAME_BYTES = 64 * 1024 * 1024
DEFAULT_BLOCK_TARGET = 1 << 20
SERVING_BROTLI_BLOCK_TARGET = 32 * 1024 * 1024

# LCR2 stores the canonical record stream as independently compressed blocks.
# On disk: MAGIC2, then per block a header (uncompressed_len, compressed_len)
# followed by the zlib-compressed concatenation of frames. Frames keep the
# LCR1 shape: 8-byte big-endian length prefix + canonical JSON body.
# At the end of the file: a block table of (logical_start, physical_offset,
# compressed_len, uncompressed_len) entries, then a footer with the table
# byte length and MAGIC2. Records reference frames by *logical* offset, the
# position of the frame inside the uncompressed stream (0-based, no magic).
# Legacy LCR1 files keep physical offsets; the reader auto-detects by magic.
_BLOCK_HEADER = struct.Struct(">II")
_BROTLI_BLOCK_HEADER = struct.Struct(">III")
_COLUMNAR_BLOCK_HEADER = struct.Struct(">IIII")
_BLOCK_ENTRY = struct.Struct(">QQII")
_TABLE_LENGTH = struct.Struct(">I")
_BLOCK_CACHE_LIMIT = 64 * 1024 * 1024
_BLOCK_CACHE_LOCK = threading.RLock()
_BLOCK_CACHE: OrderedDict[tuple[str, int], bytes] = OrderedDict()
_BLOCK_CACHE_BYTES = 0

_TAG_NONE = 0
_TAG_FALSE = 1
_TAG_TRUE = 2
_TAG_INT = 3
_TAG_FLOAT = 4
_TAG_STRING = 5
_TAG_BYTES = 6
_TAG_LIST = 7
_TAG_DICT = 8


def _append_uvarint(output: bytearray, value: int) -> None:
    if value < 0:
        raise ValueError("uvarint cannot encode a negative value")
    while value >= 0x80:
        output.append((value & 0x7F) | 0x80)
        value >>= 7
    output.append(value)


def _read_uvarint(data: bytes, position: int) -> tuple[int, int]:
    value = 0
    shift = 0
    while True:
        if position >= len(data) or shift > 63:
            raise IntegrityError(
                "invalid_payload",
                "columnar payload varint is invalid",
            )
        byte = data[position]
        position += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, position
        shift += 7


def _zigzag_encode(value: int) -> int:
    return value * 2 if value >= 0 else (-value * 2) - 1


def _zigzag_decode(value: int) -> int:
    return value // 2 if value % 2 == 0 else -((value // 2) + 1)


def _collect_strings(value: Any, output: set[str]) -> None:
    if isinstance(value, str):
        output.add(value)
    elif isinstance(value, dict):
        for key, nested in value.items():
            if isinstance(key, str):
                output.add(key)
            else:
                _collect_strings(key, output)
            _collect_strings(nested, output)
    elif isinstance(value, (list, tuple)):
        for nested in value:
            _collect_strings(nested, output)


def _encode_binary_value(
    value: Any,
    strings: dict[str, int],
    output: bytearray,
) -> None:
    if value is None:
        output.append(_TAG_NONE)
    elif value is False:
        output.append(_TAG_FALSE)
    elif value is True:
        output.append(_TAG_TRUE)
    elif isinstance(value, int):
        output.append(_TAG_INT)
        _append_uvarint(output, _zigzag_encode(value))
    elif isinstance(value, float):
        output.append(_TAG_FLOAT)
        output.extend(struct.pack(">d", value))
    elif isinstance(value, str):
        output.append(_TAG_STRING)
        _append_uvarint(output, strings[value])
    elif isinstance(value, bytes):
        output.append(_TAG_BYTES)
        _append_uvarint(output, len(value))
        output.extend(value)
    elif isinstance(value, (list, tuple)):
        output.append(_TAG_LIST)
        _append_uvarint(output, len(value))
        for nested in value:
            _encode_binary_value(nested, strings, output)
    elif isinstance(value, dict):
        output.append(_TAG_DICT)
        items = list(value.items())
        if all(isinstance(key, str) for key, _ in items):
            items.sort(key=lambda item: str(item[0]).encode("utf-8"))
        _append_uvarint(output, len(items))
        for key, nested in items:
            _encode_binary_value(key, strings, output)
            _encode_binary_value(nested, strings, output)
    else:
        raise IntegrityError(
            "invalid_payload",
            f"columnar payload cannot encode value type {type(value).__name__}",
        )


def _decode_binary_value(
    data: bytes,
    position: int,
    strings: tuple[str, ...],
) -> tuple[Any, int]:
    if position >= len(data):
        raise IntegrityError("truncated_payload", "columnar value tag is truncated")
    tag = data[position]
    position += 1
    if tag == _TAG_NONE:
        return None, position
    if tag == _TAG_FALSE:
        return False, position
    if tag == _TAG_TRUE:
        return True, position
    if tag == _TAG_INT:
        value, position = _read_uvarint(data, position)
        return _zigzag_decode(value), position
    if tag == _TAG_FLOAT:
        end = position + 8
        if end > len(data):
            raise IntegrityError("truncated_payload", "columnar float is truncated")
        return struct.unpack(">d", data[position:end])[0], end
    if tag == _TAG_STRING:
        index, position = _read_uvarint(data, position)
        if index >= len(strings):
            raise IntegrityError("invalid_payload", "columnar string reference is invalid")
        return strings[index], position
    if tag == _TAG_BYTES:
        length, position = _read_uvarint(data, position)
        end = position + length
        if end > len(data):
            raise IntegrityError("truncated_payload", "columnar bytes are truncated")
        return data[position:end], end
    if tag == _TAG_LIST:
        count, position = _read_uvarint(data, position)
        result: list[Any] = []
        for _ in range(count):
            nested, position = _decode_binary_value(data, position, strings)
            result.append(nested)
        return result, position
    if tag == _TAG_DICT:
        count, position = _read_uvarint(data, position)
        result: dict[Any, Any] = {}
        for _ in range(count):
            key, position = _decode_binary_value(data, position, strings)
            nested, position = _decode_binary_value(data, position, strings)
            try:
                result[key] = nested
            except TypeError as exc:
                raise IntegrityError(
                    "invalid_payload",
                    "columnar dictionary key is not hashable",
                ) from exc
        return result, position
    raise IntegrityError("invalid_payload", "columnar value tag is invalid")


def _encode_columnar_block(records: list[dict[str, Any]]) -> bytes:
    strings: set[str] = set()
    for record in records:
        _collect_strings(record, strings)
    ordered_strings = tuple(sorted(strings, key=lambda value: value.encode("utf-8")))
    string_numbers = {
        value: index for index, value in enumerate(ordered_strings)
    }
    output = bytearray()
    _append_uvarint(output, len(ordered_strings))
    for value in ordered_strings:
        encoded = value.encode("utf-8")
        _append_uvarint(output, len(encoded))
        output.extend(encoded)
    _append_uvarint(output, len(records))
    for record in records:
        encoded_record = bytearray()
        _encode_binary_value(record, string_numbers, encoded_record)
        if len(encoded_record) > MAX_FRAME_BYTES:
            raise IntegrityError(
                "record_too_large",
                "columnar record exceeds frame limit",
            )
        _append_uvarint(output, len(encoded_record))
        output.extend(encoded_record)
    return bytes(output)


def _decode_columnar_block(
    data: bytes,
    expected_rows: int,
) -> list[tuple[int, dict[str, Any]]]:
    position = 0
    string_count, position = _read_uvarint(data, position)
    strings: list[str] = []
    for _ in range(string_count):
        length, position = _read_uvarint(data, position)
        end = position + length
        if end > len(data):
            raise IntegrityError("truncated_payload", "columnar dictionary is truncated")
        try:
            strings.append(data[position:end].decode("utf-8"))
        except UnicodeDecodeError as exc:
            raise IntegrityError(
                "invalid_payload",
                "columnar dictionary contains invalid UTF-8",
            ) from exc
        position = end
    row_count, position = _read_uvarint(data, position)
    if row_count != expected_rows:
        raise IntegrityError("invalid_payload", "columnar row count is invalid")
    result: list[tuple[int, dict[str, Any]]] = []
    string_tuple = tuple(strings)
    for _ in range(row_count):
        frame_length, position = _read_uvarint(data, position)
        end = position + frame_length
        if end > len(data):
            raise IntegrityError("truncated_payload", "columnar record is truncated")
        record, record_position = _decode_binary_value(
            data[position:end],
            0,
            string_tuple,
        )
        if record_position != frame_length or not isinstance(record, dict):
            raise IntegrityError("invalid_payload", "columnar record is invalid")
        result.append((frame_length, record))
        position = end
    if position != len(data):
        raise IntegrityError("invalid_payload", "columnar block has trailing bytes")
    return result


def payload_format_for_path(path: str | Path) -> str:
    with Path(path).open("rb") as handle:
        magic = handle.read(len(MAGIC))
    if magic == MAGIC:
        return "lcr1-plain"
    if magic == MAGIC2:
        return "lcr2-blocked-zlib"
    if magic == MAGIC_BROTLI:
        return "lcrb-blocked-brotli"
    if magic == MAGIC_COLUMNAR:
        return "lcrx-columnar-brotli"
    raise IntegrityError("invalid_payload", "LCR magic header is invalid")


def _write_all(handle: Any, data: bytes) -> None:
    write_all(handle, data)


class LCRWriter:
    """Length-delimited, row-authoritative canonical record stream.

    Writes the compressed LCR2 container. Records are appended as frames;
    frames accumulate into blocks of roughly ``block_target`` uncompressed
    bytes and each block is sealed with zlib when full (and once at close).
    """

    def __init__(
        self,
        path: str | Path,
        *,
        block_target: int = DEFAULT_BLOCK_TARGET,
        compression: str = "zlib",
    ):
        if block_target <= 0:
            raise ValueError("block_target must be positive")
        if compression not in {"zlib", "brotli", "columnar-brotli"}:
            raise ValueError(
                "compression must be zlib, brotli, or columnar-brotli"
            )
        if compression in {"brotli", "columnar-brotli"}:
            try:
                import brotli
            except ImportError as exc:
                raise IntegrityError(
                    "payload_codec_unavailable",
                    "Brotli payload support requires the brotli package",
                ) from exc
            self._compress = lambda value: brotli.compress(value, quality=5)
            self._magic = (
                MAGIC_COLUMNAR
                if compression == "columnar-brotli"
                else MAGIC_BROTLI
            )
        else:
            self._compress = lambda value: zlib.compress(value, 6)
            self._magic = MAGIC2
        self.compression = compression
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.block_target = block_target
        self.handle = self.path.open("wb")
        self.digest = hashlib.sha256()
        self._write(self._magic)
        self.count = 0
        self._buffer = bytearray()
        self._blocks: list[tuple[int, int, int, int]] = []
        self._logical_length = 0
        self._block_logical_start = 0
        self._columnar_records: list[dict[str, Any]] = []
        self._columnar_rows_per_block = max(
            64,
            min(2048, block_target // 4096),
        )

    def _write(self, data: bytes) -> None:
        _write_all(self.handle, data)
        self.digest.update(data)

    def _seal_block(self) -> None:
        if self.compression == "columnar-brotli":
            self._seal_columnar_block()
            return
        if not self._buffer:
            return
        uncompressed = bytes(self._buffer)
        compressed = self._compress(uncompressed)
        physical = self.handle.tell()
        if self.compression == "brotli":
            self._write(
                _BROTLI_BLOCK_HEADER.pack(
                    len(uncompressed),
                    len(compressed),
                    zlib.crc32(uncompressed) & 0xFFFFFFFF,
                )
            )
        else:
            self._write(_BLOCK_HEADER.pack(len(uncompressed), len(compressed)))
        self._write(compressed)
        self._blocks.append(
            (self._block_logical_start, physical, len(compressed), len(uncompressed))
        )
        self._block_logical_start += len(uncompressed)
        self._buffer = bytearray()

    def _seal_columnar_block(self) -> None:
        if not self._columnar_records:
            return
        uncompressed = _encode_columnar_block(self._columnar_records)
        compressed = self._compress(uncompressed)
        physical = self.handle.tell()
        self._write(
            _COLUMNAR_BLOCK_HEADER.pack(
                len(uncompressed),
                len(compressed),
                zlib.crc32(uncompressed) & 0xFFFFFFFF,
                len(self._columnar_records),
            )
        )
        self._write(compressed)
        self._blocks.append(
            (
                self._block_logical_start,
                physical,
                len(compressed),
                len(uncompressed),
            )
        )
        self._block_logical_start += len(uncompressed)
        self._columnar_records = []

    def append(self, record: dict[str, Any]) -> tuple[int, int]:
        if self.compression == "columnar-brotli":
            offset = self.count
            self._columnar_records.append(record)
            self.count += 1
            if len(self._columnar_records) >= self._columnar_rows_per_block:
                self._seal_block()
            return offset, 0
        body = canonical_json(record).encode("utf-8")
        if len(body) > MAX_FRAME_BYTES:
            raise IntegrityError("record_too_large", "canonical record exceeds frame limit")
        frame = struct.pack(">Q", len(body)) + body
        offset = self._logical_length
        self._buffer.extend(frame)
        self._logical_length += len(frame)
        self.count += 1
        if len(self._buffer) >= self.block_target:
            self._seal_block()
        return offset, len(frame)

    def close(self) -> tuple[int, str]:
        self._seal_block()
        table = bytearray()
        for entry in self._blocks:
            table.extend(_BLOCK_ENTRY.pack(*entry))
        self._write(bytes(table))
        self._write(_TABLE_LENGTH.pack(len(table)))
        self._write(self._magic)
        self.handle.flush()
        os.fsync(self.handle.fileno())
        self.handle.close()
        return self.count, self.digest.hexdigest()

    def __enter__(self) -> "LCRWriter":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        if not self.handle.closed:
            if exc_type is None:
                self.close()
            else:
                self.handle.close()


class LCRReader:
    """Reads LCR1 (legacy plain) and LCR2 (blocked zlib) payload files.

    The container version is auto-detected from the magic header, so
    generations written by older builds stay readable.
    """

    def __init__(self, path: str | Path):
        self.path = Path(path)
        self.handle = self.path.open("rb")
        magic = self.handle.read(len(MAGIC))
        if magic == MAGIC:
            self._version = 1
            self._blocks: list[tuple[int, int, int, int]] = []
            self._block_starts: list[int] = []
            return
        if magic == MAGIC_COLUMNAR:
            self._version = 3
            self._compression = "columnar-brotli"
            self._magic = magic
            try:
                import brotli
            except ImportError as exc:
                self.handle.close()
                raise IntegrityError(
                    "payload_codec_unavailable",
                    "Brotli payload support requires the brotli package",
                ) from exc
            self._decompress = brotli.decompress
            self._init_block_table()
            return
        if magic not in {MAGIC2, MAGIC_BROTLI}:
            self.handle.close()
            raise IntegrityError("invalid_payload", "LCR magic header is invalid")
        self._version = 2
        self._compression = "brotli" if magic == MAGIC_BROTLI else "zlib"
        self._magic = magic
        if self._compression == "brotli":
            try:
                import brotli
            except ImportError as exc:
                self.handle.close()
                raise IntegrityError(
                    "payload_codec_unavailable",
                    "Brotli payload support requires the brotli package",
                ) from exc
            self._decompress = brotli.decompress
        else:
            self._decompress = zlib.decompress
        self._init_block_table()

    def _init_block_table(self) -> None:
        size = self.path.stat().st_size
        footer_len = _TABLE_LENGTH.size + len(self._magic)
        if size < len(self._magic) + footer_len:
            self.handle.close()
            raise IntegrityError("truncated_payload", "LCR2 file is too small for its footer")
        self.handle.seek(size - footer_len)
        footer = self.handle.read(footer_len)
        if len(footer) != footer_len or footer[_TABLE_LENGTH.size :] != self._magic:
            self.handle.close()
            raise IntegrityError("invalid_payload", "LCR2 footer is invalid")
        (table_length,) = _TABLE_LENGTH.unpack(footer[: _TABLE_LENGTH.size])
        if table_length % _BLOCK_ENTRY.size != 0:
            self.handle.close()
            raise IntegrityError("invalid_payload", "LCR2 block table is misaligned")
        table_start = size - footer_len - table_length
        if table_start < len(self._magic):
            self.handle.close()
            raise IntegrityError("invalid_payload", "LCR2 block table is out of range")
        self.handle.seek(table_start)
        table = self.handle.read(table_length)
        if len(table) != table_length:
            self.handle.close()
            raise IntegrityError("truncated_payload", "LCR2 block table is truncated")
        self._blocks = []
        for position in range(0, table_length, _BLOCK_ENTRY.size):
            self._blocks.append(
                _BLOCK_ENTRY.unpack(table[position : position + _BLOCK_ENTRY.size])
            )
        expected_logical_start = 0
        previous_physical_end = len(self._magic)
        header_size = (
            _COLUMNAR_BLOCK_HEADER.size
            if self._version == 3
            else (
                _BROTLI_BLOCK_HEADER.size
                if self._compression == "brotli"
                else _BLOCK_HEADER.size
            )
        )
        if self._version == 2 and self._compression == "brotli":
            candidates = (
                _BROTLI_BLOCK_HEADER.size,
                _BLOCK_HEADER.size,
            )
            valid_candidates = []
            for candidate in candidates:
                previous_end = len(self._magic)
                valid = True
                for _logical, physical, compressed_len, _raw_len in self._blocks:
                    if (
                        physical < previous_end
                        or physical + candidate + compressed_len > table_start
                    ):
                        valid = False
                        break
                    previous_end = physical + candidate + compressed_len
                if valid:
                    valid_candidates.append(candidate)
            if not valid_candidates:
                self.handle.close()
                raise IntegrityError(
                    "invalid_payload",
                    "Brotli block headers are not ordered",
                )
            header_size = valid_candidates[0]
            self._brotli_header_size = header_size
        self._columnar_row_starts: list[int] = []
        row_start = 0
        for logical_start, physical, compressed_len, uncompressed_len in self._blocks:
            if logical_start != expected_logical_start:
                self.handle.close()
                raise IntegrityError(
                    "invalid_payload",
                    "LCR2 block table is not logically contiguous",
                )
            if compressed_len <= 0 or uncompressed_len <= 0:
                self.handle.close()
                raise IntegrityError(
                    "invalid_payload",
                    "LCR2 block lengths are invalid",
                )
            if physical < previous_physical_end:
                self.handle.close()
                raise IntegrityError(
                    "invalid_payload",
                    "LCR2 physical blocks are not ordered",
                )
            physical_end = physical + header_size + compressed_len
            if physical_end > table_start:
                self.handle.close()
                raise IntegrityError(
                    "invalid_payload",
                    "LCR2 physical block overlaps its table",
                )
            expected_logical_start += uncompressed_len
            previous_physical_end = physical_end
            if self._version == 3:
                self.handle.seek(physical)
                header = self.handle.read(header_size)
                if len(header) != header_size:
                    self.handle.close()
                    raise IntegrityError(
                        "truncated_payload",
                        "columnar block header is truncated",
                    )
                raw_length, compressed_length, _checksum, row_count = (
                    _COLUMNAR_BLOCK_HEADER.unpack(header)
                )
                if (
                    raw_length != uncompressed_len
                    or compressed_length != compressed_len
                    or row_count <= 0
                ):
                    self.handle.close()
                    raise IntegrityError(
                        "invalid_payload",
                        "columnar block header does not match its table",
                    )
                self._columnar_row_starts.append(row_start)
                row_start += row_count
        if self._version == 3:
            self._columnar_row_count = row_start
        self._block_starts = [entry[0] for entry in self._blocks]
        self._cache_index: int | None = None
        self._cache_data: bytes = b""
        self._cache_rows: list[tuple[int, dict[str, Any]]] = []

    def _read_block(self, index: int) -> bytes:
        if self._cache_index == index and self._cache_data:
            return self._cache_data
        logical_start, physical, compressed_len, uncompressed_len = self._blocks[index]
        cache_key = (str(self.path.resolve()), index)
        with _BLOCK_CACHE_LOCK:
            cached = _BLOCK_CACHE.get(cache_key)
            if cached is not None:
                _BLOCK_CACHE.move_to_end(cache_key)
                self._cache_index = index
                self._cache_data = cached if len(cached) <= (1 << 20) else b""
                return cached
        self.handle.seek(physical)
        header_size = (
            _COLUMNAR_BLOCK_HEADER.size
            if self._version == 3
            else (
                getattr(self, "_brotli_header_size", _BROTLI_BLOCK_HEADER.size)
                if self._compression == "brotli"
                else _BLOCK_HEADER.size
            )
        )
        header = self.handle.read(header_size)
        if len(header) != header_size:
            raise IntegrityError("truncated_payload", "LCR2 block header is truncated")
        if self._version == 3:
            (
                header_uncompressed,
                header_compressed,
                checksum,
                _row_count,
            ) = _COLUMNAR_BLOCK_HEADER.unpack(header)
        elif self._compression == "brotli" and header_size == _BROTLI_BLOCK_HEADER.size:
            header_uncompressed, header_compressed, checksum = (
                _BROTLI_BLOCK_HEADER.unpack(header)
            )
        elif self._compression == "brotli":
            header_uncompressed, header_compressed = _BLOCK_HEADER.unpack(header)
            checksum = None
        else:
            header_uncompressed, header_compressed = _BLOCK_HEADER.unpack(header)
            checksum = None
        if header_uncompressed != uncompressed_len or header_compressed != compressed_len:
            raise IntegrityError("invalid_payload", "LCR2 block header does not match its table")
        compressed = self.handle.read(compressed_len)
        if len(compressed) != compressed_len:
            raise IntegrityError("truncated_payload", "LCR2 block body is truncated")
        try:
            data = self._decompress(compressed)
        except Exception as exc:
            raise IntegrityError(
                "invalid_payload", "LCR2 block failed decompression"
            ) from exc
        if len(data) != uncompressed_len:
            raise IntegrityError("invalid_payload", "LCR2 block length is inconsistent")
        if checksum is not None and (
            zlib.crc32(data) & 0xFFFFFFFF
        ) != checksum:
            raise IntegrityError("invalid_payload", "LCRB block checksum is invalid")
        global _BLOCK_CACHE_BYTES
        if len(data) <= _BLOCK_CACHE_LIMIT:
            with _BLOCK_CACHE_LOCK:
                previous = _BLOCK_CACHE.pop(cache_key, None)
                if previous is not None:
                    _BLOCK_CACHE_BYTES -= len(previous)
                _BLOCK_CACHE[cache_key] = data
                _BLOCK_CACHE_BYTES += len(data)
                while _BLOCK_CACHE and _BLOCK_CACHE_BYTES > _BLOCK_CACHE_LIMIT:
                    _, removed = _BLOCK_CACHE.popitem(last=False)
                    _BLOCK_CACHE_BYTES -= len(removed)
        self._cache_index = index
        self._cache_data = data if len(data) <= (1 << 20) else b""
        return data

    def _read_columnar_rows(
        self,
        index: int,
    ) -> list[tuple[int, dict[str, Any]]]:
        if self._cache_index == index and self._cache_rows:
            return self._cache_rows
        data = self._read_block(index)
        _, _, _, expected_rows = self._columnar_block_header(index)
        rows = _decode_columnar_block(data, expected_rows)
        self._cache_rows = rows
        return rows

    def _columnar_block_header(self, index: int) -> tuple[int, int, int, int]:
        _, physical, compressed_len, uncompressed_len = self._blocks[index]
        self.handle.seek(physical)
        header = self.handle.read(_COLUMNAR_BLOCK_HEADER.size)
        if len(header) != _COLUMNAR_BLOCK_HEADER.size:
            raise IntegrityError(
                "truncated_payload",
                "columnar block header is truncated",
            )
        raw_length, compressed_length, checksum, row_count = (
            _COLUMNAR_BLOCK_HEADER.unpack(header)
        )
        if raw_length != uncompressed_len or compressed_length != compressed_len:
            raise IntegrityError(
                "invalid_payload",
                "columnar block header does not match its table",
            )
        return raw_length, compressed_length, checksum, row_count

    @staticmethod
    def _parse_frame(body: bytes) -> dict[str, Any]:
        try:
            value = json.loads(body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise IntegrityError("invalid_payload", "LCR frame is not valid JSON") from exc
        if not isinstance(value, dict):
            raise IntegrityError("invalid_payload", "LCR frame must contain an object")
        return value

    def _iter_v1(self) -> Iterator[tuple[int, int, dict[str, Any]]]:
        self.handle.seek(len(MAGIC))
        while True:
            offset = self.handle.tell()
            prefix = self.handle.read(8)
            if prefix == b"":
                return
            if len(prefix) != 8:
                raise IntegrityError("truncated_payload", "LCR frame length is truncated")
            (length,) = struct.unpack(">Q", prefix)
            if length > MAX_FRAME_BYTES:
                raise IntegrityError("invalid_payload", "LCR frame is too large")
            body = self.handle.read(length)
            if len(body) != length:
                raise IntegrityError("truncated_payload", "LCR frame body is truncated")
            yield offset, 8 + length, self._parse_frame(body)

    def _iter_v2(self) -> Iterator[tuple[int, int, dict[str, Any]]]:
        for index, entry in enumerate(self._blocks):
            logical_start = entry[0]
            data = self._read_block(index)
            position = 0
            while position < len(data):
                if position + 8 > len(data):
                    raise IntegrityError(
                        "truncated_payload", "LCR2 frame length is truncated"
                    )
                (length,) = struct.unpack(">Q", data[position : position + 8])
                if length > MAX_FRAME_BYTES:
                    raise IntegrityError("invalid_payload", "LCR frame is too large")
                if position + 8 + length > len(data):
                    raise IntegrityError(
                        "truncated_payload", "LCR2 frame body is truncated"
                    )
                body = data[position + 8 : position + 8 + length]
                yield logical_start + position, 8 + length, self._parse_frame(body)
                position += 8 + length

    def _iter_v3(self) -> Iterator[tuple[int, int, dict[str, Any]]]:
        for index, rows in enumerate(
            self._read_columnar_rows(block_index)
            for block_index in range(len(self._blocks))
        ):
            row_start = self._columnar_row_starts[index]
            for local, (frame_length, record) in enumerate(rows):
                yield row_start + local, frame_length, record

    def iter_records(self) -> Iterator[tuple[int, int, dict[str, Any]]]:
        if self._version == 1:
            yield from self._iter_v1()
            return
        if self._version == 3:
            yield from self._iter_v3()
            return
        yield from self._iter_v2()

    def _read_at_v1(self, offset: int) -> tuple[int, dict[str, Any]]:
        self.handle.seek(offset)
        prefix = self.handle.read(8)
        if len(prefix) != 8:
            raise IntegrityError("truncated_payload", "LCR locator is invalid")
        (length,) = struct.unpack(">Q", prefix)
        if length > MAX_FRAME_BYTES:
            raise IntegrityError("invalid_payload", "LCR frame is too large")
        body = self.handle.read(length)
        if len(body) != length:
            raise IntegrityError("truncated_payload", "LCR locator is truncated")
        return 8 + length, self._parse_frame(body)

    def _read_at_v2(self, offset: int) -> tuple[int, dict[str, Any]]:
        index = bisect.bisect_right(self._block_starts, offset) - 1
        if index < 0:
            raise IntegrityError("invalid_payload", "LCR locator is invalid")
        logical_start, _, _, uncompressed_len = self._blocks[index]
        if offset >= logical_start + uncompressed_len:
            raise IntegrityError("invalid_payload", "LCR locator is invalid")
        data = self._read_block(index)
        position = offset - logical_start
        if position + 8 > len(data):
            raise IntegrityError("truncated_payload", "LCR locator is truncated")
        (length,) = struct.unpack(">Q", data[position : position + 8])
        if length > MAX_FRAME_BYTES:
            raise IntegrityError("invalid_payload", "LCR frame is too large")
        if position + 8 + length > len(data):
            raise IntegrityError("truncated_payload", "LCR locator is truncated")
        body = data[position + 8 : position + 8 + length]
        return 8 + length, self._parse_frame(body)

    def _read_at_v3(self, offset: int) -> tuple[int, dict[str, Any]]:
        if offset < 0 or offset >= self._columnar_row_count:
            raise IntegrityError("invalid_payload", "columnar locator is invalid")
        index = bisect.bisect_right(self._columnar_row_starts, offset) - 1
        if index < 0:
            raise IntegrityError("invalid_payload", "columnar locator is invalid")
        local = offset - self._columnar_row_starts[index]
        rows = self._read_columnar_rows(index)
        if local >= len(rows):
            raise IntegrityError("invalid_payload", "columnar locator is invalid")
        return rows[local]

    def read_at(self, offset: int) -> tuple[int, dict[str, Any]]:
        if self._version == 1:
            return self._read_at_v1(offset)
        if self._version == 3:
            return self._read_at_v3(offset)
        return self._read_at_v2(offset)

    def close(self) -> None:
        self.handle.close()
        self._cache_data = b""

    def __enter__(self) -> "LCRReader":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()
