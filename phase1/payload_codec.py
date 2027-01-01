from __future__ import annotations

import hashlib
import itertools
import os
import struct
import zlib
from bisect import bisect_right
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Protocol, Sequence

from .errors import IntegrityError, StorageError
from .ids import canonical_json
from .io import write_all


LCR3_MAGIC = b"LCR3\x00"
LCR3_FORMAT_ID = "lcr3-shadow-zlib-v1"
LCR3_VERSION = 1
LCR3_COMPRESSION_ZLIB = 1
LCR3_DEFAULT_BLOCK_TARGET = 1 << 20
LCR3_DEFAULT_MAX_FRAME_BYTES = 64 * 1024 * 1024
LCR3_DEFAULT_MAX_DECODED_BLOCK_BYTES = 64 * 1024 * 1024
LCR3_DEFAULT_MAX_COMPRESSED_BLOCK_BYTES = 16 * 1024 * 1024
LCR3_DEFAULT_MAX_DIRECTORY_BYTES = 64 * 1024 * 1024
LCR3_DEFAULT_MAX_EXPANSION_RATIO = 4096
LCR3_DEFAULT_MAX_BLOCKS = 1_000_000
LCR3_DEFAULT_MAX_NESTING = 64
LCR3_DEFAULT_MAX_CONTAINER_ITEMS = 4_000_000

# version, compression, flags, block target, metadata byte length
_HEADER = struct.Struct(">BBHII")
# row start, physical offset, compressed length, decoded length, row count,
# reserved, compressed SHA-256
_DIRECTORY_ENTRY = struct.Struct(">QQIIII32s")
# directory byte length, row count, canonical stream digest, directory digest
_FOOTER = struct.Struct(">IQ32s32s")
_U64 = struct.Struct(">Q")

_TAG_NULL = 0
_TAG_FALSE = 1
_TAG_TRUE = 2
_TAG_INT = 3
_TAG_FLOAT = 4
_TAG_STRING = 5
_TAG_BYTES = 6
_TAG_LIST = 7
_TAG_DICT = 8


@dataclass(frozen=True, slots=True)
class PayloadLimits:
    """Hard decoder limits for an untrusted shadow artifact."""

    max_frame_bytes: int = LCR3_DEFAULT_MAX_FRAME_BYTES
    max_decoded_block_bytes: int = LCR3_DEFAULT_MAX_DECODED_BLOCK_BYTES
    max_compressed_block_bytes: int = LCR3_DEFAULT_MAX_COMPRESSED_BLOCK_BYTES
    max_directory_bytes: int = LCR3_DEFAULT_MAX_DIRECTORY_BYTES
    max_expansion_ratio: int = LCR3_DEFAULT_MAX_EXPANSION_RATIO
    max_blocks: int = LCR3_DEFAULT_MAX_BLOCKS
    max_nesting: int = LCR3_DEFAULT_MAX_NESTING
    max_container_items: int = LCR3_DEFAULT_MAX_CONTAINER_ITEMS
    max_metadata_bytes: int = 4 * 1024 * 1024

    def __post_init__(self) -> None:
        for name in (
            "max_frame_bytes",
            "max_decoded_block_bytes",
            "max_compressed_block_bytes",
            "max_directory_bytes",
            "max_expansion_ratio",
            "max_blocks",
            "max_nesting",
            "max_container_items",
            "max_metadata_bytes",
        ):
            if getattr(self, name) <= 0:
                raise ValueError(f"{name} must be positive")


@dataclass(frozen=True, slots=True)
class SegmentArtifact:
    path: Path
    format_id: str
    byte_length: int
    sha256: str
    row_count: int
    block_count: int
    metadata: dict[str, Any]

    def to_json(self) -> dict[str, Any]:
        return {
            "path": str(self.path),
            "format_id": self.format_id,
            "byte_length": self.byte_length,
            "sha256": self.sha256,
            "row_count": self.row_count,
            "block_count": self.block_count,
            "metadata": self.metadata,
        }


@dataclass(frozen=True, slots=True)
class IntegrityReport:
    status: str
    format_id: str
    row_count: int
    block_count: int
    canonical_digest: str
    metadata: dict[str, Any]

    def to_json(self) -> dict[str, Any]:
        return {
            "status": self.status,
            "format_id": self.format_id,
            "row_count": self.row_count,
            "block_count": self.block_count,
            "canonical_digest": self.canonical_digest,
            "metadata": self.metadata,
        }


class PayloadReader(Protocol):
    format_id: str
    row_count: int
    metadata: dict[str, Any]

    def iter_records(self) -> Iterator[tuple[int, dict[str, Any]]]:
        ...

    def iter_block(self, block_id: int) -> Iterator[tuple[int, dict[str, Any]]]:
        ...

    def read_at(self, row_ordinal: int) -> dict[str, Any]:
        ...

    def read_occurrence(self, occurrence_id: str) -> dict[str, Any]:
        ...

    def verify(self) -> IntegrityReport:
        ...

    def close(self) -> None:
        ...


class PayloadCodec(Protocol):
    format_id: str

    def write_segment(
        self,
        rows: Iterable[dict[str, Any]],
        *,
        path: str | Path,
        schema: Any | None = None,
        manifest: Mapping[str, Any] | None = None,
        block_target: int = LCR3_DEFAULT_BLOCK_TARGET,
    ) -> SegmentArtifact:
        ...

    def open_segment(
        self,
        artifact: SegmentArtifact | str | Path,
        *,
        limits: PayloadLimits | None = None,
    ) -> PayloadReader:
        ...


@dataclass(frozen=True, slots=True)
class ShadowWriteConfig:
    """Runtime flags for the non-serving LCR3 candidate lane."""

    enabled: bool = True
    differential_check: bool = True
    retain_artifact: bool = False
    block_target: int = LCR3_DEFAULT_BLOCK_TARGET

    @classmethod
    def from_environment(cls) -> "ShadowWriteConfig":
        def flag(name: str, default: bool) -> bool:
            value = os.environ.get(name)
            if value is None:
                return default
            return value.strip().casefold() not in {"0", "false", "no", "off"}

        raw_target = os.environ.get("LEAD_AGGREGATOR_LCR3_BLOCK_TARGET")
        target = LCR3_DEFAULT_BLOCK_TARGET
        if raw_target is not None:
            try:
                target = int(raw_target)
            except ValueError as exc:
                raise StorageError(
                    "invalid_shadow_config",
                    "LEAD_AGGREGATOR_LCR3_BLOCK_TARGET must be an integer"
                ) from exc
        if target <= 0:
            raise StorageError(
                "invalid_shadow_config",
                "LEAD_AGGREGATOR_LCR3_BLOCK_TARGET must be positive",
            )
        enabled = flag("LEAD_AGGREGATOR_LCR3_SHADOW_WRITE", True)
        differential_check = flag("LEAD_AGGREGATOR_LCR3_DIFFERENTIAL_CHECK", True)
        if enabled and not differential_check:
            raise StorageError(
                "shadow_validation_disabled",
                "LCR3 shadow-write requires differential checking; disable the shadow lane instead",
            )
        return cls(
            enabled=enabled,
            differential_check=differential_check,
            retain_artifact=flag("LEAD_AGGREGATOR_LCR3_RETAIN_SHADOW", False),
            block_target=target,
        )


def _encode_uvarint(value: int) -> bytes:
    if type(value) is not int or value < 0:
        raise ValueError("uvarint value must be a non-negative integer")
    result = bytearray()
    while value >= 0x80:
        result.append((value & 0x7F) | 0x80)
        value >>= 7
    result.append(value)
    return bytes(result)


def _decode_uvarint(
    data: bytes,
    position: int,
    *,
    max_bytes: int = 32,
) -> tuple[int, int]:
    value = 0
    shift = 0
    start = position
    while position < len(data) and position - start < max_bytes:
        byte = data[position]
        position += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, position
        shift += 7
    raise IntegrityError("invalid_payload", "LCR3 varint is truncated or too long")


def _zigzag_encode(value: int) -> int:
    return value * 2 if value >= 0 else (-value * 2) - 1


def _zigzag_decode(value: int) -> int:
    return value // 2 if value % 2 == 0 else -((value // 2) + 1)


def _encode_value(value: Any, *, depth: int = 0) -> bytes:
    if depth > LCR3_DEFAULT_MAX_NESTING:
        raise IntegrityError("payload_nesting_limit", "LCR3 value nesting is too deep")
    if value is None:
        return bytes([_TAG_NULL])
    if value is False:
        return bytes([_TAG_FALSE])
    if value is True:
        return bytes([_TAG_TRUE])
    if isinstance(value, int):
        return bytes([_TAG_INT]) + _encode_uvarint(_zigzag_encode(value))
    if isinstance(value, float):
        return bytes([_TAG_FLOAT]) + struct.pack(">d", value)
    if isinstance(value, str):
        encoded = value.encode("utf-8")
        return bytes([_TAG_STRING]) + _encode_uvarint(len(encoded)) + encoded
    if isinstance(value, bytes):
        return bytes([_TAG_BYTES]) + _encode_uvarint(len(value)) + value
    if isinstance(value, (list, tuple)):
        if len(value) > LCR3_DEFAULT_MAX_CONTAINER_ITEMS:
            raise IntegrityError("payload_container_limit", "LCR3 list is too large")
        return (
            bytes([_TAG_LIST])
            + _encode_uvarint(len(value))
            + b"".join(_encode_value(item, depth=depth + 1) for item in value)
        )
    if isinstance(value, dict):
        if len(value) > LCR3_DEFAULT_MAX_CONTAINER_ITEMS:
            raise IntegrityError("payload_container_limit", "LCR3 map is too large")
        chunks = [bytes([_TAG_DICT]), _encode_uvarint(len(value))]
        for key, item in value.items():
            if not isinstance(key, str):
                raise IntegrityError(
                    "unsupported_payload_value",
                    "LCR3 map keys must be strings",
                )
            chunks.append(_encode_value(key, depth=depth + 1))
            chunks.append(_encode_value(item, depth=depth + 1))
        return b"".join(chunks)
    raise IntegrityError(
        "unsupported_payload_value",
        f"LCR3 cannot encode value of type {type(value).__name__}",
    )


def _take(data: bytes, position: int, length: int) -> tuple[bytes, int]:
    end = position + length
    if length < 0 or end > len(data):
        raise IntegrityError("truncated_payload", "LCR3 value is truncated")
    return data[position:end], end


def _decode_value(
    data: bytes,
    position: int,
    *,
    limits: PayloadLimits,
    depth: int = 0,
) -> tuple[Any, int]:
    if depth > limits.max_nesting:
        raise IntegrityError("payload_nesting_limit", "LCR3 value nesting is too deep")
    raw_tag, position = _take(data, position, 1)
    tag = raw_tag[0]
    if tag == _TAG_NULL:
        return None, position
    if tag == _TAG_FALSE:
        return False, position
    if tag == _TAG_TRUE:
        return True, position
    if tag == _TAG_INT:
        value, position = _decode_uvarint(data, position)
        return _zigzag_decode(value), position
    if tag == _TAG_FLOAT:
        raw, position = _take(data, position, 8)
        return struct.unpack(">d", raw)[0], position
    if tag in {_TAG_STRING, _TAG_BYTES}:
        length, position = _decode_uvarint(data, position)
        if length > limits.max_frame_bytes:
            raise IntegrityError("record_too_large", "LCR3 value exceeds the frame limit")
        raw, position = _take(data, position, length)
        if tag == _TAG_BYTES:
            return raw, position
        try:
            return raw.decode("utf-8"), position
        except UnicodeDecodeError as exc:
            raise IntegrityError("invalid_payload", "LCR3 string is not UTF-8") from exc
    if tag == _TAG_LIST:
        count, position = _decode_uvarint(data, position)
        if count > limits.max_container_items:
            raise IntegrityError("payload_container_limit", "LCR3 list is too large")
        values = []
        for _ in range(count):
            value, position = _decode_value(
                data,
                position,
                limits=limits,
                depth=depth + 1,
            )
            values.append(value)
        return values, position
    if tag == _TAG_DICT:
        count, position = _decode_uvarint(data, position)
        if count > limits.max_container_items:
            raise IntegrityError("payload_container_limit", "LCR3 map is too large")
        values: dict[str, Any] = {}
        for _ in range(count):
            key, position = _decode_value(
                data,
                position,
                limits=limits,
                depth=depth + 1,
            )
            if not isinstance(key, str) or key in values:
                raise IntegrityError("invalid_payload", "LCR3 map key is invalid")
            item, position = _decode_value(
                data,
                position,
                limits=limits,
                depth=depth + 1,
            )
            values[key] = item
        return values, position
    raise IntegrityError("invalid_payload", f"LCR3 value tag is unknown: {tag}")


def _canonical_typed_value(value: Any) -> Any:
    if isinstance(value, dict):
        return {
            key: _canonical_typed_value(value[key])
            for key in sorted(value)
        }
    if isinstance(value, list):
        return [_canonical_typed_value(item) for item in value]
    if isinstance(value, tuple):
        return tuple(_canonical_typed_value(item) for item in value)
    return value


def _canonical_record_bytes(record: dict[str, Any]) -> bytes:
    try:
        return canonical_json(record).encode("utf-8")
    except TypeError:
        # LCR2 intentionally remains JSON-only. The shadow codec itself also
        # supports opaque bytes, so its self-verification uses the exact typed
        # envelope when a record cannot be represented by canonical JSON.
        return b"LCR3-TYPED\x00" + _encode_value(_canonical_typed_value(record))


def _canonical_digest_update(digest: Any, record: dict[str, Any]) -> None:
    encoded = _canonical_record_bytes(record)
    digest.update(_U64.pack(len(encoded)))
    digest.update(encoded)


def _file_digest(path: Path) -> tuple[int, str]:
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


def _metadata_from_inputs(
    schema: Any | None,
    manifest: Mapping[str, Any] | None,
) -> dict[str, Any]:
    metadata: dict[str, Any] = {
        "codec": LCR3_FORMAT_ID,
        "schema_fps": [],
        "normalizer_version": None,
    }
    if schema is not None:
        schema_fp = getattr(schema, "schema_fp", None)
        if isinstance(schema_fp, str):
            metadata["schema_fps"] = [schema_fp]
        elif isinstance(schema, Mapping):
            metadata["schema_fps"] = sorted(str(key) for key in schema)
    if manifest is not None:
        raw_fps = manifest.get("schema_fps")
        if isinstance(raw_fps, Sequence) and not isinstance(raw_fps, (str, bytes)):
            metadata["schema_fps"] = sorted(str(item) for item in raw_fps)
        normalizer = manifest.get("normalizer_version")
        if normalizer is not None:
            metadata["normalizer_version"] = str(normalizer)
    return metadata


class LCR3Writer:
    """Candidate binary payload writer used only by the shadow lane.

    The format is intentionally not a serving format yet. It proves the deep
    codec seam, bounded independent frames, typed binary values, metadata and
    occurrence-preserving differential decode before any generation can publish
    it.
    """

    format_id = LCR3_FORMAT_ID

    def __init__(
        self,
        path: str | Path,
        *,
        metadata: Mapping[str, Any] | None = None,
        block_target: int = LCR3_DEFAULT_BLOCK_TARGET,
        limits: PayloadLimits | None = None,
    ):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.limits = limits or PayloadLimits()
        if block_target <= 0:
            raise ValueError("block_target must be positive")
        if block_target > self.limits.max_decoded_block_bytes:
            raise ValueError("block_target exceeds max_decoded_block_bytes")
        self.block_target = int(block_target)
        self.metadata = dict(metadata or {})
        metadata_bytes = _encode_value(self.metadata)
        if len(metadata_bytes) > self.limits.max_metadata_bytes:
            raise ValueError("LCR3 metadata is too large")
        self.handle = self.path.open("wb")
        try:
            write_all(
                self.handle,
                LCR3_MAGIC
                + _HEADER.pack(
                    LCR3_VERSION,
                    LCR3_COMPRESSION_ZLIB,
                    0,
                    self.block_target,
                    len(metadata_bytes),
                )
                + metadata_bytes,
            )
        except BaseException:
            self.handle.close()
            self.path.unlink(missing_ok=True)
            raise
        self._buffer = bytearray()
        self._block_row_count = 0
        self._blocks: list[tuple[int, int, int, int, int, bytes]] = []
        self._row_count = 0
        self._row_digest = hashlib.sha256()
        self._closed = False
        self._artifact: SegmentArtifact | None = None

    def _write(self, data: bytes) -> None:
        write_all(self.handle, data)

    def append(self, record: dict[str, Any]) -> int:
        if self._closed:
            raise RuntimeError("LCR3 writer is closed")
        if not isinstance(record, dict):
            raise IntegrityError("invalid_payload", "LCR3 records must be objects")
        body = _encode_value(record)
        if len(body) > self.limits.max_frame_bytes:
            raise IntegrityError("record_too_large", "LCR3 record exceeds the frame limit")
        frame = _encode_uvarint(len(body)) + body
        if len(frame) > self.limits.max_decoded_block_bytes:
            raise IntegrityError(
                "record_too_large",
                "LCR3 record exceeds the decoded block limit",
            )
        if self._buffer and (
            len(self._buffer) + len(frame) > self.block_target
        ):
            self._seal_block()
        self._buffer.extend(frame)
        self._block_row_count += 1
        self._row_count += 1
        _canonical_digest_update(self._row_digest, record)
        if len(self._buffer) >= self.block_target:
            self._seal_block()
        return self._row_count - 1

    def _seal_block(self) -> None:
        if not self._buffer:
            return
        decoded = bytes(self._buffer)
        compressed = zlib.compress(decoded, 6)
        if len(decoded) > self.limits.max_decoded_block_bytes:
            raise IntegrityError("payload_block_limit", "LCR3 decoded block is too large")
        if len(compressed) > self.limits.max_compressed_block_bytes:
            raise IntegrityError("payload_block_limit", "LCR3 compressed block is too large")
        physical = self.handle.tell()
        self._write(compressed)
        self._blocks.append(
            (
                self._row_count - self._block_row_count,
                physical,
                len(compressed),
                len(decoded),
                self._block_row_count,
                hashlib.sha256(compressed).digest(),
            )
        )
        self._buffer.clear()
        self._block_row_count = 0

    def close(self) -> SegmentArtifact:
        if self._closed:
            if self._artifact is None:
                raise RuntimeError("LCR3 writer closed without an artifact")
            return self._artifact
        self._seal_block()
        directory = bytearray()
        for row_start, physical, compressed_len, decoded_len, row_count, digest in self._blocks:
            directory.extend(
                _DIRECTORY_ENTRY.pack(
                    row_start,
                    physical,
                    compressed_len,
                    decoded_len,
                    row_count,
                    0,
                    digest,
                )
            )
        directory_digest = hashlib.sha256(directory).digest()
        self._write(directory)
        self._write(
            _FOOTER.pack(
                len(directory),
                self._row_count,
                self._row_digest.digest(),
                directory_digest,
            )
        )
        self._write(LCR3_MAGIC)
        self.handle.flush()
        os.fsync(self.handle.fileno())
        self.handle.close()
        self._closed = True
        byte_length, digest = _file_digest(self.path)
        self._artifact = SegmentArtifact(
            path=self.path,
            format_id=self.format_id,
            byte_length=byte_length,
            sha256=digest,
            row_count=self._row_count,
            block_count=len(self._blocks),
            metadata=dict(self.metadata),
        )
        return self._artifact

    def __enter__(self) -> "LCR3Writer":
        return self

    def __exit__(
        self,
        exc_type: object,
        exc: object,
        traceback: object,
    ) -> None:
        if self._closed:
            return
        if exc_type is None:
            try:
                self.close()
            except BaseException:
                try:
                    self.handle.close()
                finally:
                    self.path.unlink(missing_ok=True)
                raise
        else:
            self.handle.close()
            self.path.unlink(missing_ok=True)
            self._closed = True
            self._closed = True


class LCR3Reader:
    format_id = LCR3_FORMAT_ID

    def __init__(
        self,
        path: str | Path,
        *,
        limits: PayloadLimits | None = None,
    ):
        self.path = Path(path)
        self.limits = limits or PayloadLimits()
        self.handle = self.path.open("rb")
        self._closed = False
        self._blocks: list[tuple[int, int, int, int, int, bytes]] = []
        self._block_starts: list[int] = []
        self.row_count = 0
        self.metadata: dict[str, Any] = {}
        self._expected_digest = b""
        self._directory_start = 0
        try:
            self._read_header_and_directory()
        except BaseException:
            self.handle.close()
            self._closed = True
            raise

    def _read_header_and_directory(self) -> None:
        magic = self.handle.read(len(LCR3_MAGIC))
        if magic != LCR3_MAGIC:
            raise IntegrityError("invalid_payload", "LCR3 magic header is invalid")
        raw_header = self.handle.read(_HEADER.size)
        if len(raw_header) != _HEADER.size:
            raise IntegrityError("truncated_payload", "LCR3 header is truncated")
        version, compression, flags, block_target, metadata_length = _HEADER.unpack(
            raw_header
        )
        if version != LCR3_VERSION or compression != LCR3_COMPRESSION_ZLIB or flags != 0:
            raise IntegrityError("invalid_payload", "LCR3 header version is unsupported")
        if block_target <= 0 or block_target > self.limits.max_decoded_block_bytes:
            raise IntegrityError("payload_block_limit", "LCR3 block target is invalid")
        if metadata_length > self.limits.max_metadata_bytes:
            raise IntegrityError("payload_metadata_limit", "LCR3 metadata is too large")
        metadata_bytes = self.handle.read(metadata_length)
        if len(metadata_bytes) != metadata_length:
            raise IntegrityError("truncated_payload", "LCR3 metadata is truncated")
        metadata, position = _decode_value(
            metadata_bytes,
            0,
            limits=self.limits,
        )
        if position != len(metadata_bytes) or not isinstance(metadata, dict):
            raise IntegrityError("invalid_payload", "LCR3 metadata is invalid")
        self.metadata = metadata
        header_end = len(LCR3_MAGIC) + _HEADER.size + metadata_length
        footer_length = _FOOTER.size + len(LCR3_MAGIC)
        size = self.path.stat().st_size
        if size < header_end + footer_length:
            raise IntegrityError("truncated_payload", "LCR3 file is too small")
        self.handle.seek(size - footer_length)
        footer = self.handle.read(footer_length)
        if len(footer) != footer_length or footer[-len(LCR3_MAGIC) :] != LCR3_MAGIC:
            raise IntegrityError("invalid_payload", "LCR3 footer is invalid")
        table_length, row_count, expected_digest, directory_digest = _FOOTER.unpack(
            footer[: _FOOTER.size]
        )
        if table_length > self.limits.max_directory_bytes:
            raise IntegrityError("payload_directory_limit", "LCR3 directory is too large")
        if table_length % _DIRECTORY_ENTRY.size != 0:
            raise IntegrityError("invalid_payload", "LCR3 directory is misaligned")
        if table_length // _DIRECTORY_ENTRY.size > self.limits.max_blocks:
            raise IntegrityError("payload_directory_limit", "LCR3 has too many blocks")
        directory_start = size - footer_length - table_length
        if directory_start < header_end:
            raise IntegrityError("invalid_payload", "LCR3 directory is out of range")
        self.handle.seek(directory_start)
        directory = self.handle.read(table_length)
        if len(directory) != table_length:
            raise IntegrityError("truncated_payload", "LCR3 directory is truncated")
        if hashlib.sha256(directory).digest() != directory_digest:
            raise IntegrityError("payload_checksum_mismatch", "LCR3 directory checksum mismatch")
        self._directory_start = directory_start
        self._expected_digest = expected_digest
        self.row_count = int(row_count)
        previous_physical_end = header_end
        expected_row_start = 0
        for position in range(0, table_length, _DIRECTORY_ENTRY.size):
            entry = _DIRECTORY_ENTRY.unpack(
                directory[position : position + _DIRECTORY_ENTRY.size]
            )
            row_start, physical, compressed_len, decoded_len, rows, reserved, digest = entry
            if reserved != 0 or rows <= 0 or compressed_len <= 0 or decoded_len <= 0:
                raise IntegrityError("invalid_payload", "LCR3 block entry is invalid")
            if row_start != expected_row_start:
                raise IntegrityError("invalid_payload", "LCR3 row directory is not contiguous")
            if physical < previous_physical_end:
                raise IntegrityError("invalid_payload", "LCR3 blocks are not ordered")
            if physical + compressed_len > directory_start:
                raise IntegrityError("invalid_payload", "LCR3 block overlaps its directory")
            if compressed_len > self.limits.max_compressed_block_bytes:
                raise IntegrityError("payload_block_limit", "LCR3 block is too large")
            if decoded_len > self.limits.max_decoded_block_bytes:
                raise IntegrityError("payload_block_limit", "LCR3 block is too large")
            self._blocks.append(
                (
                    row_start,
                    physical,
                    compressed_len,
                    decoded_len,
                    rows,
                    digest,
                )
            )
            expected_row_start += rows
            previous_physical_end = physical + compressed_len
        if expected_row_start != self.row_count:
            raise IntegrityError("row_count_mismatch", "LCR3 row count does not match its directory")
        self._block_starts = [entry[0] for entry in self._blocks]

    def _assert_open(self) -> None:
        if self._closed:
            raise IntegrityError("snapshot_expired", "LCR3 reader is closed")

    def _read_block(self, block_id: int) -> bytes:
        self._assert_open()
        if block_id < 0 or block_id >= len(self._blocks):
            raise IntegrityError("invalid_locator", "LCR3 block ID is invalid")
        _, physical, compressed_len, decoded_len, _rows, digest = self._blocks[block_id]
        if compressed_len > self.limits.max_compressed_block_bytes:
            raise IntegrityError("payload_block_limit", "LCR3 compressed block is too large")
        if decoded_len > compressed_len * self.limits.max_expansion_ratio:
            raise IntegrityError("payload_expansion_limit", "LCR3 expansion ratio is too large")
        self.handle.seek(physical)
        compressed = self.handle.read(compressed_len)
        if len(compressed) != compressed_len:
            raise IntegrityError("truncated_payload", "LCR3 block is truncated")
        if hashlib.sha256(compressed).digest() != digest:
            raise IntegrityError("payload_checksum_mismatch", "LCR3 block checksum mismatch")
        decompressor = zlib.decompressobj()
        data = decompressor.decompress(compressed, self.limits.max_decoded_block_bytes + 1)
        if len(data) > self.limits.max_decoded_block_bytes or decompressor.unconsumed_tail:
            raise IntegrityError("payload_block_limit", "LCR3 decompression exceeded its limit")
        remaining = self.limits.max_decoded_block_bytes - len(data)
        data += decompressor.flush(max(0, remaining))
        if (
            len(data) != decoded_len
            or len(data) > self.limits.max_decoded_block_bytes
            or not decompressor.eof
            or decompressor.unused_data
        ):
            raise IntegrityError("invalid_payload", "LCR3 decompressed block is invalid")
        return data

    def _decode_block(self, block_id: int) -> list[tuple[int, dict[str, Any]]]:
        row_start, _physical, _compressed, _decoded, rows, _digest = self._blocks[block_id]
        data = self._read_block(block_id)
        position = 0
        decoded: list[tuple[int, dict[str, Any]]] = []
        for index in range(rows):
            length, position = _decode_uvarint(data, position)
            if length > self.limits.max_frame_bytes:
                raise IntegrityError("record_too_large", "LCR3 frame exceeds the limit")
            body, position = _take(data, position, length)
            value, body_position = _decode_value(
                body,
                0,
                limits=self.limits,
            )
            if body_position != len(body) or not isinstance(value, dict):
                raise IntegrityError("invalid_payload", "LCR3 record frame is invalid")
            decoded.append((row_start + index, value))
        if position != len(data):
            raise IntegrityError("invalid_payload", "LCR3 block has trailing bytes")
        return decoded

    def iter_block(self, block_id: int) -> Iterator[tuple[int, dict[str, Any]]]:
        yield from self._decode_block(block_id)

    def iter_records(self) -> Iterator[tuple[int, dict[str, Any]]]:
        self._assert_open()
        for block_id in range(len(self._blocks)):
            yield from self._decode_block(block_id)

    def read_at(self, row_ordinal: int) -> dict[str, Any]:
        self._assert_open()
        if row_ordinal < 0 or row_ordinal >= self.row_count:
            raise IntegrityError("invalid_locator", "LCR3 row ordinal is invalid")
        block_id = bisect_right(self._block_starts, row_ordinal) - 1
        for candidate, record in self._decode_block(block_id):
            if candidate == row_ordinal:
                return record
        raise IntegrityError("invalid_locator", "LCR3 row ordinal is not addressable")

    def read_occurrence(self, occurrence_id: str) -> dict[str, Any]:
        self._assert_open()
        for _row_ordinal, record in self.iter_records():
            if record.get("occurrence_id") == occurrence_id:
                return record
        raise IntegrityError("occurrence_not_found", "LCR3 occurrence was not found")

    def verify(self) -> IntegrityReport:
        self._assert_open()
        digest = hashlib.sha256()
        count = 0
        for _row_ordinal, record in self.iter_records():
            _canonical_digest_update(digest, record)
            count += 1
        actual = digest.digest()
        if count != self.row_count or actual != self._expected_digest:
            raise IntegrityError("payload_checksum_mismatch", "LCR3 canonical digest mismatch")
        return IntegrityReport(
            status="PASS",
            format_id=self.format_id,
            row_count=count,
            block_count=len(self._blocks),
            canonical_digest=actual.hex(),
            metadata=dict(self.metadata),
        )

    def close(self) -> None:
        if not self._closed:
            self.handle.close()
            self._closed = True

    def __enter__(self) -> "LCR3Reader":
        return self

    def __exit__(
        self,
        exc_type: object,
        exc: object,
        traceback: object,
    ) -> None:
        self.close()


class LCR3Codec:
    """PayloadCodec adapter for the non-publishing LCR3 shadow format."""

    format_id = LCR3_FORMAT_ID

    def write_segment(
        self,
        rows: Iterable[dict[str, Any]],
        *,
        path: str | Path,
        schema: Any | None = None,
        manifest: Mapping[str, Any] | None = None,
        block_target: int = LCR3_DEFAULT_BLOCK_TARGET,
    ) -> SegmentArtifact:
        metadata = _metadata_from_inputs(schema, manifest)
        with LCR3Writer(
            path,
            metadata=metadata,
            block_target=block_target,
        ) as writer:
            for record in rows:
                writer.append(record)
            artifact = writer.close()
        return artifact

    def open_segment(
        self,
        artifact: SegmentArtifact | str | Path,
        *,
        limits: PayloadLimits | None = None,
    ) -> LCR3Reader:
        path = artifact.path if isinstance(artifact, SegmentArtifact) else Path(artifact)
        return LCR3Reader(path, limits=limits)

    def read_occurrence(
        self,
        artifact: SegmentArtifact | str | Path,
        occurrence_id: str,
        *,
        limits: PayloadLimits | None = None,
    ) -> dict[str, Any]:
        with self.open_segment(artifact, limits=limits) as reader:
            return reader.read_occurrence(occurrence_id)

    def verify(
        self,
        artifact: SegmentArtifact | str | Path,
        *,
        limits: PayloadLimits | None = None,
    ) -> IntegrityReport:
        with self.open_segment(artifact, limits=limits) as reader:
            return reader.verify()


def differential_compare(
    lcr2_path: str | Path,
    lcr3_path: str | Path,
    *,
    limits: PayloadLimits | None = None,
) -> dict[str, Any]:
    """Compare two codecs by canonical row bytes and occurrence identity."""

    from .lcr import LCRReader

    compared = 0
    left_digest = hashlib.sha256()
    right_digest = hashlib.sha256()
    sentinel = object()
    with LCRReader(lcr2_path) as left, LCR3Reader(lcr3_path, limits=limits) as right:
        for left_item, right_item in itertools.zip_longest(
            left.iter_records(),
            right.iter_records(),
            fillvalue=sentinel,
        ):
            if left_item is sentinel or right_item is sentinel:
                raise IntegrityError(
                    "payload_differential_mismatch",
                    "LCR2 and LCR3 row counts differ",
                )
            _left_offset, _left_length, left_record = left_item
            right_row, right_record = right_item
            if right_row != compared:
                raise IntegrityError(
                    "payload_differential_mismatch",
                    "LCR3 row ordinals are not contiguous",
                )
            left_bytes = _canonical_record_bytes(left_record)
            right_bytes = _canonical_record_bytes(right_record)
            if left_bytes != right_bytes:
                raise IntegrityError(
                    "payload_differential_mismatch",
                    f"canonical row mismatch at row {compared}",
                )
            left_digest.update(_U64.pack(len(left_bytes)))
            left_digest.update(left_bytes)
            right_digest.update(_U64.pack(len(right_bytes)))
            right_digest.update(right_bytes)
            compared += 1
        if left_digest.digest() != right_digest.digest():
            raise IntegrityError(
                "payload_differential_mismatch",
                "canonical stream digests differ",
            )
        right_report = right.verify()
        if right_report.row_count != compared:
            raise IntegrityError(
                "payload_differential_mismatch",
                "LCR3 verification count differs from the comparison count",
            )
    return {
        "status": "PASS",
        "format_id": LCR3_FORMAT_ID,
        "rows": compared,
        "canonical_digest": left_digest.hexdigest(),
    }


def shadow_write_and_compare(
    lcr2_path: str | Path,
    lcr3_path: str | Path,
    *,
    limits: PayloadLimits | None = None,
) -> dict[str, Any]:
    """Named helper used by ingestion so the shadow gate is easy to audit."""

    return differential_compare(lcr2_path, lcr3_path, limits=limits)


def shadow_context(
    path: str | Path,
    *,
    schema: Any | None = None,
    manifest: Mapping[str, Any] | None = None,
    config: ShadowWriteConfig | None = None,
) -> Any:
    """Return a writer context or a no-op context for streaming ingestion."""

    settings = config or ShadowWriteConfig.from_environment()
    if not settings.enabled:
        return nullcontext(None)
    return LCR3Writer(
        path,
        metadata=_metadata_from_inputs(schema, manifest),
        block_target=settings.block_target,
    )
