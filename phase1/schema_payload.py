from __future__ import annotations

import bisect
import hashlib
import json
import os
import struct
import zlib
from contextlib import nullcontext
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Sequence

from .errors import IntegrityError, StorageError
from .ids import canonical_json
from .io import write_all
from .lcr import LCRReader
from .schema import SchemaDescriptor


SCHEMA_PAYLOAD_FORMAT_ID = "lcr4-schema-aware-zlib-v1"
SCHEMA_PAYLOAD_MAGIC = b"LCR4\x00"
SCHEMA_PAYLOAD_VERSION = 1
SCHEMA_PAYLOAD_COMPRESSION_ZLIB = 1
SCHEMA_PAYLOAD_DEFAULT_BLOCK_TARGET = 1 << 20
SCHEMA_PAYLOAD_MAX_FRAME_BYTES = 64 * 1024 * 1024
SCHEMA_PAYLOAD_MAX_DECODED_BLOCK_BYTES = 64 * 1024 * 1024
SCHEMA_PAYLOAD_MAX_COMPRESSED_BLOCK_BYTES = 16 * 1024 * 1024
SCHEMA_PAYLOAD_MAX_METADATA_BYTES = 16 * 1024 * 1024
SCHEMA_PAYLOAD_MAX_DIRECTORY_BYTES = 128 * 1024 * 1024
SCHEMA_PAYLOAD_MAX_BLOCKS = 1_000_000
SCHEMA_PAYLOAD_MAX_NESTING = 64
SCHEMA_PAYLOAD_MAX_CONTAINER_ITEMS = 4_000_000
SCHEMA_PAYLOAD_MAX_VARINT_BYTES = 20

_HEADER = struct.Struct(">5sBBHQQQ")
_BLOCK_HEADER = struct.Struct(">4sBBHQQQII")
_DIRECTORY_HEADER = struct.Struct(">4sBBHIQ")
_DIRECTORY_ENTRY = struct.Struct(">QQQQII32s")
_FOOTER = struct.Struct(">IQ32s32s32s5s")
_BLOCK_MAGIC = b"SBK4"
_DIRECTORY_MAGIC = b"SDR4"
_FOOTER_MAGIC = b"END4\x00"
_U64 = struct.Struct(">Q")
SCHEMA_PAYLOAD_BLOCK_HEADER_BYTES = _BLOCK_HEADER.size
SCHEMA_PAYLOAD_BLOCK_MAGIC = _BLOCK_MAGIC

_TAG_NULL = 0
_TAG_FALSE = 1
_TAG_TRUE = 2
_TAG_INT = 3
_TAG_FLOAT = 4
_TAG_STRING = 5
_TAG_BYTES = 6
_TAG_LIST = 7
_TAG_DICT = 8

_FIELD_COMPACT = 0
_FIELD_GENERIC = 1
_PRESENCE_CODES = {
    "missing": 0,
    "null": 1,
    "empty": 2,
    "literal_null": 3,
    "value": 4,
    "invalid": 5,
}
_PRESENCE_NAMES = {value: key for key, value in _PRESENCE_CODES.items()}
_FIELD_RAW = 1
_FIELD_DISPLAY = 2
_FIELD_DIAGNOSTIC = 4


def _file_digest(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    length = 0
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            length += len(chunk)
            digest.update(chunk)
    return length, digest.hexdigest()


def _encode_uvarint(value: int) -> bytes:
    if type(value) is not int or value < 0:
        raise ValueError("schema payload varint must be non-negative")
    result = bytearray()
    while value >= 0x80:
        result.append((value & 0x7F) | 0x80)
        value >>= 7
        if len(result) >= SCHEMA_PAYLOAD_MAX_VARINT_BYTES:
            raise IntegrityError(
                "payload_integer_limit",
                "schema payload integer exceeds its bounded representation",
            )
    result.append(value)
    return bytes(result)


def _decode_uvarint(data: bytes, position: int) -> tuple[int, int]:
    result = 0
    shift = 0
    start = position
    for _ in range(SCHEMA_PAYLOAD_MAX_VARINT_BYTES):
        if position >= len(data):
            raise IntegrityError(
                "truncated_payload",
                "schema payload varint is truncated",
            )
        byte = data[position]
        position += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            if data[start:position] != _encode_uvarint(result):
                raise IntegrityError(
                    "invalid_payload",
                    "schema payload varint is not canonical",
                )
            return result, position
        shift += 7
    raise IntegrityError("invalid_payload", "schema payload varint is too long")


def _take(data: bytes, position: int, length: int) -> tuple[bytes, int]:
    if type(length) is not int or length < 0:
        raise IntegrityError("invalid_payload", "schema payload length is invalid")
    end = position + length
    if end > len(data):
        raise IntegrityError("truncated_payload", "schema payload value is truncated")
    return data[position:end], end


def _encode_string(value: str) -> bytes:
    if not isinstance(value, str):
        raise IntegrityError("invalid_payload", "schema payload string is invalid")
    encoded = value.encode("utf-8")
    if len(encoded) > SCHEMA_PAYLOAD_MAX_FRAME_BYTES:
        raise IntegrityError("record_too_large", "schema payload string is too large")
    return _encode_uvarint(len(encoded)) + encoded


def _decode_string(data: bytes, position: int) -> tuple[str, int]:
    length, position = _decode_uvarint(data, position)
    if length > SCHEMA_PAYLOAD_MAX_FRAME_BYTES:
        raise IntegrityError("record_too_large", "schema payload string is too large")
    raw, position = _take(data, position, length)
    try:
        return raw.decode("utf-8"), position
    except UnicodeDecodeError as exc:
        raise IntegrityError(
            "invalid_payload",
            "schema payload string is not UTF-8",
        ) from exc


def _zigzag_encode(value: int) -> int:
    return value * 2 if value >= 0 else (-value * 2) - 1


def _zigzag_decode(value: int) -> int:
    return value // 2 if value % 2 == 0 else -((value // 2) + 1)


def _encode_value(value: Any, *, depth: int = 0) -> bytes:
    if depth > SCHEMA_PAYLOAD_MAX_NESTING:
        raise IntegrityError("payload_nesting_limit", "schema payload nesting is too deep")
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
        if len(encoded) > SCHEMA_PAYLOAD_MAX_FRAME_BYTES:
            raise IntegrityError("record_too_large", "schema payload string is too large")
        return bytes([_TAG_STRING]) + _encode_uvarint(len(encoded)) + encoded
    if isinstance(value, bytes):
        if len(value) > SCHEMA_PAYLOAD_MAX_FRAME_BYTES:
            raise IntegrityError("record_too_large", "schema payload bytes are too large")
        return bytes([_TAG_BYTES]) + _encode_uvarint(len(value)) + value
    if isinstance(value, (list, tuple)):
        if len(value) > SCHEMA_PAYLOAD_MAX_CONTAINER_ITEMS:
            raise IntegrityError("payload_container_limit", "schema payload list is too large")
        return (
            bytes([_TAG_LIST])
            + _encode_uvarint(len(value))
            + b"".join(
                _encode_value(item, depth=depth + 1)
                for item in value
            )
        )
    if isinstance(value, dict):
        if len(value) > SCHEMA_PAYLOAD_MAX_CONTAINER_ITEMS:
            raise IntegrityError("payload_container_limit", "schema payload map is too large")
        if any(not isinstance(key, str) for key in value):
            raise IntegrityError(
                "unsupported_payload_value",
                "schema payload map keys must be strings",
            )
        chunks = [bytes([_TAG_DICT]), _encode_uvarint(len(value))]
        for key in sorted(value, key=lambda item: item.encode("utf-8")):
            chunks.append(_encode_string(key))
            chunks.append(_encode_value(value[key], depth=depth + 1))
        return b"".join(chunks)
    raise IntegrityError(
        "unsupported_payload_value",
        f"schema payload cannot encode {type(value).__name__}",
    )


def _decode_value(
    data: bytes,
    position: int,
    *,
    depth: int = 0,
) -> tuple[Any, int]:
    if depth > SCHEMA_PAYLOAD_MAX_NESTING:
        raise IntegrityError("payload_nesting_limit", "schema payload nesting is too deep")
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
        if length > SCHEMA_PAYLOAD_MAX_FRAME_BYTES:
            raise IntegrityError("record_too_large", "schema payload value is too large")
        raw, position = _take(data, position, length)
        if tag == _TAG_BYTES:
            return raw, position
        try:
            return raw.decode("utf-8"), position
        except UnicodeDecodeError as exc:
            raise IntegrityError(
                "invalid_payload",
                "schema payload string is not UTF-8",
            ) from exc
    if tag == _TAG_LIST:
        count, position = _decode_uvarint(data, position)
        if count > SCHEMA_PAYLOAD_MAX_CONTAINER_ITEMS:
            raise IntegrityError("payload_container_limit", "schema payload list is too large")
        values: list[Any] = []
        for _ in range(count):
            value, position = _decode_value(data, position, depth=depth + 1)
            values.append(value)
        return values, position
    if tag == _TAG_DICT:
        count, position = _decode_uvarint(data, position)
        if count > SCHEMA_PAYLOAD_MAX_CONTAINER_ITEMS:
            raise IntegrityError("payload_container_limit", "schema payload map is too large")
        values: dict[str, Any] = {}
        for _ in range(count):
            key, position = _decode_string(data, position)
            if key in values:
                raise IntegrityError("invalid_payload", "schema payload map key is duplicated")
            value, position = _decode_value(data, position, depth=depth + 1)
            values[key] = value
        return values, position
    raise IntegrityError("invalid_payload", "schema payload value tag is unknown")


def _encode_mapping(values: Mapping[str, Any]) -> bytes:
    if len(values) > SCHEMA_PAYLOAD_MAX_CONTAINER_ITEMS:
        raise IntegrityError("payload_container_limit", "schema payload map is too large")
    if any(not isinstance(key, str) for key in values):
        raise IntegrityError("unsupported_payload_value", "schema payload map key is invalid")
    chunks = [_encode_uvarint(len(values))]
    for key in sorted(values, key=lambda item: item.encode("utf-8")):
        chunks.append(_encode_string(key))
        chunks.append(_encode_value(values[key]))
    return b"".join(chunks)


def _decode_mapping(
    data: bytes,
    position: int,
) -> tuple[dict[str, Any], int]:
    count, position = _decode_uvarint(data, position)
    if count > SCHEMA_PAYLOAD_MAX_CONTAINER_ITEMS:
        raise IntegrityError("payload_container_limit", "schema payload map is too large")
    values: dict[str, Any] = {}
    for _ in range(count):
        key, position = _decode_string(data, position)
        if key in values:
            raise IntegrityError("invalid_payload", "schema payload map key is duplicated")
        value, position = _decode_value(data, position)
        values[key] = value
    return values, position


def _schema_map_from_inputs(
    schema: Any | None,
    manifest: Mapping[str, Any] | None,
) -> dict[str, SchemaDescriptor]:
    result: dict[str, SchemaDescriptor] = {}

    def add_one(raw: Any, expected_key: str | None = None) -> None:
        if isinstance(raw, SchemaDescriptor):
            descriptor = raw
        elif isinstance(raw, Mapping):
            descriptor = SchemaDescriptor.from_json(dict(raw))
        else:
            raise StorageError(
                "schema_metadata_invalid",
                "schema-aware payload received an invalid schema descriptor",
            )
        if expected_key is not None and descriptor.schema_fp != expected_key:
            raise StorageError(
                "schema_metadata_invalid",
                "schema-aware payload schema key does not match its fingerprint",
            )
        result[descriptor.schema_fp] = descriptor

    if isinstance(schema, SchemaDescriptor):
        add_one(schema)
    elif isinstance(schema, Mapping):
        if "schema_fp" in schema:
            add_one(schema)
        else:
            for key, value in schema.items():
                add_one(value, str(key))

    if manifest is not None:
        raw_schemas = manifest.get("schemas")
        if isinstance(raw_schemas, Mapping):
            for key, value in raw_schemas.items():
                add_one(value, str(key))

    if not result:
        raise StorageError(
            "schema_metadata_missing",
            "schema-aware payload requires at least one schema descriptor",
        )
    return dict(sorted(result.items()))


def _metadata_from_inputs(
    schema: Any | None,
    manifest: Mapping[str, Any] | None,
) -> tuple[dict[str, Any], dict[str, SchemaDescriptor]]:
    schemas = _schema_map_from_inputs(schema, manifest)
    normalizer_version = None
    if manifest is not None and manifest.get("normalizer_version") is not None:
        normalizer_version = str(manifest["normalizer_version"])
    metadata = {
        "codec": SCHEMA_PAYLOAD_FORMAT_ID,
        "version": SCHEMA_PAYLOAD_VERSION,
        "normalizer_version": normalizer_version,
        "schemas": {
            key: value.to_json()
            for key, value in schemas.items()
        },
    }
    return metadata, schemas


def _reject_duplicate_json_keys(
    pairs: list[tuple[str, Any]],
) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError(f"duplicate metadata key: {key}")
        result[key] = value
    return result


def _encode_field(value: Any) -> bytes:
    if not isinstance(value, Mapping):
        return bytes([_FIELD_GENERIC]) + _encode_value(value)
    presence = value.get("presence")
    if hasattr(presence, "value"):
        presence = presence.value
    if not isinstance(presence, str) or presence not in _PRESENCE_CODES:
        return bytes([_FIELD_GENERIC]) + _encode_value(dict(value))
    flags = 0
    if "raw" in value:
        flags |= _FIELD_RAW
    if "display" in value:
        flags |= _FIELD_DISPLAY
    if "diagnostic" in value:
        flags |= _FIELD_DIAGNOSTIC
    extras = {
        str(key): item
        for key, item in value.items()
        if key not in {"presence", "raw", "display", "diagnostic"}
    }
    chunks = [
        bytes([_FIELD_COMPACT, _PRESENCE_CODES[presence], flags]),
    ]
    for bit, key in (
        (_FIELD_RAW, "raw"),
        (_FIELD_DISPLAY, "display"),
        (_FIELD_DIAGNOSTIC, "diagnostic"),
    ):
        if flags & bit:
            chunks.append(_encode_value(value[key]))
    chunks.append(_encode_mapping(extras))
    return b"".join(chunks)


def _decode_field(
    data: bytes,
    position: int,
) -> tuple[Any, int]:
    raw_marker, position = _take(data, position, 1)
    marker = raw_marker[0]
    if marker == _FIELD_GENERIC:
        return _decode_value(data, position)
    if marker != _FIELD_COMPACT:
        raise IntegrityError("invalid_payload", "schema payload field marker is invalid")
    raw_state, position = _take(data, position, 1)
    state = _PRESENCE_NAMES.get(raw_state[0])
    if state is None:
        raise IntegrityError("invalid_payload", "schema payload presence state is invalid")
    raw_flags, position = _take(data, position, 1)
    flags = raw_flags[0]
    if flags & ~(_FIELD_RAW | _FIELD_DISPLAY | _FIELD_DIAGNOSTIC):
        raise IntegrityError("invalid_payload", "schema payload field flags are invalid")
    value: dict[str, Any] = {"presence": state}
    for bit, key in (
        (_FIELD_RAW, "raw"),
        (_FIELD_DISPLAY, "display"),
        (_FIELD_DIAGNOSTIC, "diagnostic"),
    ):
        if flags & bit:
            value[key], position = _decode_value(data, position)
    extras, position = _decode_mapping(data, position)
    for key in extras:
        if key in value:
            raise IntegrityError("invalid_payload", "schema payload field key is duplicated")
    value.update(extras)
    return value, position


def _encode_record(
    record: Mapping[str, Any],
    *,
    schema_ids: Mapping[str, int],
    schemas: Mapping[str, SchemaDescriptor],
) -> bytes:
    if not isinstance(record, Mapping):
        raise IntegrityError("invalid_payload", "schema payload record is not an object")
    schema_fp = record.get("schema_fp")
    if not isinstance(schema_fp, str) or schema_fp not in schema_ids:
        raise IntegrityError(
            "schema_metadata_invalid",
            "schema payload record references an unknown schema",
        )
    schema = schemas[schema_fp]
    fields = record.get("fields")
    if not isinstance(fields, Mapping):
        raise IntegrityError("invalid_payload", "schema payload fields are not an object")
    for key in fields:
        if not isinstance(key, str):
            raise IntegrityError("invalid_payload", "schema payload field name is invalid")
    chunks = [_encode_uvarint(schema_ids[schema_fp])]
    for key in ("occurrence_id", "canonical_record_id", "import_id"):
        value = record.get(key)
        if not isinstance(value, str):
            raise IntegrityError("invalid_payload", f"schema payload {key} is invalid")
        chunks.append(_encode_string(value))
    row_ordinal = record.get("row_ordinal")
    if type(row_ordinal) is not int or row_ordinal < 0:
        raise IntegrityError("invalid_payload", "schema payload row ordinal is invalid")
    chunks.append(_encode_uvarint(row_ordinal))

    field_names = tuple(field.name for field in schema.view.fields)
    mask_length = (len(field_names) + 7) // 8
    mask = bytearray(mask_length)
    for index, name in enumerate(field_names):
        if name in fields:
            mask[index >> 3] |= 1 << (index & 7)
    chunks.append(_encode_uvarint(len(field_names)))
    chunks.append(bytes(mask))
    for name in field_names:
        if name in fields:
            chunks.append(_encode_field(fields[name]))
    extras = {
        str(key): value
        for key, value in fields.items()
        if key not in field_names
    }
    chunks.append(_encode_mapping(extras))

    if "provenance" in record:
        chunks.append(b"\x01")
        chunks.append(_encode_value(record["provenance"]))
    else:
        chunks.append(b"\x00")

    top_level_known = {
        "occurrence_id",
        "canonical_record_id",
        "import_id",
        "row_ordinal",
        "schema_fp",
        "fields",
        "provenance",
    }
    chunks.append(
        _encode_mapping(
            {
                str(key): value
                for key, value in record.items()
                if key not in top_level_known
            }
        )
    )
    return b"".join(chunks)


def _decode_record(
    data: bytes,
    *,
    schemas: Sequence[SchemaDescriptor],
) -> dict[str, Any]:
    position = 0
    schema_id, position = _decode_uvarint(data, position)
    if schema_id >= len(schemas):
        raise IntegrityError("schema_metadata_invalid", "schema payload schema ID is invalid")
    schema = schemas[schema_id]
    occurrence_id, position = _decode_string(data, position)
    canonical_record_id, position = _decode_string(data, position)
    import_id, position = _decode_string(data, position)
    row_ordinal, position = _decode_uvarint(data, position)
    field_count, position = _decode_uvarint(data, position)
    expected_field_count = len(schema.view.fields)
    if field_count != expected_field_count:
        raise IntegrityError("schema_metadata_invalid", "schema payload field count is invalid")
    mask_length = (field_count + 7) // 8
    mask, position = _take(data, position, mask_length)
    if field_count % 8 and mask and mask[-1] & (0xFF << (field_count % 8)):
        raise IntegrityError("invalid_payload", "schema payload field mask has extra bits")
    fields: dict[str, Any] = {}
    for index, field in enumerate(schema.view.fields):
        if mask[index >> 3] & (1 << (index & 7)):
            fields[field.name], position = _decode_field(data, position)
    extras, position = _decode_mapping(data, position)
    for key in extras:
        if key in fields:
            raise IntegrityError("invalid_payload", "schema payload field name is duplicated")
    fields.update(extras)

    raw_provenance, position = _take(data, position, 1)
    if raw_provenance[0] == 1:
        provenance, position = _decode_value(data, position)
    elif raw_provenance[0] == 0:
        provenance = None
    else:
        raise IntegrityError("invalid_payload", "schema payload provenance marker is invalid")
    top_level_extras, position = _decode_mapping(data, position)
    record: dict[str, Any] = {
        "occurrence_id": occurrence_id,
        "canonical_record_id": canonical_record_id,
        "import_id": import_id,
        "row_ordinal": row_ordinal,
        "schema_fp": schema.schema_fp,
        "fields": fields,
    }
    if raw_provenance[0] == 1:
        record["provenance"] = provenance
    for key in top_level_extras:
        if key in record:
            raise IntegrityError("invalid_payload", "schema payload top-level key is duplicated")
    record.update(top_level_extras)
    if position != len(data):
        raise IntegrityError("invalid_payload", "schema payload row has trailing bytes")
    return record


def _canonical_record_bytes(record: Mapping[str, Any]) -> bytes:
    try:
        return canonical_json(record).encode("utf-8")
    except (TypeError, ValueError):
        return b"LCR4-TYPED\x00" + _encode_value(dict(record))


def _digest_update(digest: Any, record: Mapping[str, Any]) -> None:
    value = _canonical_record_bytes(record)
    digest.update(_U64.pack(len(value)))
    digest.update(value)


@dataclass(frozen=True, slots=True)
class SchemaPayloadArtifact:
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


class SchemaPayloadWriter:
    """Write a schema-aware binary payload for the non-serving shadow lane."""

    format_id = SCHEMA_PAYLOAD_FORMAT_ID

    def __init__(
        self,
        path: str | Path,
        *,
        schema: Any | None = None,
        manifest: Mapping[str, Any] | None = None,
        block_target: int = SCHEMA_PAYLOAD_DEFAULT_BLOCK_TARGET,
        max_frame_bytes: int = SCHEMA_PAYLOAD_MAX_FRAME_BYTES,
        max_decoded_block_bytes: int = SCHEMA_PAYLOAD_MAX_DECODED_BLOCK_BYTES,
        max_compressed_block_bytes: int = SCHEMA_PAYLOAD_MAX_COMPRESSED_BLOCK_BYTES,
        max_output_bytes: int | None = None,
    ):
        if type(block_target) is not int or block_target <= 0:
            raise ValueError("block_target must be positive")
        if type(max_frame_bytes) is not int or max_frame_bytes <= 0:
            raise ValueError("max_frame_bytes must be positive")
        if type(max_decoded_block_bytes) is not int or max_decoded_block_bytes <= 0:
            raise ValueError("max_decoded_block_bytes must be positive")
        if type(max_compressed_block_bytes) is not int or max_compressed_block_bytes <= 0:
            raise ValueError("max_compressed_block_bytes must be positive")
        if max_output_bytes is not None and (
            type(max_output_bytes) is not int or max_output_bytes <= 0
        ):
            raise ValueError("max_output_bytes must be positive")
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.block_target = block_target
        self.max_frame_bytes = max_frame_bytes
        self.max_decoded_block_bytes = max_decoded_block_bytes
        self.max_compressed_block_bytes = max_compressed_block_bytes
        self.max_output_bytes = max_output_bytes
        self.metadata, self.schemas_by_fp = _metadata_from_inputs(schema, manifest)
        self.schema_fps = tuple(self.schemas_by_fp)
        self.schema_ids = {
            value: index
            for index, value in enumerate(self.schema_fps)
        }
        self._schemas = tuple(self.schemas_by_fp[value] for value in self.schema_fps)
        metadata_bytes = canonical_json(self.metadata).encode("utf-8")
        if len(metadata_bytes) > SCHEMA_PAYLOAD_MAX_METADATA_BYTES:
            raise StorageError("payload_metadata_limit", "schema payload metadata is too large")
        self._metadata_bytes = metadata_bytes
        self.handle = self.path.open("w+b")
        self._write_header(row_count=0)
        write_all(self.handle, metadata_bytes)
        if (
            self.max_output_bytes is not None
            and self.handle.tell() > self.max_output_bytes
        ):
            self.handle.close()
            self._closed = True
            self.path.unlink(missing_ok=True)
            raise IntegrityError(
                "payload_output_limit",
                "schema payload metadata exceeds its output budget",
            )
        self._buffer = bytearray()
        self._block_row_start = 0
        self._row_count = 0
        self._blocks: list[dict[str, int | bytes]] = []
        self._digest = hashlib.sha256()
        self._closed = False
        self._artifact: SchemaPayloadArtifact | None = None

    def _write_header(self, *, row_count: int) -> None:
        self.handle.seek(0)
        write_all(
            self.handle,
            _HEADER.pack(
                SCHEMA_PAYLOAD_MAGIC,
                SCHEMA_PAYLOAD_VERSION,
                SCHEMA_PAYLOAD_COMPRESSION_ZLIB,
                0,
                self.block_target,
                len(self._metadata_bytes) if hasattr(self, "_metadata_bytes") else 0,
                row_count,
            ),
        )
        self.handle.seek(0, os.SEEK_END)

    def append(self, record: Mapping[str, Any]) -> tuple[int, int]:
        if self._closed:
            raise StorageError("payload_closed", "schema payload writer is closed")
        encoded = _encode_record(
            record,
            schema_ids=self.schema_ids,
            schemas=self.schemas_by_fp,
        )
        if len(encoded) > self.max_frame_bytes:
            raise IntegrityError("record_too_large", "schema payload row exceeds the frame limit")
        frame = _encode_uvarint(len(encoded)) + encoded
        if len(frame) > self.max_decoded_block_bytes:
            raise IntegrityError("payload_block_limit", "schema payload row exceeds block limits")
        if self._buffer and len(self._buffer) + len(frame) > self.block_target:
            self._seal_block()
        if len(self._buffer) + len(frame) > self.max_decoded_block_bytes:
            raise IntegrityError("payload_block_limit", "schema payload block exceeds its limit")
        row_index = self._row_count
        self._buffer.extend(frame)
        self._row_count += 1
        _digest_update(self._digest, record)
        return row_index, len(frame)

    def _seal_block(self) -> None:
        if not self._buffer:
            return
        if len(self._blocks) >= SCHEMA_PAYLOAD_MAX_BLOCKS:
            raise IntegrityError(
                "payload_directory_limit",
                "schema payload has too many blocks",
            )
        projected_directory = (
            _DIRECTORY_HEADER.size
            + (len(self._blocks) + 1) * _DIRECTORY_ENTRY.size
        )
        if projected_directory > SCHEMA_PAYLOAD_MAX_DIRECTORY_BYTES:
            raise IntegrityError(
                "payload_directory_limit",
                "schema payload directory is too large",
            )
        raw = bytes(self._buffer)
        if len(raw) > self.max_decoded_block_bytes:
            raise IntegrityError("payload_block_limit", "schema payload block exceeds its limit")
        compressed = zlib.compress(raw, 6)
        if len(compressed) > self.max_compressed_block_bytes:
            raise IntegrityError("payload_block_limit", "schema payload compressed block exceeds its limit")
        projected_output_bytes = (
            self.handle.tell()
            + _BLOCK_HEADER.size
            + len(compressed)
            + _DIRECTORY_HEADER.size
            + (len(self._blocks) + 1) * _DIRECTORY_ENTRY.size
            + _FOOTER.size
        )
        if (
            self.max_output_bytes is not None
            and projected_output_bytes > self.max_output_bytes
        ):
            raise IntegrityError(
                "payload_output_limit",
                f"schema payload output exceeds its budget: {projected_output_bytes}",
            )
        physical = self.handle.tell()
        crc32 = zlib.crc32(raw) & 0xFFFFFFFF
        write_all(
            self.handle,
            _BLOCK_HEADER.pack(
                _BLOCK_MAGIC,
                SCHEMA_PAYLOAD_VERSION,
                SCHEMA_PAYLOAD_COMPRESSION_ZLIB,
                0,
                len(raw),
                len(compressed),
                self._block_row_start,
                self._row_count - self._block_row_start,
                crc32,
            ),
        )
        write_all(self.handle, compressed)
        self._blocks.append(
            {
                "row_start": self._block_row_start,
                "physical": physical,
                "compressed_length": len(compressed),
                "raw_length": len(raw),
                "row_count": self._row_count - self._block_row_start,
                "crc32": crc32,
                "digest": hashlib.sha256(raw).digest(),
            }
        )
        self._block_row_start = self._row_count
        self._buffer = bytearray()

    def write_records(self, rows: Iterable[Mapping[str, Any]]) -> SchemaPayloadArtifact:
        try:
            for record in rows:
                self.append(record)
            return self.close()
        except BaseException:
            self.abort()
            raise

    def close(self) -> SchemaPayloadArtifact:
        if self._artifact is not None:
            return self._artifact
        if self._closed:
            raise StorageError("payload_closed", "schema payload writer closed without an artifact")
        try:
            self._seal_block()
            directory = bytearray(
                _DIRECTORY_HEADER.pack(
                    _DIRECTORY_MAGIC,
                    SCHEMA_PAYLOAD_VERSION,
                    0,
                    0,
                    len(self._blocks),
                    self._row_count,
                )
            )
            for block in self._blocks:
                directory.extend(
                    _DIRECTORY_ENTRY.pack(
                        int(block["row_start"]),
                        int(block["physical"]),
                        int(block["compressed_length"]),
                        int(block["raw_length"]),
                        int(block["row_count"]),
                        int(block["crc32"]),
                        bytes(block["digest"]),
                    )
                )
            if len(directory) > SCHEMA_PAYLOAD_MAX_DIRECTORY_BYTES:
                raise IntegrityError("payload_directory_limit", "schema payload directory is too large")
            directory_digest = hashlib.sha256(directory).digest()
            canonical_digest = self._digest.digest()
            write_all(self.handle, bytes(directory))
            write_all(
                self.handle,
                _FOOTER.pack(
                    len(directory),
                    self._row_count,
                    canonical_digest,
                    directory_digest,
                    hashlib.sha256(self._metadata_bytes).digest(),
                    _FOOTER_MAGIC,
                ),
            )
            self._write_header(row_count=self._row_count)
            self.handle.flush()
            os.fsync(self.handle.fileno())
            self.handle.close()
            self._closed = True
            byte_length, sha256 = _file_digest(self.path)
            self._artifact = SchemaPayloadArtifact(
                path=self.path,
                format_id=self.format_id,
                byte_length=byte_length,
                sha256=sha256,
                row_count=self._row_count,
                block_count=len(self._blocks),
                metadata=dict(self.metadata),
            )
            return self._artifact
        except BaseException:
            self.abort()
            raise

    def abort(self) -> None:
        if self._artifact is not None:
            return
        if not self._closed:
            try:
                self.handle.close()
            except Exception:
                pass
            self._closed = True
        self.path.unlink(missing_ok=True)

    def __enter__(self) -> "SchemaPayloadWriter":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        if exc_type is None:
            self.close()
        else:
            self.abort()


@dataclass(frozen=True, slots=True)
class _BlockEntry:
    row_start: int
    physical: int
    compressed_length: int
    raw_length: int
    row_count: int
    crc32: int
    digest: bytes


class SchemaPayloadReader:
    """Bounded random-access reader for schema-aware shadow payloads."""

    format_id = SCHEMA_PAYLOAD_FORMAT_ID

    def __init__(
        self,
        path: str | Path,
        *,
        max_frame_bytes: int = SCHEMA_PAYLOAD_MAX_FRAME_BYTES,
        max_decoded_block_bytes: int = SCHEMA_PAYLOAD_MAX_DECODED_BLOCK_BYTES,
        max_compressed_block_bytes: int = SCHEMA_PAYLOAD_MAX_COMPRESSED_BLOCK_BYTES,
        max_directory_bytes: int = SCHEMA_PAYLOAD_MAX_DIRECTORY_BYTES,
        max_blocks: int = SCHEMA_PAYLOAD_MAX_BLOCKS,
    ):
        self.path = Path(path)
        self.max_frame_bytes = max_frame_bytes
        self.max_decoded_block_bytes = max_decoded_block_bytes
        self.max_compressed_block_bytes = max_compressed_block_bytes
        self.max_directory_bytes = max_directory_bytes
        self.max_blocks = max_blocks
        self.handle = self.path.open("rb")
        self._closed = False
        self._cache_index: int | None = None
        self._cache_data = b""
        try:
            self._parse()
        except BaseException:
            self.close()
            raise

    def _parse(self) -> None:
        size = self.path.stat().st_size
        if size < _HEADER.size + _FOOTER.size:
            raise IntegrityError("truncated_payload", "schema payload file is too small")
        self.handle.seek(0)
        header = self.handle.read(_HEADER.size)
        (
            magic,
            version,
            compression,
            flags,
            block_target,
            metadata_length,
            header_row_count,
        ) = _HEADER.unpack(header)
        if (
            magic != SCHEMA_PAYLOAD_MAGIC
            or version != SCHEMA_PAYLOAD_VERSION
            or compression != SCHEMA_PAYLOAD_COMPRESSION_ZLIB
            or flags != 0
            or block_target <= 0
        ):
            raise IntegrityError("invalid_payload", "schema payload header is invalid")
        if metadata_length > SCHEMA_PAYLOAD_MAX_METADATA_BYTES:
            raise IntegrityError("payload_metadata_limit", "schema payload metadata is too large")
        metadata_bytes = self.handle.read(metadata_length)
        if len(metadata_bytes) != metadata_length:
            raise IntegrityError("truncated_payload", "schema payload metadata is truncated")
        try:
            metadata = json.loads(
                metadata_bytes.decode("utf-8"),
                object_pairs_hook=_reject_duplicate_json_keys,
            )
        except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
            raise IntegrityError("invalid_payload", "schema payload metadata is invalid") from exc
        if (
            not isinstance(metadata, dict)
            or set(metadata) != {"codec", "version", "normalizer_version", "schemas"}
            or metadata["codec"] != SCHEMA_PAYLOAD_FORMAT_ID
            or metadata["version"] != SCHEMA_PAYLOAD_VERSION
            or not isinstance(metadata["schemas"], dict)
        ):
            raise IntegrityError("invalid_payload", "schema payload metadata shape is invalid")
        schemas: dict[str, SchemaDescriptor] = {}
        for key, raw_schema in metadata["schemas"].items():
            if not isinstance(key, str) or not isinstance(raw_schema, dict):
                raise IntegrityError("schema_metadata_invalid", "schema payload schema table is invalid")
            descriptor = SchemaDescriptor.from_json(raw_schema)
            if descriptor.schema_fp != key:
                raise IntegrityError("schema_metadata_invalid", "schema payload schema fingerprint is invalid")
            schemas[key] = descriptor
        if not schemas:
            raise IntegrityError("schema_metadata_invalid", "schema payload schema table is empty")
        self.metadata = metadata
        self.schema_fps = tuple(sorted(schemas))
        self.schemas = tuple(schemas[key] for key in self.schema_fps)
        footer_start = size - _FOOTER.size
        self.handle.seek(footer_start)
        footer = self.handle.read(_FOOTER.size)
        (
            directory_length,
            footer_row_count,
            canonical_digest,
            directory_digest,
            metadata_digest,
            footer_magic,
        ) = _FOOTER.unpack(footer)
        if footer_magic != _FOOTER_MAGIC:
            raise IntegrityError("invalid_payload", "schema payload footer is invalid")
        if hashlib.sha256(metadata_bytes).digest() != metadata_digest:
            raise IntegrityError(
                "payload_checksum_mismatch",
                "schema payload metadata checksum is invalid",
            )
        if directory_length > self.max_directory_bytes:
            raise IntegrityError("payload_directory_limit", "schema payload directory is too large")
        directory_start = footer_start - directory_length
        metadata_end = _HEADER.size + metadata_length
        if directory_start < metadata_end:
            raise IntegrityError("invalid_payload", "schema payload directory range is invalid")
        self.handle.seek(directory_start)
        directory = self.handle.read(directory_length)
        if len(directory) != directory_length:
            raise IntegrityError("truncated_payload", "schema payload directory is truncated")
        if hashlib.sha256(directory).digest() != directory_digest:
            raise IntegrityError("payload_checksum_mismatch", "schema payload directory checksum is invalid")
        if len(directory) < _DIRECTORY_HEADER.size:
            raise IntegrityError("truncated_payload", "schema payload directory header is truncated")
        (
            directory_magic,
            directory_version,
            directory_flags,
            directory_reserved,
            block_count,
            directory_row_count,
        ) = _DIRECTORY_HEADER.unpack(directory[: _DIRECTORY_HEADER.size])
        if (
            directory_magic != _DIRECTORY_MAGIC
            or directory_version != SCHEMA_PAYLOAD_VERSION
            or directory_flags != 0
            or directory_reserved != 0
            or block_count > self.max_blocks
            or header_row_count != footer_row_count
            or header_row_count != directory_row_count
        ):
            raise IntegrityError("invalid_payload", "schema payload directory header is invalid")
        expected_directory_length = _DIRECTORY_HEADER.size + block_count * _DIRECTORY_ENTRY.size
        if expected_directory_length != directory_length:
            raise IntegrityError("invalid_payload", "schema payload directory length is invalid")
        entries: list[_BlockEntry] = []
        position = _DIRECTORY_HEADER.size
        previous_row_end = 0
        previous_physical_end = metadata_end
        for _ in range(block_count):
            end = position + _DIRECTORY_ENTRY.size
            (
                row_start,
                physical,
                compressed_length,
                raw_length,
                row_count,
                crc32,
                digest,
            ) = _DIRECTORY_ENTRY.unpack(directory[position:end])
            position = end
            if (
                row_start != previous_row_end
                or row_count <= 0
                or physical < previous_physical_end
                or compressed_length <= 0
                or compressed_length > self.max_compressed_block_bytes
                or raw_length <= 0
                or raw_length > self.max_decoded_block_bytes
                or physical + _BLOCK_HEADER.size + compressed_length > directory_start
            ):
                raise IntegrityError("invalid_payload", "schema payload block directory entry is invalid")
            entries.append(
                _BlockEntry(
                    row_start=row_start,
                    physical=physical,
                    compressed_length=compressed_length,
                    raw_length=raw_length,
                    row_count=row_count,
                    crc32=crc32,
                    digest=digest,
                )
            )
            previous_row_end = row_start + row_count
            previous_physical_end = physical + _BLOCK_HEADER.size + compressed_length
        if position != len(directory) or previous_row_end != header_row_count:
            raise IntegrityError("invalid_payload", "schema payload directory does not cover all rows")
        self.row_count = header_row_count
        self._canonical_digest = canonical_digest
        self._blocks = entries
        self._block_starts = [entry.row_start for entry in entries]

    def _read_block(self, index: int) -> bytes:
        if self._closed:
            raise IntegrityError("snapshot_expired", "schema payload reader is closed")
        if self._cache_index == index:
            return self._cache_data
        entry = self._blocks[index]
        self.handle.seek(entry.physical)
        header = self.handle.read(_BLOCK_HEADER.size)
        if len(header) != _BLOCK_HEADER.size:
            raise IntegrityError("truncated_payload", "schema payload block header is truncated")
        (
            magic,
            version,
            compression,
            flags,
            raw_length,
            compressed_length,
            row_start,
            row_count,
            crc32,
        ) = _BLOCK_HEADER.unpack(header)
        if (
            magic != _BLOCK_MAGIC
            or version != SCHEMA_PAYLOAD_VERSION
            or compression != SCHEMA_PAYLOAD_COMPRESSION_ZLIB
            or flags != 0
            or raw_length != entry.raw_length
            or compressed_length != entry.compressed_length
            or row_start != entry.row_start
            or row_count != entry.row_count
            or crc32 != entry.crc32
        ):
            raise IntegrityError("invalid_payload", "schema payload block header does not match its directory")
        compressed = self.handle.read(entry.compressed_length)
        if len(compressed) != entry.compressed_length:
            raise IntegrityError("truncated_payload", "schema payload block is truncated")
        try:
            decompressor = zlib.decompressobj()
            raw = decompressor.decompress(compressed, entry.raw_length + 1)
            if len(raw) <= entry.raw_length:
                raw += decompressor.flush(entry.raw_length + 1 - len(raw))
        except zlib.error as exc:
            raise IntegrityError("invalid_payload", "schema payload block failed decompression") from exc
        if (
            len(raw) != entry.raw_length
            or not decompressor.eof
            or decompressor.unconsumed_tail
            or decompressor.unused_data
        ):
            raise IntegrityError("payload_expansion_limit", "schema payload decompression exceeded its limit")
        if (zlib.crc32(raw) & 0xFFFFFFFF) != entry.crc32:
            raise IntegrityError("payload_checksum_mismatch", "schema payload block CRC is invalid")
        if hashlib.sha256(raw).digest() != entry.digest:
            raise IntegrityError("payload_checksum_mismatch", "schema payload block digest is invalid")
        self._cache_index = index
        self._cache_data = raw
        return raw

    def _iter_block(self, index: int) -> Iterator[tuple[int, dict[str, Any]]]:
        entry = self._blocks[index]
        data = self._read_block(index)
        position = 0
        for local_row in range(entry.row_count):
            frame_length, position = _decode_uvarint(data, position)
            if frame_length > self.max_frame_bytes:
                raise IntegrityError("record_too_large", "schema payload frame is too large")
            frame, position = _take(data, position, frame_length)
            record = _decode_record(frame, schemas=self.schemas)
            yield entry.row_start + local_row, record
        if position != len(data):
            raise IntegrityError("invalid_payload", "schema payload block has trailing bytes")

    def iter_records(self) -> Iterator[tuple[int, dict[str, Any]]]:
        if self._closed:
            raise IntegrityError("snapshot_expired", "schema payload reader is closed")
        for index in range(len(self._blocks)):
            yield from self._iter_block(index)

    def iter_block(self, block_id: int) -> Iterator[tuple[int, dict[str, Any]]]:
        if type(block_id) is not int or block_id < 0 or block_id >= len(self._blocks):
            raise IntegrityError("invalid_locator", "schema payload block ID is invalid")
        yield from self._iter_block(block_id)

    def read_at(self, row_ordinal: int) -> dict[str, Any]:
        if type(row_ordinal) is not int or row_ordinal < 0 or row_ordinal >= self.row_count:
            raise IntegrityError("invalid_locator", "schema payload row ordinal is invalid")
        index = bisect.bisect_right(self._block_starts, row_ordinal) - 1
        for current, record in self._iter_block(index):
            if current == row_ordinal:
                return record
        raise IntegrityError("invalid_locator", "schema payload row ordinal is not addressable")

    def read_occurrence(self, occurrence_id: str) -> dict[str, Any]:
        for _, record in self.iter_records():
            if record.get("occurrence_id") == occurrence_id:
                return record
        raise IntegrityError("occurrence_not_found", "schema payload occurrence was not found")

    def verify(self) -> dict[str, Any]:
        digest = hashlib.sha256()
        count = 0
        for _, record in self.iter_records():
            _digest_update(digest, record)
            count += 1
        if count != self.row_count or digest.digest() != self._canonical_digest:
            raise IntegrityError("payload_checksum_mismatch", "schema payload canonical digest is invalid")
        return {
            "status": "PASS",
            "format_id": self.format_id,
            "row_count": count,
            "block_count": len(self._blocks),
            "canonical_digest": digest.hexdigest(),
            "schema_fps": list(self.schema_fps),
        }

    def close(self) -> None:
        if not self._closed:
            self.handle.close()
            self._closed = True

    def __enter__(self) -> "SchemaPayloadReader":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()


class SchemaPayloadCodec:
    """Small codec interface hiding the schema-aware shadow implementation."""

    format_id = SCHEMA_PAYLOAD_FORMAT_ID

    def write_segment(
        self,
        rows: Iterable[Mapping[str, Any]],
        *,
        path: str | Path,
        schema: Any | None = None,
        manifest: Mapping[str, Any] | None = None,
        block_target: int = SCHEMA_PAYLOAD_DEFAULT_BLOCK_TARGET,
        max_output_bytes: int | None = None,
    ) -> SchemaPayloadArtifact:
        writer = SchemaPayloadWriter(
            path,
            schema=schema,
            manifest=manifest,
            block_target=block_target,
            max_output_bytes=max_output_bytes,
        )
        return writer.write_records(rows)

    def open_segment(self, artifact: SchemaPayloadArtifact | str | Path) -> SchemaPayloadReader:
        path = artifact.path if isinstance(artifact, SchemaPayloadArtifact) else Path(artifact)
        return SchemaPayloadReader(path)

    def read_occurrence(
        self,
        artifact: SchemaPayloadArtifact | str | Path,
        occurrence_id: str,
    ) -> dict[str, Any]:
        with self.open_segment(artifact) as reader:
            return reader.read_occurrence(occurrence_id)

    def verify(self, artifact: SchemaPayloadArtifact | str | Path) -> dict[str, Any]:
        with self.open_segment(artifact) as reader:
            return reader.verify()


def schema_payload_differential_compare(
    lcr2_path: str | Path,
    schema_payload_path: str | Path,
) -> dict[str, Any]:
    compared = 0
    left_digest = hashlib.sha256()
    right_digest = hashlib.sha256()
    sentinel = object()
    with (
        LCRReader(lcr2_path) as left,
        SchemaPayloadReader(schema_payload_path) as right,
    ):
        left_iter = left.iter_records()
        right_iter = right.iter_records()
        while True:
            left_item = next(left_iter, sentinel)
            right_item = next(right_iter, sentinel)
            if left_item is sentinel or right_item is sentinel:
                if left_item is not right_item:
                    raise IntegrityError(
                        "payload_differential_mismatch",
                        "LCR2 and schema-aware payload row counts differ",
                    )
                break
            _, _, left_record = left_item
            right_row, right_record = right_item
            if right_row != compared:
                raise IntegrityError(
                    "payload_differential_mismatch",
                    "schema-aware payload row ordinals are not contiguous",
                )
            left_bytes = _canonical_record_bytes(left_record)
            right_bytes = _canonical_record_bytes(right_record)
            if left_bytes != right_bytes:
                raise IntegrityError(
                    "payload_differential_mismatch",
                    f"schema-aware payload row mismatch at row {compared}",
                )
            left_digest.update(_U64.pack(len(left_bytes)))
            left_digest.update(left_bytes)
            right_digest.update(_U64.pack(len(right_bytes)))
            right_digest.update(right_bytes)
            compared += 1
        if left_digest.digest() != right_digest.digest():
            raise IntegrityError(
                "payload_differential_mismatch",
                "schema-aware payload canonical digests differ",
            )
        right_report = right.verify()
        if right_report["row_count"] != compared:
            raise IntegrityError(
                "payload_differential_mismatch",
                "schema-aware payload verification count differs",
            )
    return {
        "status": "PASS",
        "format_id": SCHEMA_PAYLOAD_FORMAT_ID,
        "rows": compared,
        "canonical_digest": left_digest.hexdigest(),
        "schema_fps": right_report["schema_fps"],
    }


@dataclass(frozen=True, slots=True)
class SchemaShadowWriteConfig:
    enabled: bool = True
    differential_check: bool = True
    retain_artifact: bool = False
    block_target: int = SCHEMA_PAYLOAD_DEFAULT_BLOCK_TARGET

    @classmethod
    def from_environment(cls) -> "SchemaShadowWriteConfig":
        def flag(name: str, default: bool) -> bool:
            value = os.environ.get(name)
            if value is None:
                return default
            return value.strip().casefold() not in {"0", "false", "no", "off"}

        raw_target = os.environ.get("LEAD_AGGREGATOR_LCR4_BLOCK_TARGET")
        target = SCHEMA_PAYLOAD_DEFAULT_BLOCK_TARGET
        if raw_target is not None:
            try:
                target = int(raw_target)
            except ValueError as exc:
                raise StorageError(
                    "invalid_schema_shadow_config",
                    "LEAD_AGGREGATOR_LCR4_BLOCK_TARGET must be an integer",
                ) from exc
        if target <= 0:
            raise StorageError(
                "invalid_schema_shadow_config",
                "LEAD_AGGREGATOR_LCR4_BLOCK_TARGET must be positive",
            )
        enabled = flag("LEAD_AGGREGATOR_LCR4_SHADOW_WRITE", True)
        differential_check = flag("LEAD_AGGREGATOR_LCR4_DIFFERENTIAL_CHECK", True)
        if enabled and not differential_check:
            raise StorageError(
                "schema_shadow_validation_disabled",
                "schema-aware shadow-write requires differential checking; disable the shadow lane instead",
            )
        return cls(
            enabled=enabled,
            differential_check=differential_check,
            retain_artifact=flag("LEAD_AGGREGATOR_LCR4_RETAIN_SHADOW", False),
            block_target=target,
        )


def schema_payload_shadow_context(
    path: str | Path,
    *,
    schema: Any,
    manifest: Mapping[str, Any] | None = None,
    config: SchemaShadowWriteConfig | None = None,
) -> Any:
    settings = config or SchemaShadowWriteConfig.from_environment()
    if not settings.enabled:
        return nullcontext(None)
    return SchemaPayloadWriter(
        path,
        schema=schema,
        manifest=manifest,
        block_target=settings.block_target,
    )


def schema_payload_shadow_write_and_compare(
    lcr2_path: str | Path,
    schema_payload_path: str | Path,
) -> dict[str, Any]:
    return schema_payload_differential_compare(lcr2_path, schema_payload_path)
