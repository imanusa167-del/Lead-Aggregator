from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import struct
import threading
import zlib
from dataclasses import dataclass
from itertools import groupby
from pathlib import Path
from typing import Any, Iterator

from phase0.contract import FieldValue, Presence
from phase0.planner import tokenize_text

from .errors import IntegrityError, StorageError
from .io import write_all
from .lcr import LCRReader


POSTINGS_FORMAT = "postings-v1-delta-uvarint-crc32"
BINARY_LEXICON_FORMAT = "postings-v2-binary-lexicon-v1"
LEXICON_FORMAT = "lead-aggregator-postings-lexicon-v1"
CODEC = "delta-uvarint-v1"
HEX_DIGITS = set("0123456789abcdef")


def _sha256_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    length = 0
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            length += len(chunk)
            digest.update(chunk)
    return length, digest.hexdigest()


def _seal(path: Path) -> None:
    with path.open("r+b") as handle:
        handle.flush()
        os.fsync(handle.fileno())


def _encode_uvarint(value: int) -> bytes:
    if type(value) is not int or value < 0:
        raise ValueError("uvarint value must be a non-negative integer")
    result = bytearray()
    while value >= 0x80:
        result.append((value & 0x7F) | 0x80)
        value >>= 7
    result.append(value)
    return bytes(result)


def _decode_uvarint(block: bytes, offset: int) -> tuple[int, int]:
    result = 0
    shift = 0
    start = offset
    for _ in range(10):
        if offset >= len(block):
            raise IntegrityError(
                "invalid_postings",
                "posting block ends inside a uvarint",
            )
        byte = block[offset]
        offset += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            if block[start:offset] != _encode_uvarint(result):
                raise IntegrityError(
                    "invalid_postings",
                    "posting uvarint is not canonically encoded",
                )
            return result, offset
        shift += 7
    raise IntegrityError("invalid_postings", "posting uvarint is too long")


def _decode_block(
    block: bytes,
    *,
    count: int,
    crc32: str,
) -> tuple[int, ...]:
    actual_crc32 = f"{zlib.crc32(block) & 0xFFFFFFFF:08x}"
    if actual_crc32 != crc32:
        raise IntegrityError(
            "postings_crc_mismatch",
            "compressed posting block failed CRC-32 validation",
        )
    values: list[int] = []
    offset = 0
    previous = -1
    while offset < len(block):
        delta, offset = _decode_uvarint(block, offset)
        current = delta if previous < 0 else previous + delta
        if current <= previous:
            raise IntegrityError(
                "invalid_postings",
                "posting occurrence keys are not strictly increasing",
            )
        values.append(current)
        previous = current
    if len(values) != count:
        raise IntegrityError(
            "postings_count_mismatch",
            "compressed posting count differs from the lexicon",
        )
    return tuple(values)


def _validate_lexicon(
    value: Any,
    *,
    expected_segment_id: str,
) -> tuple[list[dict[str, Any]], int, str]:
    if not isinstance(value, dict):
        raise IntegrityError("invalid_postings", "postings lexicon is not an object")
    required = {
        "format",
        "segment_id",
        "codec",
        "body_byte_length",
        "body_sha256",
        "entry_count",
        "posting_count",
        "entries",
    }
    if set(value) != required:
        raise IntegrityError("invalid_postings", "postings lexicon shape is invalid")
    if value["format"] != LEXICON_FORMAT:
        raise IntegrityError("invalid_postings", "unsupported postings lexicon format")
    if value["segment_id"] != expected_segment_id:
        raise IntegrityError("invalid_postings", "postings segment binding is invalid")
    if value["codec"] != CODEC:
        raise IntegrityError("invalid_postings", "unsupported postings codec")
    if type(value["body_byte_length"]) is not int or value["body_byte_length"] < 0:
        raise IntegrityError("invalid_postings", "postings body length is invalid")
    body_sha256 = value["body_sha256"]
    if (
        not isinstance(body_sha256, str)
        or len(body_sha256) != 64
        or any(char not in HEX_DIGITS for char in body_sha256)
    ):
        raise IntegrityError("invalid_postings", "postings body hash is invalid")
    for key in ("entry_count", "posting_count"):
        if type(value[key]) is not int or value[key] < 0:
            raise IntegrityError("invalid_postings", f"{key} is invalid")
    entries = value["entries"]
    if not isinstance(entries, list) or len(entries) != value["entry_count"]:
        raise IntegrityError(
            "postings_count_mismatch",
            "postings entry count differs from the lexicon",
        )
    normalized: list[dict[str, Any]] = []
    previous_key: tuple[int, str] | None = None
    previous_end = 0
    total_count = 0
    for position, raw in enumerate(entries):
        if not isinstance(raw, dict) or set(raw) != {
            "field_id",
            "token",
            "offset",
            "byte_length",
            "count",
            "crc32",
        }:
            raise IntegrityError(
                "invalid_postings",
                f"postings entry {position} has an invalid shape",
            )
        field_id = raw["field_id"]
        token = raw["token"]
        offset = raw["offset"]
        byte_length = raw["byte_length"]
        count = raw["count"]
        crc32 = raw["crc32"]
        if type(field_id) is not int or field_id <= 0:
            raise IntegrityError("invalid_postings", "postings field_id is invalid")
        if not isinstance(token, str) or not token:
            raise IntegrityError("invalid_postings", "postings token is invalid")
        if type(offset) is not int or offset < 0:
            raise IntegrityError("invalid_postings", "postings offset is invalid")
        if type(byte_length) is not int or byte_length <= 0:
            raise IntegrityError("invalid_postings", "postings block length is invalid")
        if type(count) is not int or count <= 0:
            raise IntegrityError("invalid_postings", "postings count is invalid")
        if (
            not isinstance(crc32, str)
            or len(crc32) != 8
            or any(char not in HEX_DIGITS for char in crc32)
        ):
            raise IntegrityError("invalid_postings", "postings CRC-32 is invalid")
        key = (field_id, token)
        if previous_key is not None and key <= previous_key:
            raise IntegrityError("invalid_postings", "postings lexicon is not sorted")
        if offset != previous_end:
            raise IntegrityError("invalid_postings", "postings blocks are not contiguous")
        previous_key = key
        previous_end = offset + byte_length
        total_count += count
        normalized.append(dict(raw))
    if total_count != value["posting_count"]:
        raise IntegrityError(
            "postings_count_mismatch",
            "postings total count differs from the lexicon",
        )
    if previous_end != value["body_byte_length"]:
        raise IntegrityError(
            "postings_length_mismatch",
            "postings blocks do not cover the body",
        )
    return normalized, int(value["body_byte_length"]), body_sha256


class BinaryPostingsLexiconReader:
    """Read postings-v2 binary lexicons with checkpointed front-coded blocks."""

    MAGIC = b"LAPLEX1\x00"
    HEADER = struct.Struct("<8sHHIIIIIQ32s")
    CHECKPOINT = struct.Struct("<QQ")
    TRAILER = struct.Struct("<I")

    def __init__(self, path: str | Path, *, expected_segment_id: str):
        self.path = Path(path)
        data = self.path.read_bytes()
        trailer_size = self.TRAILER.size + 32
        if len(data) < self.HEADER.size + trailer_size:
            raise IntegrityError("invalid_postings", "binary lexicon is too small")
        expected_hash = data[-32:]
        trailer_crc = self.TRAILER.unpack(data[-trailer_size : -32])[0]
        body = data[:-trailer_size]
        if zlib.crc32(body) & 0xFFFFFFFF != trailer_crc:
            raise IntegrityError("invalid_postings", "binary lexicon CRC mismatch")
        if hashlib.sha256(data[:-32]).digest() != expected_hash:
            raise IntegrityError("invalid_postings", "binary lexicon hash mismatch")
        (
            magic,
            version,
            block_target,
            entry_count,
            block_count,
            checkpoint_offset,
            checkpoint_length,
            body_byte_length,
            posting_count,
            body_sha256_raw,
        ) = self.HEADER.unpack(body[: self.HEADER.size])
        payload_body = body[self.HEADER.size :]
        if magic != self.MAGIC or version != 1 or block_target <= 0:
            raise IntegrityError("invalid_postings", "unsupported binary lexicon header")
        if checkpoint_offset + checkpoint_length > len(payload_body):
            raise IntegrityError("invalid_postings", "binary lexicon checkpoints are out of range")
        if checkpoint_length % self.CHECKPOINT.size:
            raise IntegrityError("invalid_postings", "binary lexicon checkpoints are misaligned")
        if checkpoint_length // self.CHECKPOINT.size != block_count:
            raise IntegrityError("invalid_postings", "binary lexicon block count is invalid")
        checkpoints: list[tuple[int, int]] = []
        checkpoint_data = payload_body[checkpoint_offset : checkpoint_offset + checkpoint_length]
        for position in range(0, checkpoint_length, self.CHECKPOINT.size):
            checkpoints.append(self.CHECKPOINT.unpack(
                checkpoint_data[position : position + self.CHECKPOINT.size]
            ))
        entries: list[dict[str, Any]] = []
        previous_entry_start = -1
        for block_position, (entry_start, offset) in enumerate(checkpoints):
            if offset >= checkpoint_offset or (
                block_position > 0 and entry_start <= previous_entry_start
            ):
                raise IntegrityError("invalid_postings", "binary lexicon checkpoints are unordered")
            block_end = (
                checkpoints[block_position + 1][1]
                if block_position + 1 < len(checkpoints)
                else checkpoint_offset
            )
            if block_end <= offset:
                raise IntegrityError("invalid_postings", "binary lexicon block is out of range")
            block_data = payload_body[offset:block_end]
            block_crc = self.TRAILER.unpack(block_data[-4:])[0]
            block_payload = block_data[:-4]
            if zlib.crc32(block_payload) & 0xFFFFFFFF != block_crc:
                raise IntegrityError("invalid_postings", "binary lexicon block CRC mismatch")
            block_offset = 0
            block_entries, block_offset = _decode_uvarint(block_payload, block_offset)
            previous_field = 0
            previous_token = ""
            for _ in range(block_entries):
                field_delta, block_offset = _decode_uvarint(block_payload, block_offset)
                shared, block_offset = _decode_uvarint(block_payload, block_offset)
                suffix_length, block_offset = _decode_uvarint(block_payload, block_offset)
                field_id = previous_field + field_delta
                if field_id <= 0:
                    raise IntegrityError("invalid_postings", "binary lexicon field ID is invalid")
                previous_bytes = previous_token.encode("utf-8")
                if shared > len(previous_bytes):
                    raise IntegrityError("invalid_postings", "binary lexicon front coding is invalid")
                suffix = block_payload[block_offset : block_offset + suffix_length]
                if len(suffix) != suffix_length:
                    raise IntegrityError("invalid_postings", "binary lexicon token is truncated")
                block_offset += suffix_length
                try:
                    token = (previous_bytes[:shared] + suffix).decode("utf-8")
                except UnicodeDecodeError as exc:
                    raise IntegrityError("invalid_postings", "binary lexicon token is invalid UTF-8") from exc
                offset_value, block_offset = _decode_uvarint(block_payload, block_offset)
                byte_length, block_offset = _decode_uvarint(block_payload, block_offset)
                count, block_offset = _decode_uvarint(block_payload, block_offset)
                crc_bytes = block_payload[block_offset : block_offset + 4]
                if len(crc_bytes) != 4:
                    raise IntegrityError("invalid_postings", "binary lexicon CRC is truncated")
                block_offset += 4
                entries.append(
                    {
                        "field_id": field_id,
                        "token": token,
                        "offset": offset_value,
                        "byte_length": byte_length,
                        "count": count,
                        "crc32": crc_bytes.hex(),
                    }
                )
                previous_field = field_id
                previous_token = token
            if block_offset != len(block_payload):
                raise IntegrityError("invalid_postings", "binary lexicon block has trailing bytes")
            previous_entry_start = entry_start
        if len(entries) != entry_count:
            raise IntegrityError("invalid_postings", "binary lexicon entry count mismatch")
        if sum(int(item["count"]) for item in entries) != posting_count:
            raise IntegrityError("invalid_postings", "binary lexicon posting count mismatch")
        body_sha256 = body_sha256_raw.hex()
        _validate_binary_entries(
            entries,
            expected_segment_id=expected_segment_id,
            body_byte_length=int(body_byte_length),
            body_sha256=body_sha256,
        )
        self.entries = entries
        self.entry_count = int(entry_count)
        self.posting_count = int(posting_count)
        self.body_byte_length = int(body_byte_length)
        self.body_sha256 = body_sha256
        self._by_key = {
            (int(item["field_id"]), str(item["token"])): item
            for item in entries
        }
        self._checkpoints = checkpoints

    def entry(self, field_id: int, token: str) -> dict[str, Any] | None:
        return self._by_key.get((int(field_id), token))

    def tokens_with_prefix(self, field_id: int, prefix: str) -> Iterator[str]:
        for item in self.entries:
            if int(item["field_id"]) == int(field_id) and str(item["token"]).startswith(prefix):
                yield str(item["token"])

    def __enter__(self) -> "BinaryPostingsLexiconReader":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        return None


def _entry_sort_key(entry: dict[str, Any]) -> tuple[int, bytes]:
    return (
        int(entry["field_id"]),
        str(entry["token"]).encode("utf-8"),
    )


def _validate_binary_entries(
    entries: list[dict[str, Any]],
    *,
    expected_segment_id: str,
    body_byte_length: int,
    body_sha256: str,
) -> None:
    if not isinstance(expected_segment_id, str) or not expected_segment_id:
        raise IntegrityError("invalid_postings", "binary postings segment binding is invalid")
    if (
        not isinstance(body_sha256, str)
        or len(body_sha256) != 64
        or any(char not in HEX_DIGITS for char in body_sha256)
    ):
        raise IntegrityError("invalid_postings", "binary postings body hash is invalid")
    previous_key: tuple[int, bytes] | None = None
    previous_end = 0
    for position, raw in enumerate(entries):
        if not isinstance(raw, dict) or set(raw) != {
            "field_id", "token", "offset", "byte_length", "count", "crc32",
        }:
            raise IntegrityError(
                "invalid_postings",
                f"binary postings entry {position} has an invalid shape",
            )
        field_id = raw["field_id"]
        token = raw["token"]
        offset = raw["offset"]
        length = raw["byte_length"]
        count = raw["count"]
        crc32 = raw["crc32"]
        if type(field_id) is not int or field_id <= 0:
            raise IntegrityError("invalid_postings", "binary postings field_id is invalid")
        if not isinstance(token, str) or not token:
            raise IntegrityError("invalid_postings", "binary postings token is invalid")
        if type(offset) is not int or offset < 0:
            raise IntegrityError("invalid_postings", "binary postings offset is invalid")
        if type(length) is not int or length <= 0:
            raise IntegrityError("invalid_postings", "binary postings block length is invalid")
        if type(count) is not int or count <= 0:
            raise IntegrityError("invalid_postings", "binary postings count is invalid")
        if (
            not isinstance(crc32, str)
            or len(crc32) != 8
            or any(char not in HEX_DIGITS for char in crc32)
        ):
            raise IntegrityError("invalid_postings", "binary postings CRC-32 is invalid")
        key = (field_id, token.encode("utf-8"))
        if previous_key is not None and key <= previous_key:
            raise IntegrityError("invalid_postings", "binary postings lexicon is not sorted")
        if offset != previous_end:
            raise IntegrityError("invalid_postings", "binary postings blocks are not contiguous")
        previous_key = key
        previous_end = offset + length
    if previous_end != body_byte_length:
        raise IntegrityError(
            "postings_length_mismatch",
            "binary postings blocks do not cover the body",
        )


def build_binary_lexicon(
    entries: list[dict[str, Any]],
    path: str | Path,
    *,
    segment_id: str,
    body_sha256: str,
    body_byte_length: int,
) -> dict[str, int | str]:
    if type(body_byte_length) is not int or body_byte_length < 0:
        raise IntegrityError("invalid_postings", "binary postings body length is invalid")
    entries = sorted((dict(item) for item in entries), key=_entry_sort_key)
    _validate_binary_entries(
        entries,
        expected_segment_id=segment_id,
        body_byte_length=body_byte_length,
        body_sha256=body_sha256,
    )
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    block_target = 32
    blocks: list[tuple[int, int, bytes]] = []
    body = bytearray()
    for block_start in range(0, len(entries), block_target):
        block = entries[block_start : block_start + block_target]
        payload = bytearray()
        payload.extend(_encode_uvarint(len(block)))
        previous_field = 0
        previous_token = ""
        for entry in block:
            field_id = int(entry["field_id"])
            token = str(entry["token"])
            encoded = token.encode("utf-8")
            previous_encoded = previous_token.encode("utf-8")
            shared = 0
            if field_id == previous_field:
                limit = min(len(encoded), len(previous_encoded))
                while shared < limit and encoded[shared] == previous_encoded[shared]:
                    shared += 1
            suffix = encoded[shared:]
            payload.extend(_encode_uvarint(field_id - previous_field))
            payload.extend(_encode_uvarint(shared))
            payload.extend(_encode_uvarint(len(suffix)))
            payload.extend(suffix)
            payload.extend(_encode_uvarint(int(entry["offset"])))
            payload.extend(_encode_uvarint(int(entry["byte_length"])))
            payload.extend(_encode_uvarint(int(entry["count"])))
            payload.extend(bytes.fromhex(str(entry["crc32"])))
            previous_field = field_id
            previous_token = token
        block_crc = zlib.crc32(payload) & 0xFFFFFFFF
        block_bytes = bytes(payload) + BinaryPostingsLexiconReader.TRAILER.pack(block_crc)
        blocks.append((block_start, len(body), block_bytes))
        body.extend(block_bytes)
    checkpoint_offset = len(body)
    for entry_start, offset, _ in blocks:
        body.extend(BinaryPostingsLexiconReader.CHECKPOINT.pack(entry_start, offset))
    checkpoint_length = len(body) - checkpoint_offset
    posting_count = sum(int(entry["count"]) for entry in entries)
    header = BinaryPostingsLexiconReader.HEADER.pack(
        BinaryPostingsLexiconReader.MAGIC,
        1,
        block_target,
        len(entries),
        len(blocks),
        checkpoint_offset,
        checkpoint_length,
        body_byte_length,
        posting_count,
        bytes.fromhex(body_sha256),
    )
    output = bytearray(header)
    output.extend(body)
    crc = zlib.crc32(output) & 0xFFFFFFFF
    output.extend(BinaryPostingsLexiconReader.TRAILER.pack(crc))
    output.extend(hashlib.sha256(bytes(output)).digest())
    try:
        with temporary.open("wb") as handle:
            write_all(handle, output)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
        _seal(target)
    finally:
        temporary.unlink(missing_ok=True)
    return {
        "entry_count": len(entries),
        "posting_count": posting_count,
        "byte_length": len(output),
        "format": BINARY_LEXICON_FORMAT,
    }


class _PostingsReaderCore:
    """Shared body reader for compressed postings, lexicon-format agnostic."""

    def __init__(
        self,
        postings_path: str | Path,
        entries: list[dict[str, Any]],
        body_byte_length: int,
        body_sha256: str,
    ):
        self.postings_path = Path(postings_path)
        self._lock = threading.Lock()
        self._entries = entries
        self._body_byte_length = body_byte_length
        self._body_sha256 = body_sha256
        length, digest = _sha256_file(self.postings_path)
        if length != self._body_byte_length:
            raise IntegrityError(
                "postings_length_mismatch",
                "compressed postings length differs from the lexicon",
            )
        if digest != self._body_sha256:
            raise IntegrityError(
                "postings_hash_mismatch",
                "compressed postings hash differs from the lexicon",
            )
        self._by_key = {
            (int(entry["field_id"]), str(entry["token"])): entry
            for entry in self._entries
        }
        self._handle = self.postings_path.open("rb")

    def _read_entry(self, entry: dict[str, Any]) -> tuple[int, ...]:
        with self._lock:
            self._handle.seek(int(entry["offset"]))
            block = self._handle.read(int(entry["byte_length"]))
        if len(block) != int(entry["byte_length"]):
            raise IntegrityError(
                "postings_length_mismatch",
                "compressed posting block is truncated",
            )
        return _decode_block(
            block,
            count=int(entry["count"]),
            crc32=str(entry["crc32"]),
        )

    def postings_for(self, field_id: int, token: str) -> tuple[int, ...]:
        entry = self._by_key.get((int(field_id), token))
        return () if entry is None else self._read_entry(entry)

    def tokens_with_prefix(self, field_id: int, prefix: str) -> Iterator[str]:
        for entry in self._entries:
            if int(entry["field_id"]) == int(field_id) and str(
                entry["token"]
            ).startswith(prefix):
                yield str(entry["token"])

    def iter_entries(self) -> Iterator[tuple[int, str, tuple[int, ...]]]:
        for entry in self._entries:
            yield (
                int(entry["field_id"]),
                str(entry["token"]),
                self._read_entry(entry),
            )

    def close(self) -> None:
        self._handle.close()

    def __enter__(self) -> "_PostingsReaderCore":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()


class CompressedPostingsReader(_PostingsReaderCore):
    """Read postings-v1 segments with a JSON lexicon."""

    def __init__(
        self,
        postings_path: str | Path,
        lexicon_path: str | Path,
        *,
        expected_segment_id: str,
    ):
        self.lexicon_path = Path(lexicon_path)
        value = json.loads(self.lexicon_path.read_text(encoding="utf-8"))
        entries, body_byte_length, body_sha256 = _validate_lexicon(
            value,
            expected_segment_id=expected_segment_id,
        )
        super().__init__(
            postings_path,
            entries,
            body_byte_length,
            body_sha256,
        )


class BinaryCompressedPostingsReader(_PostingsReaderCore):
    """Read postings-v2 segments with a checkpointed binary lexicon."""

    def __init__(
        self,
        postings_path: str | Path,
        lexicon_path: str | Path,
        *,
        expected_segment_id: str,
    ):
        self.lexicon_path = Path(lexicon_path)
        lexicon = BinaryPostingsLexiconReader(
            self.lexicon_path,
            expected_segment_id=expected_segment_id,
        )
        self.entry_count = lexicon.entry_count
        self.posting_count = lexicon.posting_count
        super().__init__(
            postings_path,
            lexicon.entries,
            lexicon.body_byte_length,
            lexicon.body_sha256,
        )


def open_postings_reader(
    postings_path: str | Path,
    lexicon_path: str | Path,
    *,
    expected_segment_id: str,
) -> _PostingsReaderCore:
    """Open a compressed postings reader for either lexicon format."""

    if str(lexicon_path).endswith(".bin"):
        return BinaryCompressedPostingsReader(
            postings_path,
            lexicon_path,
            expected_segment_id=expected_segment_id,
        )
    return CompressedPostingsReader(
        postings_path,
        lexicon_path,
        expected_segment_id=expected_segment_id,
    )


def _sqlite_groups(
    index_path: Path,
) -> Iterator[tuple[tuple[int, str], tuple[int, ...]]]:
    connection = sqlite3.connect(index_path)
    try:
        rows = connection.execute(
            """
            SELECT token.field_id, tokens.token, token.occ_key
            FROM token
            JOIN tokens ON tokens.token_id = token.token_id
            ORDER BY token.field_id, tokens.token, token.occ_key
            """
        )
        for key, group in groupby(
            rows,
            key=lambda row: (int(row[0]), str(row[1])),
        ):
            yield key, tuple(int(row[2]) for row in group)
    finally:
        connection.close()


def sqlite_postings_oracle(
    index_path: str | Path,
) -> dict[tuple[int, str], tuple[int, ...]]:
    """Independent materialized reference for differential completeness checks."""

    connection = sqlite3.connect(Path(index_path))
    try:
        rows = connection.execute(
            """
            SELECT token.field_id, tokens.token, token.occ_key
            FROM token
            JOIN tokens ON tokens.token_id = token.token_id
            ORDER BY token.field_id, tokens.token, token.occ_key
            """
        ).fetchall()
    finally:
        connection.close()
    oracle: dict[tuple[int, str], list[int]] = {}
    for field_id, token, occurrence_key in rows:
        oracle.setdefault((int(field_id), str(token)), []).append(
            int(occurrence_key)
        )
    return {
        key: tuple(values)
        for key, values in oracle.items()
    }


def _write_json(path: Path, value: dict[str, Any]) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    payload = (
        json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n"
    ).encode("utf-8")
    try:
        with temporary.open("wb") as handle:
            write_all(handle, payload)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


def verify_postings_completeness(
    index_path: str | Path,
    postings_path: str | Path,
    lexicon_path: str | Path,
    *,
    segment_id: str,
) -> dict[str, Any]:
    index = Path(index_path)
    postings = Path(postings_path)
    lexicon = Path(lexicon_path)
    with CompressedPostingsReader(
        postings,
        lexicon,
        expected_segment_id=segment_id,
    ) as reader:
        actual = {
            (field_id, token): values
            for field_id, token, values in reader.iter_entries()
        }
    expected = sqlite_postings_oracle(index)
    if actual != expected:
        raise StorageError(
            "postings_incomplete",
            "compressed postings differ from the SQLite reference",
        )
    entry_count = len(expected)
    posting_count = sum(len(values) for values in expected.values())
    index_length, index_sha256 = _sha256_file(index)
    postings_length, postings_sha256 = _sha256_file(postings)
    lexicon_length, lexicon_sha256 = _sha256_file(lexicon)
    value = json.loads(lexicon.read_text(encoding="utf-8"))
    if (
        int(value["entry_count"]) != entry_count
        or int(value["posting_count"]) != posting_count
    ):
        raise StorageError(
            "postings_incomplete",
            "compressed postings counts differ from the SQLite reference",
        )
    return {
        "status": "verified",
        "method": "sqlite-differential-v1",
        "segment_id": segment_id,
        "index_sha256": index_sha256,
        "postings_sha256": postings_sha256,
        "lexicon_sha256": lexicon_sha256,
        "index_byte_length": index_length,
        "postings_byte_length": postings_length,
        "lexicon_byte_length": lexicon_length,
        "entry_count": entry_count,
        "posting_count": posting_count,
    }


@dataclass(frozen=True, slots=True)
class PostingsBuildResult:
    segment_id: str
    entry_count: int
    posting_count: int
    proof: dict[str, Any]


def build_postings(
    index_path: str | Path,
    postings_path: str | Path,
    lexicon_path: str | Path,
    *,
    segment_id: str,
) -> PostingsBuildResult:
    index = Path(index_path)
    postings = Path(postings_path)
    lexicon = Path(lexicon_path)
    body_temp = postings.with_name(f".{postings.name}.{os.getpid()}.tmp")
    entries_temp = lexicon.with_name(f".{lexicon.name}.{os.getpid()}.entries.tmp")
    entry_count = 0
    posting_count = 0
    try:
        with body_temp.open("wb") as body, entries_temp.open(
            "w",
            encoding="utf-8",
        ) as entries:
            for (field_id, token), values in _sqlite_groups(index):
                offset = body.tell()
                previous = -1
                crc32 = 0
                for value in values:
                    delta = value if previous < 0 else value - previous
                    encoded = _encode_uvarint(delta)
                    write_all(body, encoded)
                    crc32 = zlib.crc32(encoded, crc32)
                    previous = value
                entries.write(
                    json.dumps(
                        {
                            "field_id": field_id,
                            "token": token,
                            "offset": offset,
                            "byte_length": body.tell() - offset,
                            "count": len(values),
                            "crc32": f"{crc32 & 0xFFFFFFFF:08x}",
                        },
                        ensure_ascii=False,
                        sort_keys=True,
                        separators=(",", ":"),
                    )
                    + "\n"
                )
                entry_count += 1
                posting_count += len(values)
            body.flush()
            os.fsync(body.fileno())
            entries.flush()
            os.fsync(entries.fileno())
        os.replace(body_temp, postings)
        _seal(postings)
        body_length, body_sha256 = _sha256_file(postings)
        lexicon_entries = [
            json.loads(line)
            for line in entries_temp.read_text(encoding="utf-8").splitlines()
            if line
        ]
        _write_json(
            lexicon,
            {
                "format": LEXICON_FORMAT,
                "segment_id": segment_id,
                "codec": CODEC,
                "body_byte_length": body_length,
                "body_sha256": body_sha256,
                "entry_count": entry_count,
                "posting_count": posting_count,
                "entries": lexicon_entries,
            },
        )
        _seal(lexicon)
        proof = verify_postings_completeness(
            index,
            postings,
            lexicon,
            segment_id=segment_id,
        )
        return PostingsBuildResult(
            segment_id=segment_id,
            entry_count=entry_count,
            posting_count=posting_count,
            proof=proof,
        )
    except BaseException:
        postings.unlink(missing_ok=True)
        lexicon.unlink(missing_ok=True)
        raise
    finally:
        body_temp.unlink(missing_ok=True)
        entries_temp.unlink(missing_ok=True)
def payload_postings_oracle(
    payload_path: str | Path,
    index_path: str | Path,
    *,
    schemas: dict[str, Any],
) -> dict[tuple[int, str], tuple[int, ...]]:
    """Independent payload-derived reference for differential completeness.

    Replays the canonical payload through the contract tokenizer and groups
    occurrences exactly the way the index writer does, without reading the
    SQLite token projection it checks against.
    """

    connection = sqlite3.connect(Path(index_path))
    try:
        field_ids = {
            str(row[0]): int(row[1])
            for row in connection.execute(
                "SELECT field_name, field_id FROM fields"
            )
        }
    finally:
        connection.close()
    oracle: dict[tuple[int, str], list[int]] = {}
    occurrence_key = 0
    with LCRReader(Path(payload_path)) as payload:
        for _, _, record in payload.iter_records():
            occurrence_key += 1
            schema = schemas.get(str(record.get("schema_fp")))
            if schema is None:
                raise IntegrityError(
                    "invalid_payload",
                    "payload record references an unknown schema",
                )
            fields = record.get("fields")
            if not isinstance(fields, dict):
                raise IntegrityError(
                    "invalid_payload",
                    "payload record fields are invalid",
                )
            for field in schema.view.fields:
                field_value = FieldValue.from_json(
                    fields.get(field.name, {"presence": "missing"})
                )
                if (
                    field_value.presence
                    not in {Presence.VALUE, Presence.LITERAL_NULL}
                    or field_value.raw is None
                ):
                    continue
                tokens = set(tokenize_text(field_value.raw))
                if not tokens:
                    continue
                field_id = field_ids.get(field.name)
                if field_id is None:
                    raise IntegrityError(
                        "postings_index_mismatch",
                        "payload tokens have no field in the SQLite schema",
                    )
                for token in tokens:
                    oracle.setdefault((field_id, token), []).append(
                        occurrence_key
                    )
    return {
        key: tuple(values)
        for key, values in oracle.items()
    }


def verify_postings_completeness_v2(
    index_path: str | Path,
    payload_path: str | Path,
    postings_path: str | Path,
    lexicon_path: str | Path,
    *,
    segment_id: str,
    schemas: dict[str, Any],
) -> dict[str, Any]:
    """Verify compressed postings against the canonical payload oracle."""

    index = Path(index_path)
    postings = Path(postings_path)
    lexicon = Path(lexicon_path)
    with BinaryCompressedPostingsReader(
        postings,
        lexicon,
        expected_segment_id=segment_id,
    ) as reader:
        actual = {
            (field_id, token): values
            for field_id, token, values in reader.iter_entries()
        }
        lexicon_entry_count = reader.entry_count
        lexicon_posting_count = reader.posting_count
    expected = payload_postings_oracle(payload_path, index, schemas=schemas)
    if actual != expected:
        raise StorageError(
            "postings_incomplete",
            "compressed postings differ from the canonical payload reference",
        )
    entry_count = len(expected)
    posting_count = sum(len(values) for values in expected.values())
    if (
        lexicon_entry_count != entry_count
        or lexicon_posting_count != posting_count
    ):
        raise StorageError(
            "postings_incomplete",
            "compressed postings counts differ from the canonical payload reference",
        )
    index_length, index_sha256 = _sha256_file(index)
    postings_length, postings_sha256 = _sha256_file(postings)
    lexicon_length, lexicon_sha256 = _sha256_file(lexicon)
    return {
        "status": "verified",
        "method": "canonical-payload-differential-v1",
        "segment_id": segment_id,
        "index_sha256": index_sha256,
        "postings_sha256": postings_sha256,
        "lexicon_sha256": lexicon_sha256,
        "index_byte_length": index_length,
        "postings_byte_length": postings_length,
        "lexicon_byte_length": lexicon_length,
        "entry_count": entry_count,
        "posting_count": posting_count,
    }


def build_postings_v2(
    index_path: str | Path,
    payload_path: str | Path,
    postings_path: str | Path,
    lexicon_path: str | Path,
    *,
    segment_id: str,
    schemas: dict[str, Any],
) -> PostingsBuildResult:
    """Build compressed postings with a binary lexicon and prove completeness
    against the canonical payload before the segment can be published."""

    index = Path(index_path)
    postings = Path(postings_path)
    lexicon = Path(lexicon_path)
    body_temp = postings.with_name(f".{postings.name}.{os.getpid()}.tmp")
    entries: list[dict[str, Any]] = []
    entry_count = 0
    posting_count = 0
    try:
        with body_temp.open("wb") as body:
            for (field_id, token), values in _sqlite_groups(index):
                offset = body.tell()
                previous = -1
                crc32 = 0
                for value in values:
                    delta = value if previous < 0 else value - previous
                    encoded = _encode_uvarint(delta)
                    write_all(body, encoded)
                    crc32 = zlib.crc32(encoded, crc32)
                    previous = value
                entries.append(
                    {
                        "field_id": field_id,
                        "token": token,
                        "offset": offset,
                        "byte_length": body.tell() - offset,
                        "count": len(values),
                        "crc32": f"{crc32 & 0xFFFFFFFF:08x}",
                    }
                )
                entry_count += 1
                posting_count += len(values)
            body.flush()
            os.fsync(body.fileno())
        os.replace(body_temp, postings)
        _seal(postings)
        body_length, body_sha256 = _sha256_file(postings)
        build_binary_lexicon(
            entries,
            lexicon,
            segment_id=segment_id,
            body_sha256=body_sha256,
            body_byte_length=body_length,
        )
        proof = verify_postings_completeness_v2(
            index,
            payload_path,
            postings,
            lexicon,
            segment_id=segment_id,
            schemas=schemas,
        )
        return PostingsBuildResult(
            segment_id=segment_id,
            entry_count=entry_count,
            posting_count=posting_count,
            proof=proof,
        )
    except BaseException:
        postings.unlink(missing_ok=True)
        lexicon.unlink(missing_ok=True)
        raise
    finally:
        body_temp.unlink(missing_ok=True)
