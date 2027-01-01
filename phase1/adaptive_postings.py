from __future__ import annotations

import hashlib
import os
import struct
import threading
import zlib
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Iterator, Protocol, Sequence

from .errors import IntegrityError, StorageError
from .io import write_all
from .postings import (
    _sha256_file,
    _sqlite_groups,
    payload_postings_oracle,
)
from .schema import SchemaDescriptor


ADAPTIVE_POSTINGS_FORMAT = "postings-v3-adaptive-codecs-v1"
ADAPTIVE_LEXICON_MAGIC = b"LAPADP1\x00"
ADAPTIVE_LEXICON_VERSION = 1

CODEC_DELTA_UVARINT = 1
CODEC_BLOCK_PACKED = 2
CODEC_ROARING = 3
CODEC_ELIAS_FANO = 4

CODEC_NAMES = {
    CODEC_DELTA_UVARINT: "delta-uvarint",
    CODEC_BLOCK_PACKED: "block-packed",
    CODEC_ROARING: "roaring",
    CODEC_ELIAS_FANO: "elias-fano",
}
CODEC_IDS = {name: codec_id for codec_id, name in CODEC_NAMES.items()}

_ADAPTIVE_HEADER = struct.Struct("<8sHHIIQQQQ16s32s")
_CHECKPOINT = struct.Struct("<QQ")
_TRAILER = struct.Struct("<I")
_LEXICON_BLOCK_ENTRIES = 32
_MAX_LEXICON_BYTES = 256 * 1024 * 1024
_MAX_LEXICON_BLOCK_BYTES = 16 * 1024 * 1024
_MAX_CODEC_VALUES = 20_000_000
_MAX_ROARING_CONTAINERS = 1_000_000
_MAX_ELIAS_FANO_UPPER_BITS = 128 * 1024 * 1024
_ROARING_ARRAY = 0
_ROARING_BITMAP = 1


class _CodecUnavailable(ValueError):
    """A candidate codec cannot represent a list within configured bounds."""


class PostingCodec(Protocol):
    codec_id: int
    name: str

    def encode(self, values: Sequence[int]) -> bytes:
        ...

    def decode(self, block: bytes, count: int) -> tuple[int, ...]:
        ...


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
    block: bytes,
    offset: int,
    *,
    code: str = "invalid_postings",
) -> tuple[int, int]:
    result = 0
    shift = 0
    start = offset
    for _ in range(10):
        if offset >= len(block):
            raise IntegrityError(code, "posting block ends inside a uvarint")
        byte = block[offset]
        offset += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            if block[start:offset] != _encode_uvarint(result):
                raise IntegrityError(
                    code,
                    "posting uvarint is not canonically encoded",
                )
            return result, offset
        shift += 7
    raise IntegrityError(code, "posting uvarint is too long")


def _validate_values(values: Sequence[int]) -> tuple[int, ...]:
    normalized = tuple(int(value) for value in values)
    if not normalized:
        raise ValueError("a posting list cannot be empty")
    previous = 0
    for value in normalized:
        if value <= previous:
            raise ValueError("posting values must be strictly increasing")
        if value >= 1 << 64:
            raise _CodecUnavailable(
                "posting values above 64-bit occurrence keys are unsupported"
            )
        previous = value
    return normalized


def _validate_decoded(
    values: Sequence[int],
    *,
    count: int,
) -> tuple[int, ...]:
    if type(count) is not int or count <= 0 or count > _MAX_CODEC_VALUES:
        raise IntegrityError("postings_count_mismatch", "posting count is invalid")
    if len(values) != count:
        raise IntegrityError(
            "postings_count_mismatch",
            "decoded posting count differs from the lexicon",
        )
    previous = 0
    for value in values:
        if value <= previous or value >= 1 << 64:
            raise IntegrityError(
                "invalid_postings",
                "decoded occurrence keys are not strictly increasing",
            )
        previous = value
    return tuple(int(value) for value in values)


class DeltaUvarintCodec:
    codec_id = CODEC_DELTA_UVARINT
    name = CODEC_NAMES[codec_id]

    def encode(self, values: Sequence[int]) -> bytes:
        ordered = _validate_values(values)
        output = bytearray()
        previous = 0
        for value in ordered:
            output.extend(_encode_uvarint(value - previous))
            previous = value
        return bytes(output)

    def decode(self, block: bytes, count: int) -> tuple[int, ...]:
        if len(block) > _MAX_LEXICON_BLOCK_BYTES * 8:
            raise IntegrityError("postings_block_limit", "posting block is too large")
        values: list[int] = []
        offset = 0
        previous = 0
        for _ in range(count):
            delta, offset = _decode_uvarint(block, offset)
            if delta <= 0:
                raise IntegrityError(
                    "invalid_postings",
                    "delta-uvarint posting delta is invalid",
                )
            previous += delta
            if previous >= 1 << 64:
                raise IntegrityError(
                    "invalid_postings",
                    "decoded occurrence key exceeds 64-bit range",
                )
            values.append(previous)
        if offset != len(block):
            raise IntegrityError(
                "invalid_postings",
                "delta-uvarint block has trailing bytes",
            )
        return _validate_decoded(values, count=count)


def _pack_fixed(values: Sequence[int], width: int) -> bytes:
    if width == 0:
        return b""
    accumulator = 0
    bit_count = 0
    output = bytearray()
    for value in values:
        accumulator |= int(value) << bit_count
        bit_count += width
        while bit_count >= 8:
            output.append(accumulator & 0xFF)
            accumulator >>= 8
            bit_count -= 8
    if bit_count:
        output.append(accumulator & 0xFF)
    return bytes(output)


def _unpack_fixed(
    packed: bytes,
    *,
    count: int,
    width: int,
) -> list[int]:
    if width < 0 or width > 64:
        raise IntegrityError("invalid_postings", "bit-packed width is invalid")
    expected_length = (count * width + 7) // 8
    if len(packed) != expected_length:
        raise IntegrityError(
            "postings_length_mismatch",
            "bit-packed payload length is invalid",
        )
    if width == 0:
        return [0] * count
    unused = (count * width) % 8
    if unused and packed and packed[-1] & (0xFF << unused):
        raise IntegrityError(
            "invalid_postings",
            "bit-packed padding bits are non-zero",
        )
    accumulator = int.from_bytes(packed, "little")
    mask = (1 << width) - 1
    return [
        (accumulator >> (position * width)) & mask
        for position in range(count)
    ]


class BlockPackedCodec:
    codec_id = CODEC_BLOCK_PACKED
    name = CODEC_NAMES[codec_id]
    magic = b"BP1"

    def __init__(
        self,
        *,
        block_values: int = 128,
        max_encoded_bytes: int = 128 * 1024 * 1024,
    ) -> None:
        if type(block_values) is not int or not 1 <= block_values <= 4096:
            raise ValueError("block_values must be between 1 and 4096")
        if type(max_encoded_bytes) is not int or max_encoded_bytes <= 0:
            raise ValueError("max_encoded_bytes must be positive")
        self.block_values = block_values
        self.max_encoded_bytes = max_encoded_bytes

    def encode(self, values: Sequence[int]) -> bytes:
        ordered = _validate_values(values)
        output = bytearray(self.magic)
        for start in range(0, len(ordered), self.block_values):
            chunk = ordered[start : start + self.block_values]
            first = chunk[0]
            deltas = [
                chunk[position] - chunk[position - 1]
                for position in range(1, len(chunk))
            ]
            width = max((delta.bit_length() for delta in deltas), default=0)
            if width > 64:
                raise _CodecUnavailable("block-packed width exceeds 64 bits")
            packed = _pack_fixed(deltas, width)
            output.extend(_encode_uvarint(len(chunk)))
            output.extend(_encode_uvarint(first))
            output.append(width)
            output.extend(packed)
            if len(output) > self.max_encoded_bytes:
                raise _CodecUnavailable("block-packed candidate exceeds its limit")
        return bytes(output)

    def decode(self, block: bytes, count: int) -> tuple[int, ...]:
        if len(block) > _MAX_LEXICON_BLOCK_BYTES * 8:
            raise IntegrityError("postings_block_limit", "posting block is too large")
        if type(count) is not int or count <= 0 or count > _MAX_CODEC_VALUES:
            raise IntegrityError("postings_count_mismatch", "posting count is invalid")
        if not block.startswith(self.magic):
            raise IntegrityError("invalid_postings", "block-packed magic is invalid")
        offset = len(self.magic)
        values: list[int] = []
        previous = 0
        while len(values) < count:
            block_count, offset = _decode_uvarint(block, offset)
            first, offset = _decode_uvarint(block, offset)
            if offset >= len(block):
                raise IntegrityError("invalid_postings", "block-packed width is truncated")
            width = block[offset]
            offset += 1
            if (
                block_count <= 0
                or block_count > self.block_values
                or len(values) + block_count > count
                or first <= previous
                or (block_count == 1 and width != 0)
                or (block_count > 1 and width == 0)
            ):
                raise IntegrityError("invalid_postings", "block-packed block is invalid")
            packed_length = ((block_count - 1) * width + 7) // 8
            end = offset + packed_length
            if end > len(block):
                raise IntegrityError(
                    "truncated_postings",
                    "block-packed payload is truncated",
                )
            deltas = _unpack_fixed(
                block[offset:end],
                count=block_count - 1,
                width=width,
            )
            offset = end
            values.append(first)
            current = first
            for delta in deltas:
                if delta <= 0:
                    raise IntegrityError(
                        "invalid_postings",
                        "block-packed delta is not positive",
                    )
                current += delta
                values.append(current)
            previous = current
        if offset != len(block):
            raise IntegrityError(
                "invalid_postings",
                "block-packed block has trailing bytes",
            )
        return _validate_decoded(values, count=count)


class RoaringCodec:
    """A bounded portable Roaring-style array/bitmap container codec."""

    codec_id = CODEC_ROARING
    name = CODEC_NAMES[codec_id]
    magic = b"RB1"

    def __init__(
        self,
        *,
        max_encoded_bytes: int = 128 * 1024 * 1024,
        max_containers: int = _MAX_ROARING_CONTAINERS,
    ) -> None:
        if type(max_encoded_bytes) is not int or max_encoded_bytes <= 0:
            raise ValueError("max_encoded_bytes must be positive")
        if type(max_containers) is not int or max_containers <= 0:
            raise ValueError("max_containers must be positive")
        self.max_encoded_bytes = max_encoded_bytes
        self.max_containers = max_containers

    def encode(self, values: Sequence[int]) -> bytes:
        ordered = _validate_values(values)
        containers: list[tuple[int, list[int]]] = []
        current_high: int | None = None
        current_lows: list[int] = []
        for value in ordered:
            high, low = value >> 16, value & 0xFFFF
            if current_high != high:
                if current_high is not None:
                    containers.append((current_high, current_lows))
                current_high = high
                current_lows = []
            current_lows.append(low)
        if current_high is not None:
            containers.append((current_high, current_lows))
        if len(containers) > self.max_containers:
            raise _CodecUnavailable("roaring container count exceeds its limit")

        output = bytearray(self.magic)
        output.extend(_encode_uvarint(len(containers)))
        for high, lows in containers:
            output.extend(_encode_uvarint(high))
            output.extend(_encode_uvarint(len(lows)))
            if len(lows) * 2 <= 8192:
                output.append(_ROARING_ARRAY)
                for low in lows:
                    output.extend(struct.pack("<H", low))
            else:
                output.append(_ROARING_BITMAP)
                bitmap = bytearray(8192)
                for low in lows:
                    bitmap[low >> 3] |= 1 << (low & 7)
                output.extend(bitmap)
            if len(output) > self.max_encoded_bytes:
                raise _CodecUnavailable("roaring candidate exceeds its limit")
        return bytes(output)

    def decode(self, block: bytes, count: int) -> tuple[int, ...]:
        if len(block) > _MAX_LEXICON_BLOCK_BYTES * 8:
            raise IntegrityError("postings_block_limit", "posting block is too large")
        if type(count) is not int or count <= 0 or count > _MAX_CODEC_VALUES:
            raise IntegrityError("postings_count_mismatch", "posting count is invalid")
        if not block.startswith(self.magic):
            raise IntegrityError("invalid_postings", "roaring magic is invalid")
        offset = len(self.magic)
        container_count, offset = _decode_uvarint(block, offset)
        if not 0 < container_count <= self.max_containers:
            raise IntegrityError("invalid_postings", "roaring container count is invalid")
        values: list[int] = []
        previous_high = -1
        for _ in range(container_count):
            high, offset = _decode_uvarint(block, offset)
            item_count, offset = _decode_uvarint(block, offset)
            if high <= previous_high or item_count <= 0:
                raise IntegrityError("invalid_postings", "roaring container is invalid")
            if offset >= len(block):
                raise IntegrityError("truncated_postings", "roaring container kind is truncated")
            kind = block[offset]
            offset += 1
            if kind == _ROARING_ARRAY:
                end = offset + item_count * 2
                if end > len(block):
                    raise IntegrityError("truncated_postings", "roaring array is truncated")
                lows = [
                    struct.unpack("<H", block[position : position + 2])[0]
                    for position in range(offset, end, 2)
                ]
                if lows != sorted(set(lows)):
                    raise IntegrityError("invalid_postings", "roaring array is not sorted")
                offset = end
            elif kind == _ROARING_BITMAP:
                end = offset + 8192
                if end > len(block):
                    raise IntegrityError("truncated_postings", "roaring bitmap is truncated")
                bitmap = block[offset:end]
                offset = end
                if sum(byte.bit_count() for byte in bitmap) != item_count:
                    raise IntegrityError("postings_count_mismatch", "roaring bitmap count is invalid")
                lows = []
                for byte_index, byte in enumerate(bitmap):
                    bits = byte
                    while bits:
                        lowest = bits & -bits
                        lows.append((byte_index << 3) + lowest.bit_length() - 1)
                        bits ^= lowest
            else:
                raise IntegrityError("invalid_postings", "unknown roaring container kind")
            if len(values) + len(lows) > count:
                raise IntegrityError("postings_count_mismatch", "roaring count exceeds lexicon")
            values.extend((high << 16) | low for low in lows)
            previous_high = high
        if offset != len(block):
            raise IntegrityError("invalid_postings", "roaring block has trailing bytes")
        return _validate_decoded(values, count=count)


class EliasFanoCodec:
    """Elias-Fano for immutable monotone lists with a bounded upper bit vector."""

    codec_id = CODEC_ELIAS_FANO
    name = CODEC_NAMES[codec_id]
    magic = b"EF1"

    def __init__(
        self,
        *,
        max_upper_bits: int = _MAX_ELIAS_FANO_UPPER_BITS,
        max_encoded_bytes: int = 128 * 1024 * 1024,
    ) -> None:
        if type(max_upper_bits) is not int or max_upper_bits <= 0:
            raise ValueError("max_upper_bits must be positive")
        if type(max_encoded_bytes) is not int or max_encoded_bytes <= 0:
            raise ValueError("max_encoded_bytes must be positive")
        self.max_upper_bits = max_upper_bits
        self.max_encoded_bytes = max_encoded_bytes

    def _parameters(self, ordered: tuple[int, ...]) -> tuple[int, int, int]:
        count = len(ordered)
        universe = ordered[-1] + 1
        ratio = universe // count
        lower_width = max(0, ratio.bit_length() - 1)
        upper_max = ordered[-1] >> lower_width
        upper_bits = upper_max + count
        if upper_bits <= 0 or upper_bits > self.max_upper_bits:
            raise _CodecUnavailable("Elias-Fano upper vector exceeds its limit")
        lower_bytes = (count * lower_width + 7) // 8
        upper_bytes = (upper_bits + 7) // 8
        if len(self.magic) + 1 + len(_encode_uvarint(upper_bits)) + upper_bytes + lower_bytes > self.max_encoded_bytes:
            raise _CodecUnavailable("Elias-Fano candidate exceeds its limit")
        return lower_width, upper_bits, lower_bytes

    def encode(self, values: Sequence[int]) -> bytes:
        ordered = _validate_values(values)
        lower_width, upper_bits, _ = self._parameters(ordered)
        upper = bytearray((upper_bits + 7) // 8)
        lower_values = [
            value & ((1 << lower_width) - 1)
            for value in ordered
        ] if lower_width else [0] * len(ordered)
        for index, value in enumerate(ordered):
            position = (value >> lower_width) + index
            upper[position >> 3] |= 1 << (position & 7)
        lower = _pack_fixed(lower_values, lower_width)
        output = bytearray(self.magic)
        output.append(lower_width)
        output.extend(_encode_uvarint(upper_bits))
        output.extend(upper)
        output.extend(lower)
        if len(output) > self.max_encoded_bytes:
            raise _CodecUnavailable("Elias-Fano candidate exceeds its limit")
        return bytes(output)

    def decode(self, block: bytes, count: int) -> tuple[int, ...]:
        if len(block) > _MAX_LEXICON_BLOCK_BYTES * 8:
            raise IntegrityError("postings_block_limit", "posting block is too large")
        if type(count) is not int or count <= 0 or count > _MAX_CODEC_VALUES:
            raise IntegrityError("postings_count_mismatch", "posting count is invalid")
        if not block.startswith(self.magic):
            raise IntegrityError("invalid_postings", "Elias-Fano magic is invalid")
        offset = len(self.magic)
        if offset >= len(block):
            raise IntegrityError("truncated_postings", "Elias-Fano width is truncated")
        lower_width = block[offset]
        offset += 1
        if lower_width > 63:
            raise IntegrityError("invalid_postings", "Elias-Fano width is invalid")
        upper_bits, offset = _decode_uvarint(block, offset)
        if not 0 < upper_bits <= self.max_upper_bits or upper_bits < count:
            raise IntegrityError("invalid_postings", "Elias-Fano upper vector is invalid")
        upper_length = (upper_bits + 7) // 8
        lower_length = (count * lower_width + 7) // 8
        end_upper = offset + upper_length
        end_lower = end_upper + lower_length
        if end_lower != len(block):
            raise IntegrityError("postings_length_mismatch", "Elias-Fano payload length is invalid")
        upper = block[offset:end_upper]
        lower = block[end_upper:end_lower]
        unused = upper_bits % 8
        if unused and upper and upper[-1] & (0xFF << unused):
            raise IntegrityError("invalid_postings", "Elias-Fano padding bits are non-zero")

        high_values: list[int] = []
        for position in range(upper_bits):
            if upper[position >> 3] & (1 << (position & 7)):
                index = len(high_values)
                high = position - index
                if high < 0:
                    raise IntegrityError("invalid_postings", "Elias-Fano high value is invalid")
                high_values.append(high)
        if len(high_values) != count:
            raise IntegrityError("postings_count_mismatch", "Elias-Fano one count differs from lexicon")
        lower_values = _unpack_fixed(
            lower,
            count=count,
            width=lower_width,
        )
        values = [
            (high << lower_width) | low
            for high, low in zip(high_values, lower_values)
        ]
        return _validate_decoded(values, count=count)


@dataclass(frozen=True, slots=True)
class AdaptivePostingsConfig:
    block_values: int = 128
    enable_block_packed: bool = True
    enable_roaring: bool = True
    enable_elias_fano: bool = True
    max_codec_bytes: int = 128 * 1024 * 1024
    max_elias_fano_upper_bits: int = 16 * 1024 * 1024

    def __post_init__(self) -> None:
        if type(self.block_values) is not int or not 1 <= self.block_values <= 4096:
            raise ValueError("block_values must be between 1 and 4096")
        if type(self.max_codec_bytes) is not int or self.max_codec_bytes <= 0:
            raise ValueError("max_codec_bytes must be positive")
        if (
            type(self.max_elias_fano_upper_bits) is not int
            or self.max_elias_fano_upper_bits <= 0
        ):
            raise ValueError("max_elias_fano_upper_bits must be positive")

    def codecs(self) -> tuple[PostingCodec, ...]:
        codecs: list[PostingCodec] = [
            DeltaUvarintCodec(),
        ]
        if self.enable_block_packed:
            codecs.append(
                BlockPackedCodec(
                    block_values=self.block_values,
                    max_encoded_bytes=self.max_codec_bytes,
                )
            )
        if self.enable_roaring:
            codecs.append(
                RoaringCodec(max_encoded_bytes=self.max_codec_bytes)
            )
        if self.enable_elias_fano:
            codecs.append(
                EliasFanoCodec(
                    max_upper_bits=self.max_elias_fano_upper_bits,
                    max_encoded_bytes=self.max_codec_bytes,
                )
            )
        return tuple(codecs)

    def to_json(self) -> dict[str, Any]:
        return {
            "block_values": self.block_values,
            "enable_block_packed": self.enable_block_packed,
            "enable_roaring": self.enable_roaring,
            "enable_elias_fano": self.enable_elias_fano,
            "max_codec_bytes": self.max_codec_bytes,
            "max_elias_fano_upper_bits": self.max_elias_fano_upper_bits,
        }


@dataclass(frozen=True, slots=True)
class AdaptivePostingsSelection:
    codec_id: int
    codec_name: str
    encoded: bytes
    sizes: dict[str, int]


def choose_posting_codec(
    values: Sequence[int],
    *,
    config: AdaptivePostingsConfig | None = None,
) -> AdaptivePostingsSelection:
    settings = config or AdaptivePostingsConfig()
    ordered = _validate_values(values)
    sizes: dict[str, int] = {}
    best_codec: PostingCodec | None = None
    best_encoded: bytes | None = None
    for codec in settings.codecs():
        try:
            encoded = codec.encode(ordered)
        except _CodecUnavailable:
            continue
        if len(encoded) > settings.max_codec_bytes:
            continue
        sizes[codec.name] = len(encoded)
        if best_encoded is None or len(encoded) < len(best_encoded):
            best_codec = codec
            best_encoded = encoded
    if best_codec is None or best_encoded is None:
        raise StorageError(
            "postings_codec_limit",
            "no adaptive posting codec can encode the posting list within its limit",
        )
    return AdaptivePostingsSelection(
        codec_id=best_codec.codec_id,
        codec_name=best_codec.name,
        encoded=best_encoded,
        sizes=sizes,
    )


def _codec_for_id(
    codec_id: int,
    config: AdaptivePostingsConfig | None = None,
) -> PostingCodec:
    settings = config or AdaptivePostingsConfig()
    codecs: tuple[PostingCodec, ...] = (
        DeltaUvarintCodec(),
        BlockPackedCodec(
            block_values=settings.block_values,
            max_encoded_bytes=settings.max_codec_bytes,
        ),
        RoaringCodec(max_encoded_bytes=settings.max_codec_bytes),
        EliasFanoCodec(
            max_upper_bits=settings.max_elias_fano_upper_bits,
            max_encoded_bytes=settings.max_codec_bytes,
        ),
    )
    for codec in codecs:
        if codec.codec_id == codec_id:
            return codec
    raise IntegrityError("invalid_postings", f"adaptive codec ID is unsupported: {codec_id}")


def _segment_binding(segment_id: str) -> bytes:
    return hashlib.sha256(str(segment_id).encode("utf-8")).digest()[:16]


def _validate_adaptive_entries(
    entries: list[dict[str, Any]],
    *,
    body_byte_length: int,
    body_sha256: str,
) -> None:
    if type(body_byte_length) is not int or body_byte_length < 0:
        raise IntegrityError("invalid_postings", "adaptive body length is invalid")
    if (
        not isinstance(body_sha256, str)
        or len(body_sha256) != 64
        or any(char not in "0123456789abcdef" for char in body_sha256)
    ):
        raise IntegrityError("invalid_postings", "adaptive body hash is invalid")
    previous_key: tuple[int, bytes] | None = None
    previous_end = 0
    for position, entry in enumerate(entries):
        if set(entry) != {
            "field_id",
            "token",
            "offset",
            "byte_length",
            "count",
            "crc32",
            "codec_id",
        }:
            raise IntegrityError(
                "invalid_postings",
                f"adaptive entry {position} has an invalid shape",
            )
        field_id = entry["field_id"]
        token = entry["token"]
        offset = entry["offset"]
        byte_length = entry["byte_length"]
        count = entry["count"]
        crc32 = entry["crc32"]
        codec_id = entry["codec_id"]
        if type(field_id) is not int or field_id <= 0:
            raise IntegrityError("invalid_postings", "adaptive field ID is invalid")
        if not isinstance(token, str) or not token:
            raise IntegrityError("invalid_postings", "adaptive token is invalid")
        if type(offset) is not int or offset < 0:
            raise IntegrityError("invalid_postings", "adaptive offset is invalid")
        if type(byte_length) is not int or byte_length <= 0:
            raise IntegrityError("invalid_postings", "adaptive block length is invalid")
        if type(count) is not int or count <= 0:
            raise IntegrityError("invalid_postings", "adaptive posting count is invalid")
        if codec_id not in CODEC_NAMES:
            raise IntegrityError("invalid_postings", "adaptive codec ID is invalid")
        if (
            not isinstance(crc32, str)
            or len(crc32) != 8
            or any(char not in "0123456789abcdef" for char in crc32)
        ):
            raise IntegrityError("invalid_postings", "adaptive CRC-32 is invalid")
        key = (field_id, token.encode("utf-8"))
        if previous_key is not None and key <= previous_key:
            raise IntegrityError("invalid_postings", "adaptive entries are not sorted")
        if offset != previous_end:
            raise IntegrityError("invalid_postings", "adaptive blocks are not contiguous")
        previous_key = key
        previous_end = offset + byte_length
    if previous_end != body_byte_length:
        raise IntegrityError(
            "postings_length_mismatch",
            "adaptive blocks do not cover the body",
        )


def build_adaptive_lexicon(
    entries: list[dict[str, Any]],
    path: str | Path,
    *,
    segment_id: str,
    body_sha256: str,
    body_byte_length: int,
) -> dict[str, int | str]:
    ordered = sorted(
        (dict(entry) for entry in entries),
        key=lambda entry: (
            int(entry["field_id"]),
            str(entry["token"]).encode("utf-8"),
        ),
    )
    _validate_adaptive_entries(
        ordered,
        body_byte_length=body_byte_length,
        body_sha256=body_sha256,
    )
    target = Path(path)
    target.parent.mkdir(parents=True, exist_ok=True)
    body = bytearray()
    checkpoints: list[tuple[int, int]] = []
    for block_start in range(0, len(ordered), _LEXICON_BLOCK_ENTRIES):
        block = ordered[block_start : block_start + _LEXICON_BLOCK_ENTRIES]
        checkpoints.append((block_start, len(body)))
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
            payload.extend(_encode_uvarint(int(entry["codec_id"])))
            previous_field = field_id
            previous_token = token
        if len(payload) > _MAX_LEXICON_BLOCK_BYTES:
            raise StorageError("postings_lexicon_limit", "adaptive lexicon block is too large")
        block_crc = zlib.crc32(payload) & 0xFFFFFFFF
        body.extend(payload)
        body.extend(_TRAILER.pack(block_crc))
    checkpoint_offset = len(body)
    for entry_start, offset in checkpoints:
        body.extend(_CHECKPOINT.pack(entry_start, offset))
    checkpoint_length = len(body) - checkpoint_offset
    header = _ADAPTIVE_HEADER.pack(
        ADAPTIVE_LEXICON_MAGIC,
        ADAPTIVE_LEXICON_VERSION,
        _LEXICON_BLOCK_ENTRIES,
        len(ordered),
        len(checkpoints),
        checkpoint_offset,
        checkpoint_length,
        body_byte_length,
        sum(int(entry["count"]) for entry in ordered),
        _segment_binding(segment_id),
        bytes.fromhex(body_sha256),
    )
    output = bytearray(header)
    output.extend(body)
    output_crc = zlib.crc32(output) & 0xFFFFFFFF
    output.extend(_TRAILER.pack(output_crc))
    output.extend(hashlib.sha256(bytes(output)).digest())
    temporary = target.with_name(f".{target.name}.{os.getpid()}.tmp")
    try:
        with temporary.open("wb") as handle:
            write_all(handle, bytes(output))
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, target)
    finally:
        temporary.unlink(missing_ok=True)
    return {
        "entry_count": len(ordered),
        "posting_count": sum(int(entry["count"]) for entry in ordered),
        "byte_length": len(output),
        "format": ADAPTIVE_POSTINGS_FORMAT,
    }


class AdaptivePostingsLexiconReader:
    def __init__(
        self,
        path: str | Path,
        *,
        expected_segment_id: str,
    ) -> None:
        self.path = Path(path)
        data = self.path.read_bytes()
        if len(data) > _MAX_LEXICON_BYTES:
            raise IntegrityError("postings_lexicon_limit", "adaptive lexicon is too large")
        trailer_size = _TRAILER.size + 32
        if len(data) < _ADAPTIVE_HEADER.size + trailer_size:
            raise IntegrityError("invalid_postings", "adaptive lexicon is too small")
        expected_hash = data[-32:]
        stored_crc = _TRAILER.unpack(data[-trailer_size:-32])[0]
        body = data[:-trailer_size]
        if zlib.crc32(body) & 0xFFFFFFFF != stored_crc:
            raise IntegrityError("invalid_postings", "adaptive lexicon CRC mismatch")
        if hashlib.sha256(data[:-32]).digest() != expected_hash:
            raise IntegrityError("invalid_postings", "adaptive lexicon hash mismatch")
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
            segment_binding,
            body_sha256_raw,
        ) = _ADAPTIVE_HEADER.unpack(body[: _ADAPTIVE_HEADER.size])
        if (
            magic != ADAPTIVE_LEXICON_MAGIC
            or version != ADAPTIVE_LEXICON_VERSION
            or block_target != _LEXICON_BLOCK_ENTRIES
            or segment_binding != _segment_binding(expected_segment_id)
        ):
            raise IntegrityError("invalid_postings", "adaptive lexicon header is invalid")
        payload = body[_ADAPTIVE_HEADER.size :]
        if checkpoint_offset + checkpoint_length > len(payload):
            raise IntegrityError("invalid_postings", "adaptive checkpoints are out of range")
        if checkpoint_length % _CHECKPOINT.size:
            raise IntegrityError("invalid_postings", "adaptive checkpoints are misaligned")
        if checkpoint_length // _CHECKPOINT.size != block_count:
            raise IntegrityError("invalid_postings", "adaptive block count is invalid")
        if block_count == 0 and entry_count != 0:
            raise IntegrityError("invalid_postings", "adaptive lexicon has no entry blocks")
        checkpoints = [
            _CHECKPOINT.unpack(
                payload[position : position + _CHECKPOINT.size]
            )
            for position in range(
                checkpoint_offset,
                checkpoint_offset + checkpoint_length,
                _CHECKPOINT.size,
            )
        ]
        entries: list[dict[str, Any]] = []
        previous_entry_start = -1
        for block_position, (entry_start, block_offset) in enumerate(checkpoints):
            if entry_start != len(entries):
                raise IntegrityError("invalid_postings", "adaptive checkpoint entry start is invalid")
            if block_offset >= checkpoint_offset or (
                block_position > 0 and entry_start <= previous_entry_start
            ):
                raise IntegrityError("invalid_postings", "adaptive checkpoints are unordered")
            block_end = (
                checkpoints[block_position + 1][1]
                if block_position + 1 < len(checkpoints)
                else checkpoint_offset
            )
            if block_end <= block_offset:
                raise IntegrityError("invalid_postings", "adaptive lexicon block is invalid")
            block_data = payload[block_offset:block_end]
            if len(block_data) < _TRAILER.size:
                raise IntegrityError("truncated_postings", "adaptive lexicon block is truncated")
            block_payload = block_data[:-_TRAILER.size]
            block_crc = _TRAILER.unpack(block_data[-_TRAILER.size:])[0]
            if zlib.crc32(block_payload) & 0xFFFFFFFF != block_crc:
                raise IntegrityError("invalid_postings", "adaptive lexicon block CRC mismatch")
            offset = 0
            block_entries, offset = _decode_uvarint(block_payload, offset)
            if block_entries <= 0 or block_entries > _LEXICON_BLOCK_ENTRIES:
                raise IntegrityError("invalid_postings", "adaptive lexicon block count is invalid")
            previous_field = 0
            previous_token = ""
            for _ in range(block_entries):
                field_delta, offset = _decode_uvarint(block_payload, offset)
                shared, offset = _decode_uvarint(block_payload, offset)
                suffix_length, offset = _decode_uvarint(block_payload, offset)
                end = offset + suffix_length
                if end > len(block_payload):
                    raise IntegrityError("truncated_postings", "adaptive token is truncated")
                suffix = block_payload[offset:end]
                offset = end
                field_id = previous_field + field_delta
                if field_id <= 0:
                    raise IntegrityError("invalid_postings", "adaptive field ID is invalid")
                previous_bytes = previous_token.encode("utf-8") if field_id == previous_field else b""
                if shared > len(previous_bytes):
                    raise IntegrityError("invalid_postings", "adaptive front coding is invalid")
                try:
                    token = (previous_bytes[:shared] + suffix).decode("utf-8")
                except UnicodeDecodeError as exc:
                    raise IntegrityError("invalid_postings", "adaptive token is invalid UTF-8") from exc
                offset_value, offset = _decode_uvarint(block_payload, offset)
                byte_length, offset = _decode_uvarint(block_payload, offset)
                count, offset = _decode_uvarint(block_payload, offset)
                if offset + 4 > len(block_payload):
                    raise IntegrityError("truncated_postings", "adaptive entry CRC is truncated")
                crc32 = block_payload[offset : offset + 4].hex()
                offset += 4
                codec_id, offset = _decode_uvarint(block_payload, offset)
                entries.append(
                    {
                        "field_id": field_id,
                        "token": token,
                        "offset": offset_value,
                        "byte_length": byte_length,
                        "count": count,
                        "crc32": crc32,
                        "codec_id": codec_id,
                    }
                )
                previous_field = field_id
                previous_token = token
            if offset != len(block_payload):
                raise IntegrityError("invalid_postings", "adaptive lexicon block has trailing bytes")
            previous_entry_start = entry_start
        if len(entries) != entry_count:
            raise IntegrityError("postings_count_mismatch", "adaptive entry count differs from header")
        if sum(int(entry["count"]) for entry in entries) != posting_count:
            raise IntegrityError("postings_count_mismatch", "adaptive posting count differs from header")
        _validate_adaptive_entries(
            entries,
            body_byte_length=int(body_byte_length),
            body_sha256=body_sha256_raw.hex(),
        )
        self.entries = entries
        self.entry_count = int(entry_count)
        self.posting_count = int(posting_count)
        self.body_byte_length = int(body_byte_length)
        self.body_sha256 = body_sha256_raw.hex()


class AdaptivePostingsReader:
    """Read an immutable adaptive postings body with bounded codec dispatch."""

    def __init__(
        self,
        postings_path: str | Path,
        lexicon_path: str | Path,
        *,
        expected_segment_id: str,
        config: AdaptivePostingsConfig | None = None,
        max_encoded_bytes: int = 128 * 1024 * 1024,
    ) -> None:
        self.postings_path = Path(postings_path)
        self.lexicon = AdaptivePostingsLexiconReader(
            lexicon_path,
            expected_segment_id=expected_segment_id,
        )
        self.config = config or AdaptivePostingsConfig()
        if type(max_encoded_bytes) is not int or max_encoded_bytes <= 0:
            raise ValueError("max_encoded_bytes must be positive")
        self.max_encoded_bytes = max_encoded_bytes
        length, digest = _sha256_file(self.postings_path)
        if length != self.lexicon.body_byte_length:
            raise IntegrityError("postings_length_mismatch", "adaptive body length differs from lexicon")
        if digest != self.lexicon.body_sha256:
            raise IntegrityError("postings_hash_mismatch", "adaptive body hash differs from lexicon")
        self._handle = self.postings_path.open("rb")
        self._lock = threading.Lock()
        self._by_key = {
            (int(entry["field_id"]), str(entry["token"])): entry
            for entry in self.lexicon.entries
        }
        self.entry_count = self.lexicon.entry_count
        self.posting_count = self.lexicon.posting_count
        self.codec_counts = {
            name: sum(
                1
                for entry in self.lexicon.entries
                if int(entry["codec_id"]) == codec_id
            )
            for codec_id, name in CODEC_NAMES.items()
        }
        self._closed = False

    def _read_entry(self, entry: dict[str, Any]) -> tuple[int, ...]:
        if self._closed:
            raise IntegrityError("snapshot_expired", "adaptive postings reader is closed")
        byte_length = int(entry["byte_length"])
        if byte_length > self.max_encoded_bytes:
            raise IntegrityError("postings_block_limit", "adaptive posting block is too large")
        with self._lock:
            self._handle.seek(int(entry["offset"]))
            block = self._handle.read(byte_length)
        if len(block) != byte_length:
            raise IntegrityError("postings_length_mismatch", "adaptive posting block is truncated")
        actual_crc = f"{zlib.crc32(block) & 0xFFFFFFFF:08x}"
        if actual_crc != str(entry["crc32"]):
            raise IntegrityError("postings_crc_mismatch", "adaptive posting block failed CRC-32 validation")
        codec = _codec_for_id(int(entry["codec_id"]), self.config)
        return codec.decode(block, int(entry["count"]))

    def entry(self, field_id: int, token: str) -> dict[str, Any] | None:
        return self._by_key.get((int(field_id), token))

    def postings_for(self, field_id: int, token: str) -> tuple[int, ...]:
        entry = self.entry(field_id, token)
        return () if entry is None else self._read_entry(entry)

    def tokens_with_prefix(self, field_id: int, prefix: str) -> Iterator[str]:
        for entry in self.lexicon.entries:
            if int(entry["field_id"]) == int(field_id) and str(entry["token"]).startswith(prefix):
                yield str(entry["token"])

    def iter_entries(self) -> Iterator[tuple[int, str, tuple[int, ...]]]:
        for entry in self.lexicon.entries:
            yield (
                int(entry["field_id"]),
                str(entry["token"]),
                self._read_entry(entry),
            )

    def close(self) -> None:
        if not self._closed:
            self._handle.close()
            self._closed = True

    def __enter__(self) -> "AdaptivePostingsReader":
        return self

    def __exit__(self, exc_type: object, exc: object, traceback: object) -> None:
        self.close()


def _normalize_schemas(
    schemas: dict[str, Any],
) -> dict[str, SchemaDescriptor]:
    return {
        key: (
            value
            if isinstance(value, SchemaDescriptor)
            else SchemaDescriptor.from_json(value)
        )
        for key, value in schemas.items()
    }


def _selection_digest(
    selections: Iterable[tuple[int, str, AdaptivePostingsSelection]],
) -> str:
    digest = hashlib.sha256()
    for field_id, token, selection in selections:
        encoded_token = token.encode("utf-8")
        digest.update(_encode_uvarint(field_id))
        digest.update(_encode_uvarint(len(encoded_token)))
        digest.update(encoded_token)
        digest.update(_encode_uvarint(selection.codec_id))
        digest.update(_encode_uvarint(len(selection.encoded)))
    return digest.hexdigest()


def _proof_from_actual(
    *,
    index: Path,
    payload: Path,
    postings: Path,
    lexicon: Path,
    segment_id: str,
    expected: dict[tuple[int, str], tuple[int, ...]],
    selections: list[tuple[int, str, AdaptivePostingsSelection]],
    config: AdaptivePostingsConfig,
) -> dict[str, Any]:
    index_length, index_sha256 = _sha256_file(index)
    payload_length, payload_sha256 = _sha256_file(payload)
    postings_length, postings_sha256 = _sha256_file(postings)
    lexicon_length, lexicon_sha256 = _sha256_file(lexicon)
    codec_counts: dict[str, int] = {}
    candidate_bytes: dict[str, int] = {}
    selected_body_bytes = 0
    for _, _, selection in selections:
        codec_counts[selection.codec_name] = codec_counts.get(selection.codec_name, 0) + 1
        selected_body_bytes += len(selection.encoded)
        for name, size in selection.sizes.items():
            candidate_bytes[name] = candidate_bytes.get(name, 0) + size
    for name in CODEC_NAMES.values():
        codec_counts.setdefault(name, 0)
    return {
        "status": "verified",
        "method": "canonical-payload-adaptive-differential-v1",
        "format": ADAPTIVE_POSTINGS_FORMAT,
        "segment_id": segment_id,
        "optimizer": "exact-encoded-byte-cost-v1",
        "config": config.to_json(),
        "index_sha256": index_sha256,
        "payload_sha256": payload_sha256,
        "postings_sha256": postings_sha256,
        "lexicon_sha256": lexicon_sha256,
        "index_byte_length": index_length,
        "payload_byte_length": payload_length,
        "postings_byte_length": postings_length,
        "lexicon_byte_length": lexicon_length,
        "entry_count": len(expected),
        "posting_count": sum(len(values) for values in expected.values()),
        "selected_body_bytes": selected_body_bytes,
        "candidate_encoded_bytes": candidate_bytes,
        "codec_counts": codec_counts,
        "selection_sha256": _selection_digest(selections),
    }


def verify_adaptive_postings(
    index_path: str | Path,
    payload_path: str | Path,
    postings_path: str | Path,
    lexicon_path: str | Path,
    *,
    segment_id: str,
    schemas: dict[str, Any],
    config: AdaptivePostingsConfig | None = None,
) -> dict[str, Any]:
    """Replay canonical payload semantics and prove every adaptive posting."""

    settings = config or AdaptivePostingsConfig()
    index = Path(index_path)
    payload = Path(payload_path)
    postings = Path(postings_path)
    lexicon = Path(lexicon_path)
    normalized_schemas = _normalize_schemas(schemas)
    expected = payload_postings_oracle(
        payload,
        index,
        schemas=normalized_schemas,
    )
    selections: list[tuple[int, str, AdaptivePostingsSelection]] = []
    with AdaptivePostingsReader(
        postings,
        lexicon,
        expected_segment_id=segment_id,
        config=settings,
    ) as reader:
        actual = {
            (field_id, token): values
            for field_id, token, values in reader.iter_entries()
        }
        if actual != expected:
            raise StorageError(
                "postings_incomplete",
                "adaptive postings differ from the canonical payload reference",
            )
        for (field_id, token), values in sorted(
            expected.items(),
            key=lambda item: (item[0][0], item[0][1].encode("utf-8")),
        ):
            selection = choose_posting_codec(values, config=settings)
            entry = reader.entry(field_id, token)
            if entry is None or int(entry["codec_id"]) != selection.codec_id:
                raise StorageError(
                    "postings_codec_mismatch",
                    "adaptive selection is not the measured minimum-cost codec",
                )
            if int(entry["byte_length"]) != len(selection.encoded):
                raise StorageError(
                    "postings_codec_mismatch",
                    "adaptive selected byte length differs from the codec cost",
                )
            selections.append((field_id, token, selection))
    return _proof_from_actual(
        index=index,
        payload=payload,
        postings=postings,
        lexicon=lexicon,
        segment_id=segment_id,
        expected=expected,
        selections=selections,
        config=settings,
    )


@dataclass(frozen=True, slots=True)
class AdaptivePostingsBuildResult:
    segment_id: str
    entry_count: int
    posting_count: int
    proof: dict[str, Any]


def build_adaptive_postings(
    index_path: str | Path,
    payload_path: str | Path,
    postings_path: str | Path,
    lexicon_path: str | Path,
    *,
    segment_id: str,
    schemas: dict[str, Any],
    config: AdaptivePostingsConfig | None = None,
) -> AdaptivePostingsBuildResult:
    """Build a non-serving adaptive candidate and verify it before returning."""

    settings = config or AdaptivePostingsConfig()
    index = Path(index_path)
    payload = Path(payload_path)
    postings = Path(postings_path)
    lexicon = Path(lexicon_path)
    postings.parent.mkdir(parents=True, exist_ok=True)
    lexicon.parent.mkdir(parents=True, exist_ok=True)
    body_temp = postings.with_name(f".{postings.name}.{os.getpid()}.tmp")
    entries: list[dict[str, Any]] = []
    try:
        with body_temp.open("wb") as body:
            for (field_id, token), values in _sqlite_groups(index):
                selection = choose_posting_codec(values, config=settings)
                offset = body.tell()
                write_all(body, selection.encoded)
                entries.append(
                    {
                        "field_id": int(field_id),
                        "token": str(token),
                        "offset": offset,
                        "byte_length": len(selection.encoded),
                        "count": len(values),
                        "crc32": f"{zlib.crc32(selection.encoded) & 0xFFFFFFFF:08x}",
                        "codec_id": selection.codec_id,
                    }
                )
            body.flush()
            os.fsync(body.fileno())
        os.replace(body_temp, postings)
        body_length, body_sha256 = _sha256_file(postings)
        build_adaptive_lexicon(
            entries,
            lexicon,
            segment_id=segment_id,
            body_sha256=body_sha256,
            body_byte_length=body_length,
        )
        proof = verify_adaptive_postings(
            index,
            payload,
            postings,
            lexicon,
            segment_id=segment_id,
            schemas=schemas,
            config=settings,
        )
        return AdaptivePostingsBuildResult(
            segment_id=segment_id,
            entry_count=int(proof["entry_count"]),
            posting_count=int(proof["posting_count"]),
            proof=proof,
        )
    except BaseException:
        postings.unlink(missing_ok=True)
        lexicon.unlink(missing_ok=True)
        raise
    finally:
        body_temp.unlink(missing_ok=True)
