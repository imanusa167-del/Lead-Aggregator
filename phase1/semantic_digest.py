from __future__ import annotations

import hashlib
from functools import lru_cache


MASK = (1 << 128) - 1
EXACT_MULTIPLIER = 0x9E3779B185EBCA87F4A7C15F39CC0605
TOKEN_MULTIPLIER = 0xD1B54A32D192ED03A5A3564E27F2C7B1


@lru_cache(maxsize=65536)
def relation_context(kind: str, parts: tuple[str, ...]) -> bytes:
    encoded = bytearray(kind.encode("ascii"))
    for part in parts:
        value = str(part).encode("utf-8")
        encoded.extend(len(value).to_bytes(4, "big"))
        encoded.extend(value)
    return bytes(encoded)


@lru_cache(maxsize=131072)
def relation_seed(kind: str, parts: tuple[str, ...]) -> tuple[int, int]:
    value = hashlib.blake2b(
        relation_context(kind, parts),
        digest_size=32,
    ).digest()
    return (
        int.from_bytes(value[:16], "big"),
        int.from_bytes(value[16:], "big"),
    )


class RelationDigest:
    """Order-independent 256-bit commitment for a posting relation."""

    _MASK = MASK

    def __init__(self) -> None:
        self.count = 0
        self._sum_left = 0
        self._sum_right = 0

    def add(
        self,
        kind: str,
        parts: tuple[str, ...],
        occurrence: int,
    ) -> None:
        self.add_many(kind, parts, (int(occurrence),))

    def add_many(
        self,
        kind: str,
        parts: tuple[str, ...],
        occurrences: tuple[int, ...] | list[int],
    ) -> None:
        count = len(occurrences)
        if count <= 0:
            return
        self.add_aggregate(
            kind,
            parts,
            count=count,
            occurrence_sum=sum(occurrences),
        )

    def add_aggregate(
        self,
        kind: str,
        parts: tuple[str, ...],
        *,
        count: int,
        occurrence_sum: int,
    ) -> None:
        if count <= 0:
            return
        seed_left, seed_right = relation_seed(kind, parts)
        self._sum_left += (
            count * seed_left + occurrence_sum * EXACT_MULTIPLIER
        )
        self._sum_right += (
            count * seed_right + occurrence_sum * TOKEN_MULTIPLIER
        )
        self.count += count

    def state(self) -> tuple[int, int, int]:
        return self.count, self._sum_left, self._sum_right

    def hexdigest(self) -> str:
        encoded = self.count.to_bytes(8, "big")
        encoded += (self._sum_left & self._MASK).to_bytes(16, "big")
        encoded += (self._sum_right & self._MASK).to_bytes(16, "big")
        return hashlib.sha256(encoded).hexdigest()


def combined_digest(exact: RelationDigest, tokens: RelationDigest) -> str:
    return hashlib.sha256(
        (exact.hexdigest() + tokens.hexdigest()).encode("ascii")
    ).hexdigest()
