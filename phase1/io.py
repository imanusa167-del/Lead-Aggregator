"""Small durable I/O helpers shared by staging and publication."""

from __future__ import annotations

from typing import Any

from .errors import StorageError


def write_all(handle: Any, data: bytes | bytearray | memoryview) -> None:
    """Write all bytes or fail closed on a short/zero-byte write."""

    view = memoryview(data)
    written = 0
    while written < len(view):
        count = handle.write(view[written:])
        if not isinstance(count, int) or count <= 0:
            raise StorageError(
                "short_write",
                "the storage handle did not accept the complete byte sequence",
            )
        written += count
