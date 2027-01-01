from __future__ import annotations

import io
from pathlib import Path
from typing import Any, BinaryIO

from phase0.contract import QueryRequest, SearchResponse

from .store import DeleteResult, ImportResult, Phase1Store


class Phase1Application:
    """Framework-neutral adapter used by Flask/CLI/shadow-read callers."""

    def __init__(self, data_root: str | Path):
        self.store = Phase1Store(data_root)

    def health(self) -> dict[str, str]:
        return self.store.health()

    def readiness(self) -> tuple[dict[str, Any], int]:
        value = self.store.readiness()
        return value, 200 if value.get("status") == "ready" else 503

    def upload(
        self,
        source_bytes: bytes | BinaryIO,
        source_label: str,
        *,
        encoding: str | None = None,
        delimiter: str | None = None,
    ) -> ImportResult:
        stream = io.BytesIO(source_bytes) if isinstance(source_bytes, bytes) else source_bytes
        return self.store.ingest(
            stream,
            source_label,
            encoding=encoding,
            delimiter=delimiter,
        )

    def search(
        self,
        request: QueryRequest,
        *,
        import_id: str | None = None,
    ) -> SearchResponse:
        return self.store.search(request, import_id=import_id)

    def delete_import(self, import_id: str) -> DeleteResult:
        return self.store.delete_import(import_id)

    def stats(self) -> dict[str, Any]:
        return self.store.stats()

    def verify(self) -> dict[str, Any]:
        return self.store.verify()
