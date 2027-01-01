from __future__ import annotations

import json
import sqlite3
from contextlib import contextmanager
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from .errors import IntegrityError, StorageError


_UNSET = object()


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class Catalog:
    """Small SQLite control plane; canonical payload never lives here."""

    def __init__(self, data_root: str | Path):
        self.data_root = Path(data_root)
        self.path = self.data_root / "catalog" / "catalog.sqlite3"
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._initialize()

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.path, timeout=5.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA busy_timeout=5000")
        return conn

    @contextmanager
    def connection(self) -> Iterator[sqlite3.Connection]:
        conn = self._connect()
        try:
            yield conn
        finally:
            conn.close()

    def _initialize(self) -> None:
        with self.connection() as conn:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS catalog_meta (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS schemas (
                    schema_fp TEXT PRIMARY KEY,
                    schema_json TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS imports (
                    import_id TEXT PRIMARY KEY,
                    source_id TEXT NOT NULL,
                    source_label TEXT NOT NULL,
                    source_digest TEXT NOT NULL,
                    source_bytes INTEGER NOT NULL,
                    schema_fp TEXT NOT NULL REFERENCES schemas(schema_fp),
                    sequence INTEGER NOT NULL UNIQUE,
                    state TEXT NOT NULL,
                    row_count INTEGER NOT NULL,
                    rejected_count INTEGER NOT NULL,
                    generation_id TEXT,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_imports_state ON imports(state);
                CREATE INDEX IF NOT EXISTS idx_imports_source ON imports(source_id);
                CREATE TABLE IF NOT EXISTS generations (
                    generation_id TEXT PRIMARY KEY,
                    parent_generation_id TEXT,
                    manifest_hash TEXT NOT NULL,
                    row_count INTEGER NOT NULL,
                    state TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS idx_generations_state
                    ON generations(state, created_at);
                """
            )
            conn.commit()

    def reconcile_startup(self) -> dict[str, list[str]]:
        """Close durable work left behind by an interrupted writer.

        Startup owns this transition: an import that never reached a
        published generation cannot remain IMPORTING forever, and a
        generation that never reached the catalog publication commit must
        never become serving merely because its files still exist.
        """

        with self.connection() as conn:
            try:
                conn.execute("BEGIN IMMEDIATE")
                importing = [
                    str(row["import_id"])
                    for row in conn.execute(
                        "SELECT import_id FROM imports WHERE state = 'IMPORTING'"
                    ).fetchall()
                ]
                prepared = [
                    str(row["generation_id"])
                    for row in conn.execute(
                        "SELECT generation_id FROM generations WHERE state = 'PREPARED'"
                    ).fetchall()
                ]
                if importing:
                    conn.execute(
                        "UPDATE imports SET state = 'FAILED' "
                        "WHERE state = 'IMPORTING'"
                    )
                if prepared:
                    conn.execute(
                        "UPDATE generations SET state = 'ABANDONED' "
                        "WHERE state = 'PREPARED'"
                    )
                conn.commit()
                return {
                    "failed_import_ids": importing,
                    "abandoned_generation_ids": prepared,
                }
            except sqlite3.Error as exc:
                conn.rollback()
                raise StorageError(
                    "catalog_reconcile_failed",
                    "startup catalog reconciliation failed",
                ) from exc

    def _next_epoch(self, key: str) -> int:
        with self.connection() as conn:
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT value FROM catalog_meta WHERE key = ?",
                    (key,),
                ).fetchone()
                current = int(row["value"]) if row is not None else 0
                value = current + 1
                conn.execute(
                    """
                    INSERT INTO catalog_meta(key, value) VALUES (?, ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value
                    """,
                    (key, str(value)),
                )
                conn.commit()
                return value
            except (ValueError, sqlite3.Error) as exc:
                conn.rollback()
                raise StorageError(
                    "catalog_epoch_failed",
                    "catalog epoch allocation failed",
                ) from exc

    def begin_writer_epoch(self) -> int:
        return self._next_epoch("writer_epoch")

    def begin_owner_epoch(self) -> int:
        return self._next_epoch("owner_epoch")

    def register_schema(self, schema_fp: str, schema_json: dict[str, Any]) -> None:
        serialized = json.dumps(
            schema_json,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        with self.connection() as conn:
            row = conn.execute(
                "SELECT schema_json FROM schemas WHERE schema_fp = ?",
                (schema_fp,),
            ).fetchone()
            if row is not None:
                if row["schema_json"] != serialized:
                    raise IntegrityError(
                        "schema_fingerprint_collision",
                        "schema fingerprint maps to different schema bytes",
                    )
                return
            conn.execute(
                "INSERT INTO schemas(schema_fp, schema_json, created_at) VALUES (?, ?, ?)",
                (schema_fp, serialized, utc_now()),
            )
            conn.commit()

    def get_schema(self, schema_fp: str) -> dict[str, Any]:
        with self.connection() as conn:
            row = conn.execute(
                "SELECT schema_json FROM schemas WHERE schema_fp = ?",
                (schema_fp,),
            ).fetchone()
        if row is None:
            raise IntegrityError("unknown_schema", f"schema is not registered: {schema_fp}")
        return json.loads(row["schema_json"])

    def create_import(
        self,
        *,
        import_id: str,
        source_id: str,
        source_label: str,
        source_digest: str,
        source_bytes: int,
        schema_fp: str,
        row_count: int,
        rejected_count: int,
    ) -> int:
        with self.connection() as conn:
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute("SELECT MAX(sequence) AS value FROM imports").fetchone()
                sequence = int(row["value"] or 0) + 1
                conn.execute(
                    """
                    INSERT INTO imports(
                        import_id, source_id, source_label, source_digest,
                        source_bytes, schema_fp, sequence, state,
                        row_count, rejected_count, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, 'IMPORTING', ?, ?, ?)
                    """,
                    (
                        import_id,
                        source_id,
                        source_label,
                        source_digest,
                        source_bytes,
                        schema_fp,
                        sequence,
                        row_count,
                        rejected_count,
                        utc_now(),
                    ),
                )
                conn.commit()
                return sequence
            except sqlite3.IntegrityError as exc:
                conn.rollback()
                raise StorageError("import_conflict", "import identity already exists") from exc
            except sqlite3.Error as exc:
                conn.rollback()
                raise StorageError("catalog_write_failed", "catalog import registration failed") from exc

    def get_import(self, import_id: str) -> dict[str, Any] | None:
        with self.connection() as conn:
            row = conn.execute(
                "SELECT * FROM imports WHERE import_id = ?",
                (import_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def list_imports(self) -> list[dict[str, Any]]:
        with self.connection() as conn:
            rows = conn.execute(
                "SELECT * FROM imports ORDER BY sequence ASC"
            ).fetchall()
        return [dict(row) for row in rows]

    def register_generation(
        self,
        *,
        generation_id: str,
        parent_generation_id: str | None,
        manifest_hash: str,
        row_count: int,
    ) -> None:
        with self.connection() as conn:
            try:
                conn.execute(
                    """
                    INSERT INTO generations(
                        generation_id, parent_generation_id, manifest_hash,
                        row_count, state, created_at
                    ) VALUES (?, ?, ?, ?, 'PREPARED', ?)
                    """,
                    (
                        generation_id,
                        parent_generation_id,
                        manifest_hash,
                        row_count,
                        utc_now(),
                    ),
                )
                conn.commit()
            except sqlite3.Error as exc:
                conn.rollback()
                raise StorageError(
                    "catalog_generation_failed",
                    "catalog generation registration failed",
                ) from exc

    def publish_generation(
        self,
        *,
        generation_id: str,
        manifest_hash: str,
        visible_import_ids: list[str],
        deleted_import_id: str | None = None,
        expected_parent_generation_id: str | None | object = _UNSET,
        writer_epoch: int | None = None,
    ) -> None:
        with self.connection() as conn:
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT state, manifest_hash FROM generations WHERE generation_id = ?",
                    (generation_id,),
                ).fetchone()
                if row is None or row["manifest_hash"] != manifest_hash:
                    raise IntegrityError(
                        "catalog_generation_mismatch",
                        "catalog generation does not match manifest",
                    )
                current_row = conn.execute(
                    "SELECT value FROM catalog_meta WHERE key = 'current_generation'"
                ).fetchone()
                current_generation = (
                    str(current_row["value"]) if current_row is not None else None
                )
                if expected_parent_generation_id is not _UNSET:
                    expected_parent = (
                        str(expected_parent_generation_id)
                        if expected_parent_generation_id is not None
                        else None
                    )
                    if current_generation != expected_parent:
                        raise StorageError(
                            "stale_writer",
                            "the generation parent is no longer current",
                        )
                if writer_epoch is not None:
                    epoch_row = conn.execute(
                        "SELECT value FROM catalog_meta WHERE key = 'writer_epoch'"
                    ).fetchone()
                    current_epoch = int(epoch_row["value"]) if epoch_row is not None else 0
                    if current_epoch != int(writer_epoch):
                        raise StorageError(
                            "stale_writer",
                            "the writer epoch is no longer current",
                        )
                if row["state"] != "PREPARED":
                    raise StorageError(
                        "stale_writer",
                        "the generation is no longer prepared for publication",
                    )
                conn.execute(
                    "UPDATE generations SET state = 'READY' WHERE generation_id = ?",
                    (generation_id,),
                )
                if visible_import_ids:
                    placeholders = ",".join("?" for _ in visible_import_ids)
                    conn.execute(
                        f"""
                        UPDATE imports
                        SET state = 'READY', generation_id = ?
                        WHERE import_id IN ({placeholders})
                        """,
                        [generation_id, *visible_import_ids],
                    )
                if deleted_import_id is not None:
                    conn.execute(
                        """
                        UPDATE imports
                        SET state = 'DELETED', generation_id = ?
                        WHERE import_id = ?
                        """,
                        (generation_id, deleted_import_id),
                    )
                    if (
                        expected_parent_generation_id is not _UNSET
                        and expected_parent_generation_id is not None
                    ):
                        conn.execute(
                            """
                            UPDATE generations
                            SET state = 'RETIRED'
                            WHERE generation_id = ? AND state = 'READY'
                            """,
                            (str(expected_parent_generation_id),),
                        )
                conn.execute(
                    """
                    INSERT INTO catalog_meta(key, value) VALUES ('current_generation', ?)
                    ON CONFLICT(key) DO UPDATE SET value = excluded.value
                    """,
                    (generation_id,),
                )
                conn.commit()
            except (IntegrityError, sqlite3.Error) as exc:
                conn.rollback()
                if isinstance(exc, IntegrityError):
                    raise
                raise StorageError(
                    "catalog_publish_failed",
                    "catalog generation publication failed",
                ) from exc

    def abandon_generation(self, generation_id: str) -> None:
        with self.connection() as conn:
            try:
                conn.execute(
                    """
                    UPDATE generations
                    SET state = 'ABANDONED'
                    WHERE generation_id = ? AND state = 'PREPARED'
                    """,
                    (generation_id,),
                )
                conn.commit()
            except sqlite3.Error as exc:
                conn.rollback()
                raise StorageError(
                    "catalog_generation_failed",
                    "catalog generation abandonment failed",
                ) from exc

    def mark_import_failed(self, import_id: str) -> None:
        with self.connection() as conn:
            conn.execute(
                "UPDATE imports SET state = 'FAILED' WHERE import_id = ?",
                (import_id,),
            )
            conn.commit()

    def current_generation(self) -> str | None:
        with self.connection() as conn:
            row = conn.execute(
                "SELECT value FROM catalog_meta WHERE key = 'current_generation'"
            ).fetchone()
        return str(row["value"]) if row is not None else None

    def set_current_generation(self, generation_id: str) -> None:
        with self.connection() as conn:
            conn.execute(
                """
                INSERT INTO catalog_meta(key, value) VALUES ('current_generation', ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (generation_id,),
            )
            conn.commit()

    def retire_generation(self, generation_id: str) -> None:
        with self.connection() as conn:
            try:
                current = conn.execute(
                    "SELECT value FROM catalog_meta WHERE key = 'current_generation'"
                ).fetchone()
                if current is not None and current["value"] == generation_id:
                    raise IntegrityError(
                        "cannot_retire_current_generation",
                        "the serving generation cannot be retired",
                    )
                conn.execute(
                    """
                    UPDATE generations
                    SET state = 'RETIRED'
                    WHERE generation_id = ? AND state = 'READY'
                    """,
                    (generation_id,),
                )
                conn.commit()
            except IntegrityError:
                conn.rollback()
                raise
            except sqlite3.Error as exc:
                conn.rollback()
                raise StorageError(
                    "catalog_retire_failed",
                    "catalog generation retirement failed",
                ) from exc

    def ready_generation_ids(self) -> list[str]:
        with self.connection() as conn:
            rows = conn.execute(
                """
                SELECT generation_id FROM generations
                WHERE state = 'READY'
                ORDER BY created_at DESC
                """
            ).fetchall()
        return [str(row["generation_id"]) for row in rows]

    def retired_generation_ids(self) -> list[str]:
        with self.connection() as conn:
            rows = conn.execute(
                """
                SELECT generation_id FROM generations
                WHERE state = 'RETIRED'
                ORDER BY created_at ASC
                """
            ).fetchall()
        return [str(row["generation_id"]) for row in rows]

    def get_generation(self, generation_id: str) -> dict[str, Any] | None:
        with self.connection() as conn:
            row = conn.execute(
                "SELECT * FROM generations WHERE generation_id = ?",
                (generation_id,),
            ).fetchone()
        return dict(row) if row is not None else None

    def stats(self) -> dict[str, Any]:
        with self.connection() as conn:
            imports = conn.execute("SELECT COUNT(*) FROM imports").fetchone()[0]
            visible = conn.execute(
                "SELECT COUNT(*) FROM imports WHERE state = 'READY'"
            ).fetchone()[0]
            generations = conn.execute(
                "SELECT COUNT(*) FROM generations WHERE state = 'READY'"
            ).fetchone()[0]
        return {
            "imports": int(imports),
            "visible_imports": int(visible),
            "ready_generations": int(generations),
            "current_generation": self.current_generation(),
        }
