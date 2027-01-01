from __future__ import annotations

import io
import heapq
import shutil
import tempfile
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any, BinaryIO, Callable, Iterator

from phase0.contract import (
    Availability,
    CityClause,
    ContractError,
    ExactClause,
    FieldValue,
    PrefixClause,
    QueryRequest,
    QueryPlan,
    SearchResponse,
    SearchResult,
    TextClause,
    YearClause,
    Presence,
)
from phase0.planner import QueryPlanner, exact_key, tokenize_text

from .catalog import Catalog
from .compact import FRAMED_VERSION
from .cursor import CursorCodec
from .errors import (
    IntegrityError,
    Phase1Error,
    QuotaExceeded,
    RecoveryRequired,
    StorageError,
)
from .generation import (
    CrossProcessFileLock,
    GenerationBuilder,
    GenerationManager,
    GenerationReader,
    SegmentGenerationBuilder,
    build_segment,
    build_compact_segment,
    validate_generation,
)
from .ids import new_id, safe_display_label, sha256_json
from .ingest import StagedImport, build_staged_import, stage_source
from .ledger import HARD_LIMIT_BYTES, assert_within, measure
from .lcr import LCRReader, SERVING_BROTLI_BLOCK_TARGET
from .postings import BINARY_LEXICON_FORMAT
from .schema import SchemaDescriptor


@dataclass(frozen=True, slots=True)
class ImportResult:
    import_id: str
    source_id: str
    source_label: str
    source_digest: str
    schema_fp: str
    records_count: int
    rejected_count: int
    generation_id: str
    source_format: str = "csv"
    member_count: int = 1

    def to_json(self) -> dict[str, Any]:
        return {
            "success": True,
            "import_id": self.import_id,
            "source_id": self.source_id,
            "filename": self.source_label,
            "source_digest": self.source_digest,
            "schema_fp": self.schema_fp,
            "records_count": self.records_count,
            "rejected_count": self.rejected_count,
            "generation_id": self.generation_id,
            "source_format": self.source_format,
            "member_count": self.member_count,
        }


@dataclass(frozen=True, slots=True)
class DeleteResult:
    import_id: str
    deleted_records: int
    generation_id: str

    def to_json(self) -> dict[str, Any]:
        return {
            "success": True,
            "import_id": self.import_id,
            "deleted_count": self.deleted_records,
            "generation_id": self.generation_id,
        }


class _MigrationFence:
    """Internal handle for the source-root fence held by a location move."""

    def __init__(
        self,
        manager: GenerationManager,
        *,
        operation_id: str,
        target_root: Path,
    ):
        self._manager = manager
        self._operation_id = operation_id
        self._target_root = target_root
        self._preserve = False

    def mark_cutover(self, target_manifest_sha256: str | None) -> None:
        self._manager.mark_migration_cutover(
            operation_id=self._operation_id,
            target_root=self._target_root,
            target_manifest_sha256=target_manifest_sha256,
        )

    def preserve(self) -> None:
        """Keep the fence if config durability becomes uncertain."""

        self._preserve = True

    @property
    def should_preserve(self) -> bool:
        return self._preserve


class Phase1Store:
    """Cross-process one-writer immutable-snapshot application seam.

    Search keeps a small process-local cache of validated readers keyed by
    generation_id. Each cached entry pins one durable lease; the lease stays
    open until the generation is no longer current or the store closes. That
    removes the O(generation_size) validation+parse cost from every request
    while keeping cross-process safety: a writer that publishes a new
    generation atomically swaps the current pointer, and the next search
    picks the new generation_id and opens a fresh reader.
    """

    _READER_CACHE_SIZE = 4

    def __init__(
        self,
        data_root: str | Path,
        *,
        quota_bytes: int = HARD_LIMIT_BYTES,
        reserve_bytes: int = 0,
        fault_hook: Callable[[str], None] | None = None,
        writer_lock_timeout_seconds: float = 30.0,
        lease_ttl_seconds: float = 30.0,
        postings_mode: str = "auto",
        storage_format: str = "segments-v1",
        defer_startup: bool = False,
    ):
        if storage_format not in {"segments-v1", "segments-v2"}:
            raise ValueError("storage_format must be segments-v1 or segments-v2")
        self.data_root = Path(data_root)
        self.data_root.mkdir(parents=True, exist_ok=True)
        self.quota_bytes = int(quota_bytes)
        self.reserve_bytes = int(reserve_bytes)
        self.storage_format = storage_format
        self._writer_lock = CrossProcessFileLock(
            self.data_root / "locks" / "writer.lock",
            timeout_seconds=writer_lock_timeout_seconds,
            busy_code="writer_busy",
        )
        self._lease_registry_lock = CrossProcessFileLock(
            self.data_root / "locks" / "leases.lock",
            timeout_seconds=writer_lock_timeout_seconds,
            busy_code="lease_registry_busy",
        )
        self.catalog = Catalog(self.data_root)
        self.manager = GenerationManager(
            self.data_root,
            self.catalog,
            fault_hook=fault_hook,
            writer_lock=self._writer_lock,
            lease_registry_lock=self._lease_registry_lock,
            lease_ttl_seconds=lease_ttl_seconds,
            postings_mode=postings_mode,
            auto_start=not defer_startup,
        )
        self.cursor = CursorCodec(self.data_root / "catalog" / "cursor.key")
        self._reader_cache: dict[str, GenerationReader] = {}
        self._reader_cache_lock = threading.Lock()
        self._runtime_lock = threading.RLock()
        self._startup_done = threading.Event()
        self._startup_thread: threading.Thread | None = None
        self._startup_callbacks: list[Callable[[], None]] = []
        self._closed = False
        self._mutation_gate: Callable[[], None] | None = None
        self._runtime_state = "starting" if defer_startup else "ready"
        self._runtime_error: dict[str, str] | None = None
        self._runtime_progress: dict[str, Any] = {
            "stage": "opening_catalog",
            "message": "Запускаю хранилище",
            "generation_id": None,
            "completed": None,
            "total": None,
            "percent": None,
        }
        self._serving_manifest = self.manager.validated_manifest
        self._serving_binding = (
            self.manager.current_binding()
            if self._serving_manifest is not None
            else None
        )
        self._ledger_snapshot: Any | None = None
        self._reclaim_orphan_staging()
        if defer_startup:
            self._startup_thread = None
        else:
            self._finish_startup_state()
            self._startup_done.set()

    def _finish_startup_state(self) -> None:
        """Publish the result of one completed GenerationManager startup."""

        with self._runtime_lock:
            if self._closed:
                return
            self._serving_manifest = self.manager.validated_manifest
            self._serving_binding = (
                self.manager.current_binding()
                if self._serving_manifest is not None
                else None
            )
            if self.manager.recovery_error:
                self._runtime_state = "repair_required"
                self._runtime_error = {
                    **(
                        self.manager.recovery_error_detail
                        or {
                            "code": "repair_required",
                            "message": "no validated generation is available",
                        }
                    ),
                }
            elif self._serving_manifest is None:
                self._runtime_state = "search_unavailable"
                self._runtime_error = {
                    "code": "search_unavailable",
                    "message": "no generation has been published",
                }
            else:
                self._runtime_state = "ready"
                self._runtime_error = None
            self._runtime_progress = {
                "stage": "ready",
                "message": "Хранилище готово",
                "generation_id": (
                    self._serving_manifest.get("generation_id")
                    if self._serving_manifest is not None
                    else None
                ),
                "completed": None,
                "total": None,
                "percent": 100,
            }
        try:
            self._ledger_snapshot = measure(self.data_root)
        except OSError:
            self._ledger_snapshot = None
        with self._runtime_lock:
            callbacks = list(self._startup_callbacks)
            self._startup_callbacks.clear()
        for callback in callbacks:
            self._run_startup_callback(callback)

    def _run_startup_callback(self, callback: Callable[[], None]) -> None:
        try:
            callback()
        except Phase1Error as exc:
            with self._runtime_lock:
                self._runtime_state = "repair_required"
                self._runtime_error = {
                    "code": exc.code,
                    "message": exc.message,
                }
                self._runtime_progress = {
                    "stage": "error",
                    "message": "Проверка настройки хранилища завершилась ошибкой",
                    "generation_id": None,
                    "completed": None,
                    "total": None,
                    "percent": 100,
                }
        except BaseException:
            with self._runtime_lock:
                self._runtime_state = "repair_required"
                self._runtime_error = {
                    "code": "startup_failed",
                    "message": "storage startup finalization failed",
                }
                self._runtime_progress = {
                    "stage": "error",
                    "message": "Проверка настройки хранилища завершилась ошибкой",
                    "generation_id": None,
                    "completed": None,
                    "total": None,
                    "percent": 100,
                }

    def add_startup_callback(self, callback: Callable[[], None]) -> None:
        """Run a post-validation callback now or after deferred startup."""

        with self._runtime_lock:
            already_started = self._startup_done.is_set()
            if not already_started:
                self._startup_callbacks.append(callback)
        if already_started:
            self._run_startup_callback(callback)

    def _startup_worker(self) -> None:
        with self._runtime_lock:
            if self._closed:
                self._startup_done.set()
                return
            self._runtime_state = "starting"
            self._runtime_progress = {
                "stage": "validating_projection",
                "message": "Проверяю целостность базы данных",
                "generation_id": None,
                "completed": None,
                "total": None,
                "percent": None,
            }
        try:
            self.manager.start()
            self._finish_startup_state()
        except Phase1Error as exc:
            with self._runtime_lock:
                self._runtime_state = "repair_required"
                self._runtime_error = {"code": exc.code, "message": exc.message}
                self._runtime_progress = {
                    "stage": "error",
                    "message": "Проверка хранилища завершилась ошибкой",
                    "generation_id": None,
                    "completed": None,
                    "total": None,
                    "percent": None,
                }
        except BaseException as exc:
            with self._runtime_lock:
                self._runtime_state = "repair_required"
                self._runtime_error = {
                    "code": "startup_failed",
                    "message": "storage startup failed",
                }
                self._runtime_progress = {
                    "stage": "error",
                    "message": "Запуск хранилища завершился ошибкой",
                    "generation_id": None,
                    "completed": None,
                    "total": None,
                    "percent": None,
                }
            # Keep the exception available for diagnostics without allowing a
            # daemon thread to terminate the process.
            _ = exc
        finally:
            self._startup_done.set()

    def start_background(self) -> None:
        """Start recovery without blocking HTTP liveness endpoints."""

        with self._runtime_lock:
            if self._closed or self._startup_done.is_set():
                return
            if self._startup_thread is not None:
                return
            self._startup_thread = threading.Thread(
                target=self._startup_worker,
                name="lead-aggregator-startup",
                daemon=True,
            )
            self._startup_thread.start()

    def wait_until_started(self, timeout: float | None = None) -> bool:
        return self._startup_done.wait(timeout)

    def _runtime_snapshot(self) -> dict[str, Any]:
        with self._runtime_lock:
            state = self._runtime_state
            manifest = self._serving_manifest
            error = dict(self._runtime_error) if self._runtime_error else None
            progress = dict(self._runtime_progress)
        return {
            "state": state,
            "manifest": manifest,
            "error": error,
            "progress": progress,
        }

    def _record_published_manifest(self, manifest: dict[str, Any]) -> None:
        """Atomically replace the process-local serving snapshot after publish."""

        with self._runtime_lock:
            if self._closed:
                return
            self._serving_manifest = manifest
            self._serving_binding = self.manager.current_binding()
            self._runtime_state = "ready"
            self._runtime_error = None
            self._runtime_progress = {
                "stage": "ready",
                "message": "Хранилище готово",
                "generation_id": manifest.get("generation_id"),
                "completed": None,
                "total": None,
                "percent": 100,
            }
        try:
            self._ledger_snapshot = measure(self.data_root)
        except OSError:
            self._ledger_snapshot = None

    def _require_control_ready(self) -> None:
        runtime = self._runtime_snapshot()
        state = runtime["state"]
        if state == "starting":
            raise RecoveryRequired(
                "index_not_ready",
                "storage startup validation is still in progress",
            )
        if state == "repair_required":
            error = runtime["error"] or {
                "code": "repair_required",
                "message": "no validated generation is available",
            }
            raise RecoveryRequired(
                "repair_required",
                str(error.get("message", "no validated generation is available")),
            )
        if not self._serving_snapshot_matches():
            raise RecoveryRequired(
                "repair_required",
                "CURRENT changed outside this process; restart is required",
            )

    def _serving_snapshot_matches(self) -> bool:
        runtime = self._runtime_snapshot()
        if runtime["manifest"] is None:
            return self.manager.current_binding() is None
        try:
            return self.manager.current_binding() == self._serving_binding
        except Phase1Error:
            return False

    def _require_search_ready(self) -> None:
        self._require_control_ready()
        if self._runtime_snapshot()["state"] == "search_unavailable":
            raise RecoveryRequired(
                "search_unavailable",
                "no generation has been published",
            )

    def _reclaim_orphan_staging(self) -> None:
        """Remove staging left behind by a hard-killed writer.

        Startup is the only safe reclaim point. A non-blocking writer-lock
        probe proves no import is in flight anywhere; while another process
        holds the lock, its staging belongs to a live import and is left
        untouched. Orphan bytes otherwise stay in the storage ledger forever
        with no import to show for them.
        """

        staging = self.data_root / "staging"
        if not staging.is_dir():
            return
        probe = CrossProcessFileLock(
            self.data_root / "locks" / "writer.lock",
            timeout_seconds=0,
            busy_code="writer_busy",
        )
        try:
            with probe:
                for child in staging.iterdir():
                    if child.is_dir() and not child.is_symlink():
                        shutil.rmtree(child, ignore_errors=True)
                    else:
                        child.unlink(missing_ok=True)
        except StorageError:
            # Another process is importing right now; it owns its staging.
            return

    @contextmanager
    def _writer_operation(self) -> Iterator[int]:
        self._require_control_ready()
        with self._writer_lock:
            self._require_control_ready()
            self.manager.assert_migration_writable()
            if self._mutation_gate is not None:
                self._mutation_gate()
            yield self.catalog.begin_writer_epoch()

    def set_mutation_gate(self, gate: Callable[[], None] | None) -> None:
        """Install an administrative gate checked after writer-lock acquire."""

        self._mutation_gate = gate

    @contextmanager
    def migration_barrier(
        self,
        *,
        operation_id: str | None = None,
        target_root: str | Path | None = None,
    ) -> Iterator[_MigrationFence | None]:
        """Hold the writer seam while an administrative snapshot is cut over.

        The storage-location module uses this public seam to prevent an
        import or delete from publishing a generation between the source
        snapshot, destination validation, and configuration commit. Search
        remains available against the immutable current reader.
        """

        self._require_control_ready()
        with self._writer_lock:
            self._require_control_ready()
            self.manager.assert_migration_writable()
            fence: _MigrationFence | None = None
            if operation_id is not None:
                if target_root is None:
                    raise ValueError("target_root is required for a migration fence")
                target = Path(target_root).resolve()
                self.manager.begin_migration_fence(
                    operation_id=operation_id,
                    target_root=target,
                )
                fence = _MigrationFence(
                    self.manager,
                    operation_id=operation_id,
                    target_root=target,
                )
            try:
                yield fence
            except BaseException:
                if fence is not None and not fence.should_preserve:
                    self.manager.clear_migration_fence()
                raise
            else:
                if fence is not None and not fence.should_preserve:
                    self.manager.clear_migration_fence()

    def health(self) -> dict[str, Any]:
        runtime = self._runtime_snapshot()
        return {
            "status": "ok",
            "phase": "1",
            "startup_state": runtime["state"],
            "progress": runtime["progress"],
        }

    def readiness(self) -> dict[str, Any]:
        runtime = self._runtime_snapshot()
        state = runtime["state"]
        if state == "starting":
            return {
                "status": "starting",
                "ready": False,
                "startup_ready": False,
                "availability": Availability.INDEX_NOT_READY.value,
                "progress": runtime["progress"],
                "error": {
                    "code": "index_not_ready",
                    "message": "storage startup validation is still in progress",
                },
                "data": None,
            }
        if state == "repair_required":
            return {
                "status": "repair_required",
                "ready": False,
                "startup_ready": False,
                "availability": Availability.REPAIR_REQUIRED.value,
                "progress": runtime["progress"],
                "error": {
                    **(runtime["error"] or {}),
                },
                "data": None,
            }
        manifest = runtime["manifest"]
        if not self._serving_snapshot_matches():
            return {
                "status": "repair_required",
                "ready": False,
                "startup_ready": False,
                "availability": Availability.REPAIR_REQUIRED.value,
                "progress": runtime["progress"],
                "error": {
                    "code": "repair_required",
                    "message": "CURRENT changed outside this process; restart is required",
                },
                "data": None,
            }
        if manifest is None:
            return {
                "status": "search_unavailable",
                "ready": False,
                "startup_ready": True,
                "availability": Availability.SEARCH_UNAVAILABLE.value,
                "error": {
                    "code": "search_unavailable",
                    "message": "no generation has been published",
                },
                "progress": runtime["progress"],
                "data": {
                    "generation_id": None,
                    "row_count": 0,
                },
            }
        return {
            "status": "ready",
            "ready": True,
            "startup_ready": True,
            "availability": Availability.READY.value,
            "generation_id": manifest["generation_id"],
            "row_count": manifest["row_count"],
            "progress": runtime["progress"],
            "data": {
                "generation_id": manifest["generation_id"],
                "row_count": manifest["row_count"],
            },
        }

    def _seekable_length(self, source: BinaryIO) -> int | None:
        try:
            position = source.tell()
            source.seek(0, io.SEEK_END)
            length = source.tell() - position
            source.seek(position)
            return max(0, int(length))
        except (AttributeError, OSError, ValueError):
            return None

    def _preflight_source(self, source: BinaryIO) -> None:
        length = self._seekable_length(source)
        if length is None:
            return
        snapshot = measure(self.data_root)
        assert_within(
            snapshot,
            limit_bytes=self.quota_bytes,
            projected_extra_bytes=max(1024, length * 4),
            reserve_bytes=self.reserve_bytes,
        )

    def _current_reader(self) -> GenerationReader | None:
        self._require_control_ready()
        runtime = self._runtime_snapshot()
        if runtime["manifest"] is None:
            return None
        return self.manager.open(
            validated_manifest=runtime["manifest"],
        )

    def _open_reader(self, generation_id: str | None) -> GenerationReader:
        """Open a validated reader, reusing the cached one when possible.

        The cache is keyed by generation_id. Each cached entry holds one
        durable reader lease; the lease is released only when the entry is
        evicted or invalidated by a new generation. We deliberately do not
        reuse readers across generation swaps: stale snapshots would serve
        stale rows, and the whole point of the lease model is that a reader
        pins exactly one immutable snapshot.
        """

        selected = generation_id or self.manager.current_id()
        if selected is None:
            raise RecoveryRequired(
                "search_unavailable", "no generation has been published"
            )
        with self._reader_cache_lock:
            cached = self._reader_cache.get(selected)
            if cached is not None:
                return cached
            trusted_manifest = None
            runtime_manifest = self._runtime_snapshot()["manifest"]
            if (
                runtime_manifest is not None
                and str(runtime_manifest.get("generation_id")) == selected
            ):
                trusted_manifest = runtime_manifest
            reader = self.manager.open(
                selected,
                validated_manifest=trusted_manifest,
            )
            self._reader_cache[selected] = reader
            # Evict older generations to keep the cache bounded. Each evicted
            # reader releases its lease, letting the manager reclaim it.
            while len(self._reader_cache) > self._READER_CACHE_SIZE:
                old_id = next(iter(self._reader_cache))
                if old_id == selected:
                    break
                old_reader = self._reader_cache.pop(old_id)
                try:
                    old_reader.close()
                except Exception:
                    pass
            return reader

    def _invalidate_reader_cache(self) -> None:
        """Drop every cached reader. Called after any write that can publish
        a new generation so the next search opens the fresh snapshot."""

        with self._reader_cache_lock:
            readers = list(self._reader_cache.values())
            self._reader_cache.clear()
        for reader in readers:
            try:
                reader.close()
            except Exception:
                pass

    def close(self) -> None:
        """Release every cached reader lease and file handle.

        The HTTP server and CLI keep the store alive for the process
        lifetime, but tests and embedders must be able to release resources
        deterministically instead of waiting for GC.
        """

        with self._runtime_lock:
            self._closed = True
        self._invalidate_reader_cache()

    def __enter__(self) -> Phase1Store:
        return self

    def __exit__(self, *_exc: object) -> None:
        self.close()

    def __del__(self) -> None:
        # Best-effort cleanup for embedders that never call close(). This
        # cannot guarantee deterministic release (cycles keep the object
        # alive), but prevents the common leak when a store is dropped.
        try:
            self.close()
        except Exception:
            pass

    def _can_reuse_segments(self, manifest: dict[str, Any]) -> bool:
        """Return whether the current segment artifacts match this writer.

        Phase 6 changed the sidecar layout from v2 to v3. A generation
        manifest is global to all of its segments, so reusing a v2 segment
        under a newly written v3 manifest would create an invalid mixed
        generation. Rebuild incompatible segments from the canonical payload
        instead of publishing that mixed state.
        """

        if self.storage_format == "segments-v2":
            return (
                manifest.get("storage_format") == "segments-v2"
                and manifest.get("index_format") == "compact-sidecar-v2"
                and manifest.get("payload_format") in {
                    "lcr2-blocked-zlib",
                    "lcrb-blocked-brotli",
                    "lcr-mixed-v1",
                }
                and manifest.get("postings_format") is None
                and all(
                    segment.get("semantic_completeness", {}).get("status")
                    == "verified"
                    for segment in manifest.get("segments", [])
                )
            )
        return (
            manifest.get("storage_format") == "segments-v1"
            and manifest.get("index_format") == "sqlite-sidecar-v3"
            and manifest.get("payload_format") == "lcr2-blocked-zlib"
            and manifest.get("postings_format") == BINARY_LEXICON_FORMAT
        )

    def _build_segment(
        self,
        *,
        schemas: dict[str, SchemaDescriptor],
        records: Iterator[tuple[dict[str, Any], int]] | None = None,
        payload_source: Path | None = None,
        imports: dict[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        builder = (
            build_compact_segment
            if self.storage_format == "segments-v2"
            else build_segment
        )
        if self.storage_format == "segments-v2":
            return builder(
                self.data_root,
                schemas=schemas,
                records=records,
                payload_source=payload_source,
                imports=imports,
                wire_version=FRAMED_VERSION,
                payload_codec="brotli",
                payload_block_target=SERVING_BROTLI_BLOCK_TARGET,
            )
        if records is None:
            raise ValueError("records are required for the legacy segment builder")
        return builder(
            self.data_root,
            schemas=schemas,
            records=records,
        )

    def _build_segment_generation(
        self,
        *,
        previous_reader: GenerationReader | None,
        staged: StagedImport,
        imports: list[dict[str, Any]],
        generation_id: str,
        parent_id: str | None,
    ) -> tuple[Path, dict[str, Any], frozenset[str]]:
        schemas = dict(previous_reader.schemas) if previous_reader is not None else {}
        schemas[staged.schema.schema_fp] = staged.schema
        segments: list[dict[str, Any]] = []
        created_segments: list[str] = []
        trusted_segment_ids: set[str] = set()
        builder: SegmentGenerationBuilder | None = None
        import_descriptors = {
            str(item["import_id"]): item
            for item in imports
        }
        try:
            if (
                previous_reader is not None
                and self._can_reuse_segments(previous_reader.manifest)
            ):
                segments.extend(previous_reader.manifest.get("segments", []))
                trusted_segment_ids.update(
                    str(segment["segment_id"])
                    for segment in previous_reader.manifest.get("segments", [])
                )
            elif previous_reader is not None:
                sequence_by_import = {
                    item["import_id"]: int(item["sequence"])
                    for item in imports
                }
                base_segment = self._build_segment(
                    schemas=schemas,
                    records=(
                        (
                            record,
                            sequence_by_import[record["import_id"]],
                        )
                        for record in previous_reader.iter_records()
                    ),
                    imports=import_descriptors,
                )
                segments.append(base_segment)
                created_segments.append(str(base_segment["segment_id"]))
                trusted_segment_ids.add(str(base_segment["segment_id"]))

            if staged.records_count:
                new_segment = self._build_segment(
                    schemas=schemas,
                    records=(
                        (
                            (record, int(imports[-1]["sequence"]))
                            for record in self._iter_staged_records(staged)
                        )
                        if self.storage_format != "segments-v2"
                        else None
                    ),
                    payload_source=(
                        staged.payload_path
                        if self.storage_format == "segments-v2"
                        else None
                    ),
                    imports=import_descriptors,
                )
                segments.append(new_segment)
                created_segments.append(str(new_segment["segment_id"]))
                trusted_segment_ids.add(str(new_segment["segment_id"]))

            builder = SegmentGenerationBuilder(
                self.data_root,
                generation_id=generation_id,
                parent_generation_id=parent_id,
                schemas=schemas,
                imports=imports,
                segments=segments,
                tombstones=(
                    list(previous_reader.manifest.get("tombstones", []))
                    if previous_reader is not None
                    else []
                ),
                storage_format=self.storage_format,
                index_format=(
                    "compact-sidecar-v2"
                    if self.storage_format == "segments-v2"
                    else "sqlite-sidecar-v3"
                ),
                postings_format=(
                    None
                    if self.storage_format == "segments-v2"
                    else BINARY_LEXICON_FORMAT
                ),
            )
            candidate_dir, manifest = builder.finish()
            return candidate_dir, manifest, frozenset(trusted_segment_ids)
        except BaseException:
            if builder is not None:
                builder.abort()
            for segment_id in created_segments:
                shutil.rmtree(self.data_root / "segments" / segment_id, ignore_errors=True)
            raise

    def _iter_staged_records(
        self,
        staged: StagedImport,
    ) -> Iterator[dict[str, Any]]:
        with LCRReader(staged.payload_path) as reader:
            for _, _, record in reader.iter_records():
                yield record

    def _preflight_compaction(self, manifest: dict[str, Any]) -> None:
        """Reserve the old segment footprint before allocating a replacement."""

        replacement_upper_bound = sum(
            int(artifact["byte_length"])
            for segment in manifest.get("segments", [])
            for artifact in segment.get("files", [])
        )
        if replacement_upper_bound <= 0:
            return
        assert_within(
            measure(self.data_root),
            limit_bytes=self.quota_bytes,
            projected_extra_bytes=replacement_upper_bound + 64 * 1024,
            reserve_bytes=self.reserve_bytes,
        )

    def ingest(
        self,
        source: BinaryIO,
        source_label: str,
        *,
        encoding: str | None = None,
        delimiter: str | None = None,
        max_source_bytes: int | None = None,
    ) -> ImportResult:
        with self._writer_operation() as writer_epoch:
            self._preflight_source(source)
            import_id = new_id("import")
            label = safe_display_label(source_label)
            operation_dir = self.data_root / "staging" / import_id
            source_path: Path | None = None
            candidate_dir: Path | None = None
            previous_reader: GenerationReader | None = None
            try:
                source_path, digest, source_bytes = stage_source(
                    source,
                    operation_dir,
                    max_bytes=max_source_bytes,
                )
                staged = build_staged_import(
                    source_path,
                    source_digest=digest,
                    source_bytes=source_bytes,
                    source_label=label,
                    import_id=import_id,
                    staging_dir=operation_dir,
                    encoding=encoding,
                    delimiter=delimiter,
                    payload_codec=(
                        "brotli"
                        if self.storage_format == "segments-v2"
                        else "zlib"
                    ),
                    payload_block_target=(
                        SERVING_BROTLI_BLOCK_TARGET
                        if self.storage_format == "segments-v2"
                        else 1 << 20
                    ),
                )
                self.catalog.register_schema(
                    staged.schema.schema_fp,
                    staged.schema.to_json(),
                )
                sequence = self.catalog.create_import(
                    import_id=staged.import_id,
                    source_id=staged.source_id,
                    source_label=staged.source_label,
                    source_digest=staged.source_digest,
                    source_bytes=staged.source_bytes,
                    schema_fp=staged.schema.schema_fp,
                    row_count=staged.records_count,
                    rejected_count=staged.rejected_count,
                )
                previous_reader = self._current_reader()
                if previous_reader is None:
                    schemas: dict[str, SchemaDescriptor] = {}
                    imports: list[dict[str, Any]] = []
                else:
                    schemas = dict(previous_reader.schemas)
                    imports = list(previous_reader.manifest.get("imports", []))
                schemas[staged.schema.schema_fp] = staged.schema
                imports.append(
                    {
                        "import_id": staged.import_id,
                        "source_id": staged.source_id,
                        "source_label": staged.source_label,
                        "source_digest": staged.source_digest,
                        "source_bytes": staged.source_bytes,
                        "schema_fp": staged.schema.schema_fp,
                        "sequence": sequence,
                        "row_count": staged.records_count,
                        "rejected_count": staged.rejected_count,
                        "source_format": staged.source_format,
                        "parser_profile": staged.parser_profile,
                        "members": list(staged.members),
                    }
                )
                generation_id = new_id("gen")
                parent_id = self.manager.current_id()
                candidate_dir, manifest, trusted_segment_ids = self._build_segment_generation(
                    previous_reader=previous_reader,
                    staged=staged,
                    imports=imports,
                    generation_id=generation_id,
                    parent_id=parent_id,
                )
                validate_generation(
                    candidate_dir,
                    storage_root=self.data_root,
                    trusted_segment_ids=(
                        trusted_segment_ids
                        if self.storage_format == "segments-v2"
                        else frozenset()
                    ),
                )
                ledger = measure(self.data_root)
                assert_within(
                    ledger,
                    limit_bytes=self.quota_bytes,
                    reserve_bytes=self.reserve_bytes,
                )
                published_id = self.manager.publish(
                    candidate_dir,
                    manifest,
                    visible_import_ids=[item["import_id"] for item in imports],
                    expected_parent_generation_id=parent_id,
                    writer_epoch=writer_epoch,
                )
                self._invalidate_reader_cache()
                self._record_published_manifest(manifest)
                return ImportResult(
                    import_id=staged.import_id,
                    source_id=staged.source_id,
                    source_label=staged.source_label,
                    source_digest=staged.source_digest,
                    schema_fp=staged.schema.schema_fp,
                    records_count=staged.records_count,
                    rejected_count=staged.rejected_count,
                    generation_id=published_id,
                    source_format=staged.source_format,
                    member_count=len(staged.members),
                )
            except QuotaExceeded:
                if import_id and self.catalog.get_import(import_id):
                    self.catalog.mark_import_failed(import_id)
                raise
            except Phase1Error:
                if import_id and self.catalog.get_import(import_id):
                    self.catalog.mark_import_failed(import_id)
                raise
            except Exception as exc:
                if import_id and self.catalog.get_import(import_id):
                    self.catalog.mark_import_failed(import_id)
                raise StorageError("ingest_failed", "import failed before publication") from exc
            finally:
                if previous_reader is not None:
                    previous_reader.close()
                if candidate_dir is not None and self.manager.current_id() != candidate_dir.name:
                    shutil.rmtree(candidate_dir, ignore_errors=True)
                shutil.rmtree(operation_dir, ignore_errors=True)
                self.manager.reclaim_unreferenced_generations()
                try:
                    self._ledger_snapshot = measure(self.data_root)
                except OSError:
                    self._ledger_snapshot = None

    def delete_import(self, import_id: str) -> DeleteResult:
        with self._writer_operation() as writer_epoch:
            current = self._current_reader()
            if current is None:
                raise Phase1Error("unknown_import", f"unknown import: {import_id}")
            try:
                visible_imports = list(current.manifest.get("imports", []))
                target = next(
                    (item for item in visible_imports if item["import_id"] == import_id),
                    None,
                )
                if target is None:
                    raise Phase1Error("unknown_import", f"unknown import: {import_id}")
                schemas = dict(current.schemas)
                remaining_imports = [
                    item for item in visible_imports if item["import_id"] != import_id
                ]
                import_descriptors = {
                    str(item["import_id"]): item
                    for item in remaining_imports
                }
                generation_id = new_id("gen")
                created_segment_ids: list[str] = []
                trusted_segment_ids: set[str] = set()
                builder: SegmentGenerationBuilder | None = None
                try:
                    if self._can_reuse_segments(current.manifest):
                        remaining_row_count = sum(
                            int(item["row_count"]) for item in remaining_imports
                        )
                        remaining_import_ids = {
                            str(item["import_id"]) for item in remaining_imports
                        }
                        physical_row_count = int(
                            current.manifest.get("physical_row_count", 0)
                        )
                        stale_row_count = max(
                            0,
                            physical_row_count - remaining_row_count,
                        )
                        removable_segment_ids = (
                            current.segment_ids_without_live_imports(
                                remaining_import_ids
                            )
                        )
                        compact = (
                            not remaining_imports
                            or bool(removable_segment_ids)
                            or (
                                physical_row_count > 0
                                and stale_row_count * 4 >= physical_row_count
                            )
                        )
                        if removable_segment_ids and (
                            not remaining_imports
                            or stale_row_count * 4 < physical_row_count
                        ):
                            # The deleted import occupies whole immutable
                            # segments. Drop only those segment references,
                            # instead of rebuilding every surviving row.
                            # This is the common "delete one uploaded base"
                            # case and immediately releases its payload/index
                            # once no old snapshot or cursor pins them.
                            segments = [
                                segment
                                for segment in current.manifest.get("segments", [])
                                if str(segment["segment_id"])
                                not in removable_segment_ids
                            ]
                            trusted_segment_ids.update(
                                str(segment["segment_id"])
                                for segment in segments
                            )
                        elif compact:
                            self._preflight_compaction(current.manifest)
                            sequence_by_import = {
                                item["import_id"]: int(item["sequence"])
                                for item in remaining_imports
                            }
                            remaining_records = (
                                (
                                    record,
                                    sequence_by_import[record["import_id"]],
                                )
                                for record in current.iter_records()
                                if record["import_id"] != import_id
                            )
                            segments = []
                            if remaining_imports:
                                segment = self._build_segment(
                                    schemas=schemas,
                                    records=remaining_records,
                                    imports=import_descriptors,
                                )
                                segments.append(segment)
                                created_segment_ids.append(
                                    str(segment["segment_id"])
                                )
                                trusted_segment_ids.add(str(segment["segment_id"]))
                        else:
                            segments = list(current.manifest.get("segments", []))
                    else:
                        sequence_by_import = {
                            item["import_id"]: int(item["sequence"])
                            for item in remaining_imports
                        }
                        segments = []
                        remaining_records = (
                            (
                                record,
                                sequence_by_import[record["import_id"]],
                            )
                            for record in current.iter_records()
                            if record["import_id"] != import_id
                        )
                        if remaining_imports:
                            segment = self._build_segment(
                                schemas=schemas,
                                records=remaining_records,
                                imports=import_descriptors,
                            )
                            segments.append(segment)
                            created_segment_ids.append(str(segment["segment_id"]))
                            trusted_segment_ids.add(str(segment["segment_id"]))
                    if self._can_reuse_segments(current.manifest):
                        trusted_segment_ids.update(
                            str(segment["segment_id"])
                            for segment in segments
                        )
                    builder = SegmentGenerationBuilder(
                        self.data_root,
                        generation_id=generation_id,
                        parent_generation_id=current.generation_id,
                        schemas=schemas,
                        imports=remaining_imports,
                        segments=segments,
                        tombstones=[
                            *current.manifest.get("tombstones", []),
                            import_id,
                        ],
                        storage_format=self.storage_format,
                        index_format=(
                            "compact-sidecar-v2"
                            if self.storage_format == "segments-v2"
                            else "sqlite-sidecar-v3"
                        ),
                        postings_format=(
                            None
                            if self.storage_format == "segments-v2"
                            else BINARY_LEXICON_FORMAT
                        ),
                    )
                    candidate_dir, manifest = builder.finish()
                except BaseException:
                    if builder is not None:
                        builder.abort()
                    for segment_id in created_segment_ids:
                        shutil.rmtree(
                            self.data_root / "segments" / segment_id,
                            ignore_errors=True,
                        )
                    raise
                validate_generation(
                    candidate_dir,
                    storage_root=self.data_root,
                    trusted_segment_ids=(
                        frozenset(trusted_segment_ids)
                        if self.storage_format == "segments-v2"
                        else frozenset()
                    ),
                )
                ledger = measure(self.data_root)
                assert_within(
                    ledger,
                    limit_bytes=self.quota_bytes,
                    reserve_bytes=self.reserve_bytes,
                )
                published = self.manager.publish(
                    candidate_dir,
                    manifest,
                    visible_import_ids=[item["import_id"] for item in remaining_imports],
                    deleted_import_id=import_id,
                    expected_parent_generation_id=current.generation_id,
                    writer_epoch=writer_epoch,
                )
                self._invalidate_reader_cache()
                self._record_published_manifest(manifest)
                return DeleteResult(import_id, int(target["row_count"]), published)
            finally:
                current.close()
                self.manager.reclaim_unreferenced_generations()
                try:
                    self._ledger_snapshot = measure(self.data_root)
                except OSError:
                    self._ledger_snapshot = None

    def _request_fingerprint(self, request: QueryRequest, import_id: str | None) -> str:
        return sha256_json(
            {
                "query": request.query,
                "mode": request.mode.value,
                "fields": list(request.fields),
                "limit": request.limit,
                "import_id": import_id,
            }
        )

    def _error_response(
        self,
        *,
        code: str,
        message: str,
        generation_id: str | None = None,
        availability: Availability = Availability.READY,
        plan: QueryPlan | None = None,
    ) -> SearchResponse:
        return SearchResponse(
            generation_id=generation_id,
            complete=False,
            availability=availability,
            error_code=code,
            error_message=message,
            plan=plan,
        )

    def _plan_evidence(self, plans: list[QueryPlan]) -> dict[str, Any]:
        redacted_plans: list[dict[str, Any]] = []
        for plan in plans:
            clauses: list[dict[str, Any]] = []
            for clause in plan.clauses:
                if isinstance(clause, TextClause):
                    clauses.append(
                        {
                            "type": "text_token",
                            "fields": list(clause.fields),
                            "term_count": len(clause.terms),
                        }
                    )
                elif isinstance(clause, ExactClause):
                    clauses.append(
                        {
                            "type": "typed_exact",
                            "profile": clause.profile,
                            "fields": list(clause.fields),
                        }
                    )
                elif isinstance(clause, PrefixClause):
                    clauses.append(
                        {
                            "type": "explicit_prefix",
                            "fields": list(clause.fields),
                            "prefix_length": len(clause.prefix),
                        }
                    )
                elif isinstance(clause, YearClause):
                    clauses.append(
                        {"type": "year_exact", "fields": list(clause.fields)}
                    )
                elif isinstance(clause, CityClause):
                    clauses.append(
                        {"type": "city_exact", "fields": list(clause.fields)}
                    )
            redacted_plans.append(
                {
                    "mode": plan.mode.value,
                    "fields": list(plan.fields),
                    "clauses": clauses,
                }
            )
        return {"schema_count": len(plans), "plans": redacted_plans}

    def _match_evidence(
        self,
        record: dict[str, Any],
        schema: SchemaDescriptor,
        plan: QueryPlan,
    ) -> dict[str, Any] | None:
        field_map = record.get("fields", {})
        matched_fields: set[str] = set()
        reasons: list[str] = []
        typed_exact = False
        text_exact = False
        explicit_prefix = False
        field_values: dict[str, FieldValue] = {}
        field_tokens: dict[str, frozenset[str]] = {}

        def value_for(name: str) -> FieldValue:
            cached = field_values.get(name)
            if cached is None:
                cached = FieldValue.from_json(
                    field_map.get(name, {"presence": "missing"})
                )
                field_values[name] = cached
            return cached

        def tokens_for(name: str, value: FieldValue) -> frozenset[str]:
            cached = field_tokens.get(name)
            if cached is None:
                cached = frozenset(tokenize_text(value.raw or ""))
                field_tokens[name] = cached
            return cached

        def add_reason(value: str) -> None:
            if value not in reasons:
                reasons.append(value)

        for clause in plan.clauses:
            if isinstance(clause, ExactClause):
                names = [
                    name
                    for name in clause.fields
                    if value_for(name).presence is Presence.VALUE
                    and value_for(name).raw is not None
                    and exact_key(clause.profile, value_for(name).raw) == clause.value
                ]
                if not names:
                    return None
                matched_fields.update(names)
                if clause.profile == "text":
                    text_exact = True
                else:
                    typed_exact = True
                add_reason(f"{clause.profile}_exact")
            elif isinstance(clause, YearClause):
                names = [
                    name
                    for name in clause.fields
                    if value_for(name).presence is Presence.VALUE
                    and exact_key("year", value_for(name).raw or "") == str(clause.year)
                ]
                if not names:
                    return None
                matched_fields.update(names)
                typed_exact = True
                add_reason("year_exact")
            elif isinstance(clause, CityClause):
                names: list[str] = []
                for name in clause.fields:
                    value = value_for(name)
                    if value.presence is not Presence.VALUE or value.raw is None:
                        continue
                    if exact_key("city", value.raw) == clause.canonical:
                        names.append(name)
                        continue
                    field = schema.view.resolve(name)
                    if any(
                        exact_key("city", alias) == clause.canonical
                        and exact_key("city", value.raw) == exact_key("city", alias)
                        for alias, _ in field.city_aliases
                    ):
                        names.append(name)
                if not names:
                    return None
                matched_fields.update(names)
                typed_exact = True
                add_reason("city_exact")
            elif isinstance(clause, TextClause):
                for term in clause.terms:
                    names = [
                        name
                        for name in clause.fields
                        if value_for(name).presence
                        in {Presence.VALUE, Presence.LITERAL_NULL}
                        and value_for(name).raw is not None
                        and term in tokens_for(name, value_for(name))
                    ]
                    if not names:
                        return None
                    matched_fields.update(names)
                add_reason("text_token")
            elif isinstance(clause, PrefixClause):
                names = [
                    name
                    for name in clause.fields
                    if value_for(name).presence is Presence.VALUE
                    and any(
                        token.startswith(clause.prefix)
                        for token in tokens_for(name, value_for(name))
                    )
                ]
                if not names:
                    return None
                matched_fields.update(names)
                explicit_prefix = True
                add_reason("prefix_token")

        return {
            "match_tier": (
                "typed_exact"
                if typed_exact
                else "text_exact"
                if text_exact
                else "explicit_prefix"
                if explicit_prefix
                else "token"
            ),
            "matched_fields": tuple(sorted(matched_fields)),
            "match_reasons": tuple(reasons),
        }

    def _record_matches(
        self,
        record: dict[str, Any],
        schema: SchemaDescriptor,
        plan: QueryPlan,
    ) -> bool:
        return self._match_evidence(record, schema, plan) is not None

    def search(
        self,
        request: QueryRequest,
        *,
        import_id: str | None = None,
    ) -> SearchResponse:
        runtime_state = self._runtime_snapshot()["state"]
        if runtime_state == "starting":
            return self._error_response(
                code="index_not_ready",
                message="storage startup validation is still in progress",
                availability=Availability.INDEX_NOT_READY,
            )
        if runtime_state == "repair_required":
            runtime_error = self._runtime_snapshot()["error"] or {
                "code": "repair_required",
                "message": "no validated generation is available",
            }
            return self._error_response(
                code="repair_required",
                message=str(
                    runtime_error.get(
                        "message",
                        "no validated generation is available",
                    )
                ),
                availability=Availability.REPAIR_REQUIRED,
            )
        if runtime_state == "search_unavailable":
            return self._error_response(
                code="search_unavailable",
                message="no generation has been published",
                availability=Availability.SEARCH_UNAVAILABLE,
            )
        if not self._serving_snapshot_matches():
            return self._error_response(
                code="repair_required",
                message="CURRENT changed outside this process; restart is required",
                availability=Availability.REPAIR_REQUIRED,
            )
        query_fingerprint = self._request_fingerprint(request, import_id)
        cursor_payload: dict[str, Any] | None = None
        try:
            if request.cursor:
                cursor_payload = self.cursor.decode(request.cursor)
                if cursor_payload["query_fingerprint"] != query_fingerprint:
                    return self._error_response(
                        code="cursor_mismatch",
                        message="cursor does not match query or limit",
                        generation_id=str(cursor_payload["generation_id"]),
                    )
                if int(cursor_payload["limit"]) != request.limit:
                    return self._error_response(
                        code="cursor_mismatch",
                        message="cursor does not match query or limit",
                        generation_id=str(cursor_payload["generation_id"]),
                    )
            selected_generation = (
                request.generation_id
                or (str(cursor_payload["generation_id"]) if cursor_payload else None)
            )
            if cursor_payload and request.generation_id and request.generation_id != cursor_payload["generation_id"]:
                return self._error_response(
                    code="cursor_mismatch",
                    message="cursor generation does not match request",
                    generation_id=request.generation_id,
                )
            if (
                cursor_payload is not None
                and selected_generation is not None
                and not self.manager.cursor_pin_active(
                    selected_generation,
                    request.cursor or "",
                )
            ):
                return self._error_response(
                    code="snapshot_expired",
                    message="cursor generation is no longer retained",
                    generation_id=selected_generation,
                )
            reader = self._open_reader(selected_generation)
        except Phase1Error as exc:
            availability = (
                Availability.REPAIR_REQUIRED
                if exc.code in {"repair_required", "invalid_manifest", "artifact_hash_mismatch"}
                else Availability.READY
            )
            return self._error_response(
                code=exc.code,
                message=exc.message,
                generation_id=selected_generation if "selected_generation" in locals() else None,
                availability=availability,
            )

        try:
            plan_entries: list[tuple[SchemaDescriptor, QueryPlan]] = []
            first_error: Phase1Error | None = None
            for schema in reader.live_schemas.values():
                try:
                    plan = QueryPlanner(schema.view).plan(request)
                except (Phase1Error, ContractError) as exc:
                    first_error = first_error or exc
                    continue
                plan_entries.append((schema, plan))
            if not plan_entries:
                if first_error is not None:
                    return self._error_response(
                        code=first_error.code,
                        message=first_error.message,
                        generation_id=reader.generation_id,
                    )
                return self._error_response(
                    code="no_search_terms",
                    message="query contains no searchable terms",
                    generation_id=reader.generation_id,
                )

            plan_evidence = self._plan_evidence(
                [plan for _, plan in plan_entries]
            )
            certified_total = reader.certified_candidate_count(
                plan_entries,
                import_id=import_id,
            )
            fast_path = certified_total is not None
            candidate_limit = (
                None
                if not fast_path or cursor_payload is not None
                else request.limit + 1
            )
            iterators = [
                reader.iter_candidate_metadata(
                    plan,
                    import_id=import_id,
                    schema_fp=schema.schema_fp,
                    max_rows=candidate_limit,
                    stream=fast_path,
                )
                for schema, plan in plan_entries
            ]
            heap: list[tuple[tuple[int, int, str], int, Any]] = []
            for index, iterator in enumerate(iterators):
                try:
                    row = next(iterator)
                except StopIteration:
                    continue
                key = (
                    int(row["sequence"]),
                    int(row["row_ordinal"]),
                    str(row["occurrence_id"]),
                )
                heapq.heappush(heap, (key, index, row))

            last_key = tuple(cursor_payload["last_key"]) if cursor_payload else None
            total = int(certified_total) if certified_total is not None else 0
            page_records: list[
                tuple[tuple[int, int, str], dict[str, Any], dict[str, Any]]
            ] = []
            seen_occurrences: set[str] = set()
            while heap:
                key, index, row = heapq.heappop(heap)
                iterator = iterators[index]
                try:
                    next_row = next(iterator)
                except StopIteration:
                    next_row = None
                if next_row is not None:
                    next_key = (
                        int(next_row["sequence"]),
                        int(next_row["row_ordinal"]),
                        str(next_row["occurrence_id"]),
                    )
                    heapq.heappush(heap, (next_key, index, next_row))

                schema, plan = plan_entries[index]
                occurrence_id = str(row["occurrence_id"])
                if row["schema_fp"] != schema.schema_fp or occurrence_id in seen_occurrences:
                    continue
                if fast_path and last_key is not None and key <= last_key:
                    continue
                row_keys = row.keys() if hasattr(row, "keys") else ()
                segment_id = (
                    str(row["segment_id"])
                    if "segment_id" in row_keys
                    else None
                )
                record = reader.read_at(
                    int(row["payload_offset"]),
                    segment_id=segment_id,
                )
                evidence = self._match_evidence(record, schema, plan)
                if evidence is None:
                    if fast_path:
                        raise IntegrityError(
                            "index_payload_mismatch",
                            "certified compact candidates failed canonical verification",
                        )
                    continue
                seen_occurrences.add(occurrence_id)
                if not fast_path:
                    total += 1
                if last_key is None or key > last_key:
                    if len(page_records) < request.limit + 1:
                        page_records.append((key, record, evidence))

            page = page_records[: request.limit]
            has_more = len(page_records) > request.limit
            next_cursor = None
            if has_more and page:
                expires_at = int(time.time()) + self.cursor.ttl_seconds
                next_cursor = self.cursor.encode(
                    generation_id=reader.generation_id,
                    query_fingerprint=query_fingerprint,
                    limit=request.limit,
                    last_key=page[-1][0],
                    expires_at=expires_at,
                )
                self.manager.pin_cursor(
                    reader.generation_id,
                    next_cursor,
                    expires_at,
                )
            results = []
            source_labels: dict[str, str] = {}
            for _, record, evidence in page:
                display_values = []
                result_schema = reader.schemas[record["schema_fp"]]
                for field in result_schema.view.fields:
                    name = field.name
                    encoded = record.get("fields", {}).get(name)
                    if encoded is None:
                        continue
                    value = FieldValue.from_json(encoded)
                    if value.display is not None:
                        display_values.append((name, value.display))
                record_import_id = str(record["import_id"])
                if record_import_id not in source_labels:
                    descriptor = self.catalog.get_import(record_import_id) or {}
                    source_labels[record_import_id] = str(
                        descriptor.get("source_label") or record_import_id
                    )
                results.append(
                    SearchResult(
                        occurrence_id=record["occurrence_id"],
                        canonical_record_id=record["canonical_record_id"],
                        import_id=record["import_id"],
                        row_ordinal=int(record["row_ordinal"]),
                        display_values=tuple(display_values),
                        match_tier=str(evidence["match_tier"]),
                        matched_fields=tuple(evidence["matched_fields"]),
                        match_reasons=tuple(evidence["match_reasons"]),
                        source_label=source_labels[record_import_id],
                    )
                )
            return SearchResponse(
                generation_id=reader.generation_id,
                results=tuple(results),
                next_cursor=next_cursor,
                has_more=has_more,
                total=total,
                count_mode=(
                    "certified_snapshot_count"
                    if certified_total is not None
                    else "scanned_exact_count"
                ),
                complete=True,
                availability=Availability.READY,
                plan=plan_entries[0][1],
                plan_evidence=plan_evidence,
            )
        except Phase1Error as exc:
            return self._error_response(
                code=exc.code,
                message=exc.message,
                generation_id=reader.generation_id,
                availability=Availability.REPAIR_REQUIRED,
            )

    def iter_current_records(self) -> Iterator[dict[str, Any]]:
        reader = self.manager.open()
        try:
            yield from reader.iter_records()
        finally:
            reader.close()

    def verify(self) -> dict[str, Any]:
        manifest = self.manager.verify_current()
        ledger = measure(self.data_root)
        assert_within(
            ledger,
            limit_bytes=self.quota_bytes,
            reserve_bytes=self.reserve_bytes,
        )
        return {
            "status": "PASS",
            "generation_id": manifest["generation_id"],
            "row_count": manifest["row_count"],
            "manifest": manifest,
            "ledger": ledger.to_json(),
        }

    def list_imports(self) -> list[dict[str, Any]]:
        """List imports from the catalog and the already trusted manifest.

        This is deliberately a control-plane read. It must not open a second
        GenerationReader on every page load, because the serving snapshot was
        already validated during startup or the last publication.
        """

        self._require_control_ready()
        runtime = self._runtime_snapshot()
        manifest = runtime["manifest"]
        visible: set[str] = set()
        metadata_by_import: dict[str, dict[str, Any]] = {}
        if manifest is not None:
            visible = {
                str(item["import_id"])
                for item in manifest.get("imports", [])
            }
            metadata_by_import = {
                str(item["import_id"]): item
                for item in manifest.get("imports", [])
            }
        imports: list[dict[str, Any]] = []
        for row in self.catalog.list_imports():
            metadata = metadata_by_import.get(str(row["import_id"]), {})
            imports.append(
                {
                    "import_id": row["import_id"],
                    "source_label": row["source_label"],
                    "source_digest": row["source_digest"],
                    "source_bytes": row["source_bytes"],
                    "schema_fp": row["schema_fp"],
                    "row_count": row["row_count"],
                    "rejected_count": row["rejected_count"],
                    "state": row["state"],
                    "generation_id": row["generation_id"],
                    "created_at": row["created_at"],
                    "visible": row["import_id"] in visible,
                    "source_format": metadata.get("source_format"),
                    "member_count": len(metadata.get("members", [])),
                }
            )
        return imports

    def stats(self) -> dict[str, Any]:
        readiness = self.readiness()
        if readiness["status"] in {"starting", "repair_required"}:
            return {
                **readiness,
                "data": None,
            }
        ledger = self._ledger_snapshot
        if ledger is None:
            ledger = measure(self.data_root)
            self._ledger_snapshot = ledger
        result = {
            **self.catalog.stats(),
            **readiness,
            "allocated_bytes": ledger.total_allocated_bytes,
            "allocated_byte_limit": self.quota_bytes,
            "ledger": ledger.to_json(),
        }
        return result
