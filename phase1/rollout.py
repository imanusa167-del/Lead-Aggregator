from __future__ import annotations

import hashlib
import json
import os
import shutil
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Mapping

from phase0.contract import QueryRequest, SearchMode

from .backup import BackupResult, create_backup, restore_backup
from .errors import Phase1Error, QuotaExceeded, StorageError
from .ids import canonical_json
from .ledger import HARD_LIMIT_BYTES, assert_within, measure
from .lcr import LCRReader
from .schema_payload import (
    SCHEMA_PAYLOAD_FORMAT_ID,
    SchemaPayloadCodec,
    SchemaPayloadReader,
    schema_payload_differential_compare,
)


ROLLOUT_RECEIPT_FORMAT = "lead-aggregator-schema-rollout-v1"


def _sha256_file(path: Path) -> tuple[int, str]:
    digest = hashlib.sha256()
    length = 0
    with path.open("rb") as handle:
        while chunk := handle.read(1024 * 1024):
            length += len(chunk)
            digest.update(chunk)
    return length, digest.hexdigest()


def _manifest_hash(root: Path, generation_id: str) -> str:
    _, digest = _sha256_file(root / "generations" / generation_id / "manifest.json")
    return digest


def _safe_json_file(path: Path, value: Mapping[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.tmp")
    payload = (canonical_json(dict(value)) + "\n").encode("utf-8")
    try:
        with temporary.open("wb") as handle:
            handle.write(payload)
            handle.flush()
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


@dataclass(frozen=True, slots=True)
class RolloutPolicy:
    """Admission and retention policy for a non-serving successor canary."""

    quota_bytes: int | None = None
    reserve_bytes: int = 0
    candidate_reservation_bytes: int = 0
    backup_reservation_bytes: int = 0
    block_target: int = 1 << 20
    verify_restore: bool = True
    retain_candidate: bool = False
    retain_backup: bool = True

    def __post_init__(self) -> None:
        for name in (
            "reserve_bytes",
            "candidate_reservation_bytes",
            "backup_reservation_bytes",
            "block_target",
        ):
            value = getattr(self, name)
            if type(value) is not int or value < 0:
                raise ValueError(f"{name} must be a non-negative integer")
        if self.block_target <= 0:
            raise ValueError("block_target must be positive")
        if self.candidate_reservation_bytes <= 0:
            raise ValueError("candidate_reservation_bytes must be positive")
        if self.backup_reservation_bytes <= 0:
            raise ValueError("backup_reservation_bytes must be positive")
        if self.quota_bytes is not None and (
            type(self.quota_bytes) is not int or self.quota_bytes <= 0
        ):
            raise ValueError("quota_bytes must be positive")

    def to_json(self) -> dict[str, Any]:
        return {
            "quota_bytes": self.quota_bytes,
            "reserve_bytes": self.reserve_bytes,
            "candidate_reservation_bytes": self.candidate_reservation_bytes,
            "backup_reservation_bytes": self.backup_reservation_bytes,
            "block_target": self.block_target,
            "verify_restore": self.verify_restore,
            "retain_candidate": self.retain_candidate,
            "retain_backup": self.retain_backup,
        }


@dataclass(frozen=True, slots=True)
class RolloutArtifact:
    segment_id: str
    source_payload: str
    candidate_path: str
    row_count: int
    byte_length: int
    sha256: str
    differential: dict[str, Any]

    def to_json(self) -> dict[str, Any]:
        return {
            "segment_id": self.segment_id,
            "source_payload": self.source_payload,
            "candidate_path": self.candidate_path,
            "row_count": self.row_count,
            "byte_length": self.byte_length,
            "sha256": self.sha256,
            "differential": self.differential,
        }


@dataclass(frozen=True, slots=True)
class RolloutReceipt:
    status: str
    source_generation_id: str
    source_manifest_sha256: str
    candidate_format: str
    artifacts: tuple[RolloutArtifact, ...]
    backup: dict[str, Any]
    restore_verified: bool
    differential_verified: bool
    canary: dict[str, Any]
    before_ledger: dict[str, Any]
    high_water_allocated_bytes: int
    policy: dict[str, Any]
    promotion: str = "NO_GO"
    rollback: str = "AVAILABLE"

    def to_json(self) -> dict[str, Any]:
        return {
            "format": ROLLOUT_RECEIPT_FORMAT,
            "status": self.status,
            "source_generation_id": self.source_generation_id,
            "source_manifest_sha256": self.source_manifest_sha256,
            "candidate_format": self.candidate_format,
            "artifacts": [item.to_json() for item in self.artifacts],
            "backup": self.backup,
            "restore_verified": self.restore_verified,
            "differential_verified": self.differential_verified,
            "canary": self.canary,
            "before_ledger": self.before_ledger,
            "high_water_allocated_bytes": self.high_water_allocated_bytes,
            "policy": self.policy,
            "promotion": self.promotion,
            "rollback": self.rollback,
        }


def _payload_sources(
    source_root: Path,
    manifest: Mapping[str, Any],
) -> list[tuple[str, str, Path, int]]:
    """Return immutable canonical payload sources for both generation shapes."""

    if manifest.get("storage_format") in {"segments-v1", "segments-v2"}:
        result: list[tuple[str, str, Path, int]] = []
        for segment in manifest.get("segments", []):
            segment_id = str(segment["segment_id"])
            item = next(
                item
                for item in segment["files"]
                if str(item["path"]).endswith("/payload.lcr")
            )
            result.append(
                (
                    segment_id,
                    str(item["path"]),
                    source_root / str(item["path"]),
                    int(segment["row_count"]),
                )
            )
        return result
    return [
        (
            str(manifest["generation_id"]),
            "payload.lcr",
            source_root / "generations" / str(manifest["generation_id"]) / "payload.lcr",
            int(manifest["row_count"]),
        )
    ]


def _candidate_records(
    artifacts: Iterable[RolloutArtifact],
) -> set[str]:
    occurrences: set[str] = set()
    for artifact in artifacts:
        with SchemaPayloadReader(Path(artifact.candidate_path)) as reader:
            for _, record in reader.iter_records():
                occurrence = record.get("occurrence_id")
                if not isinstance(occurrence, str) or not occurrence:
                    raise StorageError(
                        "rollout_identity_invalid",
                        "candidate row has no valid occurrence identity",
                    )
                if occurrence in occurrences:
                    raise StorageError(
                        "rollout_identity_duplicate",
                        "candidate contains a duplicate occurrence identity",
                    )
                occurrences.add(occurrence)
    return occurrences


def _query_from_json(value: Mapping[str, Any]) -> QueryRequest:
    mode = SearchMode(str(value.get("mode", "auto")))
    fields_value = value.get("fields", ())
    if not isinstance(fields_value, (list, tuple)):
        raise StorageError("rollout_query_invalid", "canary query fields must be an array")
    return QueryRequest(
        query=str(value["query"]),
        mode=mode,
        fields=tuple(str(field) for field in fields_value),
        limit=min(500, max(1, int(value.get("limit", 50)))),
    )


def _run_canary_queries(
    store: Any,
    candidate_occurrences: set[str],
    queries: Iterable[Mapping[str, Any]],
) -> dict[str, Any]:
    checked = 0
    passed = 0
    result_digests: list[str] = []
    for raw_query in queries:
        request = _query_from_json(raw_query)
        response = store.search(request)
        if not response.complete:
            raise StorageError(
                "rollout_canary_unavailable",
                "serving query was not complete during rollout canary",
            )
        occurrence_ids = [item.occurrence_id for item in response.results]
        if len(occurrence_ids) != len(set(occurrence_ids)):
            raise StorageError(
                "rollout_canary_duplicate",
                "serving canary returned duplicate occurrence identities",
            )
        if not set(occurrence_ids).issubset(candidate_occurrences):
            raise StorageError(
                "rollout_canary_identity_mismatch",
                "serving canary returned an identity absent from the candidate",
            )
        result_bytes = canonical_json(
            {
                "query": request.query,
                "mode": request.mode.value,
                "occurrences": occurrence_ids,
                "total": response.total,
            }
        ).encode("utf-8")
        result_digests.append(hashlib.sha256(result_bytes).hexdigest())
        checked += 1
        passed += 1
    return {
        "queries_checked": checked,
        "queries_passed": passed,
        "identity_closure": True,
        "result_digests": result_digests,
    }


def _assert_source_unchanged(
    store: Any,
    source_generation_id: str,
    source_manifest_sha256: str,
) -> None:
    current_id = store.manager.current_id()
    if current_id != source_generation_id:
        raise Phase1Error(
            "rollout_generation_mismatch",
            "CURRENT changed while the rollout candidate was being built",
        )
    current_hash = _manifest_hash(store.data_root, source_generation_id)
    if current_hash != source_manifest_sha256:
        raise Phase1Error(
            "rollout_manifest_changed",
            "source generation manifest changed during rollout",
        )


def prepare_schema_payload_rollout(
    store: Any,
    *,
    candidate_root: str | Path,
    backup_path: str | Path,
    policy: RolloutPolicy,
    queries: Iterable[Mapping[str, Any]] = (),
    expected_generation_id: str | None = None,
) -> RolloutReceipt:
    """Run the complete canary while holding the writer migration barrier."""

    with store.migration_barrier():
        return _prepare_schema_payload_rollout_locked(
            store,
            candidate_root=candidate_root,
            backup_path=backup_path,
            policy=policy,
            queries=queries,
            expected_generation_id=expected_generation_id,
        )


def _prepare_schema_payload_rollout_locked(
    store: Any,
    *,
    candidate_root: str | Path,
    backup_path: str | Path,
    policy: RolloutPolicy,
    queries: Iterable[Mapping[str, Any]] = (),
    expected_generation_id: str | None = None,
) -> RolloutReceipt:
    """Build and verify a successor candidate without publishing it.

    This is deliberately the highest safe seam for Step 6: the immutable
    current generation is read, a backup is sealed, a schema-aware candidate
    is built outside the serving graph, and the operation ends in a canary
    receipt. There is no write to CURRENT and no in-place rewrite.
    """

    source_root = Path(store.data_root).resolve()
    candidate = Path(candidate_root).resolve()
    backup_target = Path(backup_path).resolve()
    try:
        candidate.relative_to(source_root)
    except ValueError:
        pass
    else:
        raise StorageError(
            "rollout_candidate_inside_source",
            "rollout candidate root must be outside the serving data root",
        )
    if (
        candidate == backup_target
        or candidate.is_relative_to(backup_target)
        or backup_target.is_relative_to(candidate)
    ):
        raise StorageError(
            "rollout_paths_overlap",
            "backup target and rollout candidate root must be disjoint",
        )
    queries = tuple(queries)
    if candidate.exists():
        if not candidate.is_dir() or any(candidate.iterdir()):
            raise StorageError(
                "rollout_candidate_not_empty",
                "rollout candidate root must be empty or absent",
            )
    if backup_target.exists():
        raise StorageError(
            "rollout_backup_exists",
            "rollout backup target already exists",
        )
    before = store.verify()
    source_generation_id = str(before["generation_id"])
    if expected_generation_id is not None and expected_generation_id != source_generation_id:
        raise Phase1Error(
            "rollout_generation_mismatch",
            "expected generation is not CURRENT",
        )
    source_manifest = before["manifest"]
    source_manifest_sha256 = _manifest_hash(source_root, source_generation_id)
    ledger = measure(source_root)
    limit = (
        int(policy.quota_bytes)
        if policy.quota_bytes is not None
        else int(store.quota_bytes)
    )
    projected_reservation = (
        policy.candidate_reservation_bytes
        + policy.backup_reservation_bytes
        + policy.reserve_bytes
        + int(store.reserve_bytes)
    )
    assert_within(
        ledger,
        limit_bytes=limit,
        projected_extra_bytes=projected_reservation,
    )
    if not queries:
        raise StorageError(
            "rollout_canary_missing",
            "at least one canary query is required",
        )
    if not policy.verify_restore:
        raise StorageError(
            "rollout_restore_required",
            "clean-room restore verification is required for CANARY_PASS",
        )

    candidate.mkdir(parents=True, exist_ok=False)
    artifacts: list[RolloutArtifact] = []
    backup_result: BackupResult | None = None
    try:
        backup_result = create_backup(
            source_root,
            backup_target,
            max_bytes=policy.backup_reservation_bytes,
            source_store=store,
            writer_locked=True,
            allocation_budget_bytes=policy.backup_reservation_bytes,
        )
        if backup_result.current_generation_id != source_generation_id:
            raise Phase1Error(
                "rollout_generation_mismatch",
                "backup captured a different CURRENT generation",
            )
        _assert_source_unchanged(
            store,
            source_generation_id,
            source_manifest_sha256,
        )

        schemas = source_manifest["schemas"]
        codec = SchemaPayloadCodec()
        for segment_id, source_path_text, source_payload, row_count in _payload_sources(
            source_root,
            source_manifest,
        ):
            target = candidate / f"{segment_id}.lcr4"
            with LCRReader(source_payload) as reader:
                codec.write_segment(
                    (record for _, _, record in reader.iter_records()),
                    path=target,
                    schema=schemas,
                    manifest=source_manifest,
                    block_target=policy.block_target,
                    max_output_bytes=policy.candidate_reservation_bytes,
                )
            differential = schema_payload_differential_compare(
                source_payload,
                target,
            )
            byte_length, sha256 = _sha256_file(target)
            with SchemaPayloadReader(target) as candidate_reader:
                report = candidate_reader.verify()
            if report["row_count"] != row_count:
                raise StorageError(
                    "rollout_row_count_mismatch",
                    f"candidate row count differs for {segment_id}",
                )
            artifacts.append(
                RolloutArtifact(
                    segment_id=segment_id,
                    source_payload=source_path_text,
                    candidate_path=str(target),
                    row_count=row_count,
                    byte_length=byte_length,
                    sha256=sha256,
                    differential=differential,
                )
            )
            candidate_allocated = measure(candidate).total_allocated_bytes
            backup_allocated = _allocated_path_bytes(backup_target)
            current_allocated = measure(source_root).total_allocated_bytes
            if (
                candidate_allocated > policy.candidate_reservation_bytes
                or backup_allocated > policy.backup_reservation_bytes
                or (
                    current_allocated
                    + candidate_allocated
                    + backup_allocated
                    + policy.reserve_bytes
                    + int(store.reserve_bytes)
                    > limit
                )
            ):
                raise QuotaExceeded(
                    "quota_exceeded",
                    "rollout candidate exceeded its reserved high-water budget",
                )

        _assert_source_unchanged(
            store,
            source_generation_id,
            source_manifest_sha256,
        )
        candidate_occurrences = _candidate_records(artifacts)
        canary = _run_canary_queries(store, candidate_occurrences, queries)
        restore_verified = False
        if policy.verify_restore:
            with tempfile.TemporaryDirectory(prefix="lead-aggregator-rollout-restore-") as temp:
                restored_root = Path(temp) / "restored"
                restored = None
                try:
                    from .store import Phase1Store

                    restore_backup(backup_target, restored_root)
                    restored = Phase1Store(
                        restored_root,
                        quota_bytes=limit,
                        storage_format=str(
                            source_manifest.get("storage_format", "segments-v1")
                        ),
                    )
                    restored_manifest = restored.verify()["manifest"]
                    restore_verified = restored_manifest == source_manifest
                finally:
                    if restored is not None:
                        restored.close()
            if not restore_verified:
                raise StorageError(
                    "rollout_restore_mismatch",
                    "rollback backup did not restore the source generation exactly",
                )

        _assert_source_unchanged(
            store,
            source_generation_id,
            source_manifest_sha256,
        )
        after = measure(source_root)
        candidate_allocated = measure(candidate).total_allocated_bytes
        backup_allocated = _allocated_path_bytes(backup_target)
        high_water = (
            max(ledger.total_allocated_bytes, after.total_allocated_bytes)
            + candidate_allocated
            + backup_allocated
        )
        reserved_high_water = (
            max(ledger.total_allocated_bytes, after.total_allocated_bytes)
            + policy.candidate_reservation_bytes
            + policy.backup_reservation_bytes
            + policy.reserve_bytes
            + int(store.reserve_bytes)
        )
        high_water = max(high_water, reserved_high_water)
        if high_water > limit:
            raise QuotaExceeded(
                "quota_exceeded",
                f"rollout high-water {high_water} exceeds limit {limit}",
            )
        receipt = RolloutReceipt(
            status="CANARY_PASS",
            source_generation_id=source_generation_id,
            source_manifest_sha256=source_manifest_sha256,
            candidate_format=SCHEMA_PAYLOAD_FORMAT_ID,
            artifacts=tuple(artifacts),
            backup=backup_result.to_json(),
            restore_verified=restore_verified,
            differential_verified=all(
                item.differential.get("status") == "PASS"
                for item in artifacts
            ),
            canary=canary,
            before_ledger=ledger.to_json(),
            high_water_allocated_bytes=high_water,
            policy=policy.to_json(),
            rollback=(
                "AVAILABLE"
                if policy.retain_backup
                else "UNAVAILABLE"
            ),
        )
        if not policy.retain_candidate:
            shutil.rmtree(candidate, ignore_errors=True)
        if not policy.retain_backup:
            backup_target.unlink(missing_ok=True)
        return receipt
    except BaseException:
        if not policy.retain_candidate:
            shutil.rmtree(candidate, ignore_errors=True)
        if not policy.retain_backup:
            backup_target.unlink(missing_ok=True)
        raise


def _allocated_path_bytes(path: Path) -> int:
    if not path.exists():
        return 0
    stat_result = path.stat()
    blocks = getattr(stat_result, "st_blocks", 0)
    if blocks:
        return int(blocks) * 512
    if os.name == "nt":
        cluster = 4096
        return (
            (int(stat_result.st_size) + cluster - 1)
            // cluster
        ) * cluster
    return int(stat_result.st_size)


def promote_schema_payload_rollout(store: Any, receipt: RolloutReceipt) -> None:
    """Reject promotion until a serving adapter and all Forge gates exist."""

    if receipt.status != "CANARY_PASS":
        raise StorageError(
            "rollout_not_ready",
            "only a passing canary may be considered for promotion",
        )
    raise StorageError(
        "rollout_promotion_disabled",
        "schema-aware payload has no serving adapter; CURRENT remains on LCR2",
    )
