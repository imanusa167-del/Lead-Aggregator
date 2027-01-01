from __future__ import annotations

import argparse
import io
import json
import sys
import tempfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase1.errors import QuotaExceeded, StorageError
from phase1.rollout import (
    SCHEMA_PAYLOAD_FORMAT_ID,
    RolloutPolicy,
    prepare_schema_payload_rollout,
    promote_schema_payload_rollout,
)
from phase1.store import Phase1Store


def collect() -> dict[str, Any]:
    checks: dict[str, bool] = {
        "successor_canary": False,
        "old_current_unchanged": False,
        "lcr2_lcr4_differential": False,
        "backup_restore_verified": False,
        "canary_identity_closure": False,
        "quota_reservation_gate": False,
        "promotion_fails_closed": False,
        "failed_canary_cleanup": False,
    }
    observed: dict[str, Any] = {}
    with tempfile.TemporaryDirectory(prefix="lead-aggregator-phase6-") as temporary:
        root = Path(temporary)
        store_root = root / "store"
        candidate_root = root / "candidate"
        backup_path = root / "backup.lagb"
        with Phase1Store(store_root, storage_format="segments-v2") as store:
            imported = store.ingest(
                io.BytesIO(
                    (
                        "name,email,city\n"
                        "Иван,ivan@example.test,Москва\n"
                        "Алекс,alex@example.test,Сочи\n"
                        "Мария,maria@example.test,Казань\n"
                    ).encode("utf-8")
                ),
                "canary.csv",
            )
            before = store.verify()
            receipt = prepare_schema_payload_rollout(
                store,
                candidate_root=candidate_root,
                backup_path=backup_path,
                policy=RolloutPolicy(
                    verify_restore=True,
                    retain_candidate=True,
                    retain_backup=True,
                    candidate_reservation_bytes=4_000_000,
                    backup_reservation_bytes=4_000_000,
                ),
                queries=(
                    {
                        "query": "ivan@example.test",
                        "mode": "exact",
                        "fields": ["email"],
                    },
                    {
                        "query": "ал*",
                        "mode": "prefix",
                        "fields": ["name"],
                    },
                    {
                        "query": "Иван",
                        "mode": "token",
                        "fields": ["name"],
                    },
                ),
            )
            checks["successor_canary"] = (
                receipt.status == "CANARY_PASS"
                and receipt.candidate_format == SCHEMA_PAYLOAD_FORMAT_ID
                and len(receipt.artifacts) > 0
            )
            checks["old_current_unchanged"] = (
                store.manager.current_id() == before["generation_id"]
                and store.verify()["manifest"] == before["manifest"]
            )
            checks["lcr2_lcr4_differential"] = receipt.differential_verified
            checks["backup_restore_verified"] = receipt.restore_verified
            checks["canary_identity_closure"] = (
                receipt.canary["queries_checked"] == 3
                and receipt.canary["queries_passed"] == 3
                and receipt.canary["identity_closure"]
            )
            try:
                promote_schema_payload_rollout(store, receipt)
            except StorageError as exc:
                checks["promotion_fails_closed"] = (
                    exc.code == "rollout_promotion_disabled"
                )

            current_allocated = before["ledger"]["total_allocated_bytes"]
            try:
                prepare_schema_payload_rollout(
                    store,
                    candidate_root=root / "quota-candidate",
                    backup_path=root / "quota-backup.lagb",
                    policy=RolloutPolicy(
                        quota_bytes=current_allocated,
                        verify_restore=False,
                        candidate_reservation_bytes=1,
                        backup_reservation_bytes=1,
                    ),
                )
            except QuotaExceeded:
                checks["quota_reservation_gate"] = True

            try:
                prepare_schema_payload_rollout(
                    store,
                    candidate_root=root / "failed-candidate",
                    backup_path=root / "failed-backup.lagb",
                    policy=RolloutPolicy(
                        verify_restore=True,
                        retain_candidate=False,
                        retain_backup=False,
                        candidate_reservation_bytes=4_000_000,
                        backup_reservation_bytes=4_000_000,
                    ),
                    queries=(
                        {
                            "query": "disabled",
                            "mode": "approximate",
                            "fields": [],
                        },
                    ),
                )
            except StorageError as exc:
                checks["failed_canary_cleanup"] = (
                    exc.code == "rollout_canary_unavailable"
                    and not (root / "failed-candidate").exists()
                    and not (root / "failed-backup.lagb").exists()
                )
            observed = {
                "rows": imported.records_count,
                "source_generation_id": receipt.source_generation_id,
                "source_manifest_sha256": receipt.source_manifest_sha256,
                "candidate_artifacts": len(receipt.artifacts),
                "backup_bytes": receipt.backup["byte_count"],
                "high_water_allocated_bytes": receipt.high_water_allocated_bytes,
                "quota_bytes": store.quota_bytes,
                "canary": receipt.canary,
            }
    return {
        "schema_version": "slice5-migration-rollout-1",
        "phase": "slice5-migration-rollout",
        "status": "PASS" if all(checks.values()) else "FAIL",
        "checks": checks,
        "observed": observed,
        "serving_format": "LCR2_CURRENT_UNCHANGED",
        "candidate_format": SCHEMA_PAYLOAD_FORMAT_ID,
        "promotion": "NO_GO",
        "certificate": "UNISSUED",
        "limitations": [
            "The rollout creates a successor canary and backup but never publishes LCR4 to CURRENT.",
            "The canary verifies canonical row differential equality and serving identity closure; it is not a production latency or capacity certificate.",
            "Native Windows allocation/directory durability, R-RED, power-loss and final promotion gates remain open.",
        ],
    }


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", required=True)
    parser.add_argument("--pretty", action="store_true")
    args = parser.parse_args()
    value = collect()
    output = Path(args.output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(
        json.dumps(
            value,
            ensure_ascii=False,
            indent=2 if args.pretty else None,
            sort_keys=True,
        )
        + "\n",
        encoding="utf-8",
    )
    print(json.dumps({"status": value["status"], "output": str(output)}))
    return 0 if value["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
