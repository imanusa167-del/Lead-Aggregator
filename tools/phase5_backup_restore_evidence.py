from __future__ import annotations

import io
import json
import sys
import tempfile
import zipfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase0.contract import QueryRequest, SearchMode
from phase1.backup import BackupError, create_backup, restore_backup
from phase1.store import Phase1Store


def _populate(root: Path) -> Phase1Store:
    store = Phase1Store(root)
    store.ingest(
        io.BytesIO(
            b"email,name,city\n"
            b"one@example.test,Alpha,Moscow\n"
            b"two@example.test,Beta,Sochi\n"
        ),
        "first.csv",
    )
    store.ingest(
        io.BytesIO(
            b"email,name,city\n"
            b"three@example.test,Gamma,Kazan\n"
            b"four@example.test,Delta,Moscow\n"
        ),
        "second.csv",
    )
    return store


def collect() -> dict[str, Any]:
    checks = {
        "backup_manifest_complete": False,
        "clean_room_restore": False,
        "search_differential": False,
        "cursor_differential": False,
        "tamper_fails_closed": False,
        "nonempty_target_fails_closed": False,
    }
    observed: dict[str, Any] = {}
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        source_root = root / "source"
        source = _populate(source_root)
        request = QueryRequest(
            query="example.test",
            mode=SearchMode.TOKEN,
            fields=("email",),
            limit=2,
        )
        first_page = source.search(request)
        backup_path = root / "snapshots" / "store.lagb"
        backup_result = create_backup(source_root, backup_path)

        with zipfile.ZipFile(backup_path, "r") as archive:
            backup_manifest = json.loads(archive.read("backup-manifest.json"))
            names = set(archive.namelist())
        checks["backup_manifest_complete"] = (
            names == {"backup-manifest.json", *backup_manifest["files"]}
            and backup_manifest["format"] == "lead-aggregator-backup-v1"
            and "catalog/catalog.sqlite3" in backup_manifest["files"]
            and "catalog/cursor.key" in backup_manifest["files"]
            and any(name.startswith("generations/") for name in names)
            and any(name.startswith("segments/") for name in names)
        )

        restored_root = root / "restored"
        restore_result = restore_backup(backup_path, restored_root)
        restored = Phase1Store(restored_root)
        checks["clean_room_restore"] = (
            restored.verify()["manifest"] == source.verify()["manifest"]
            and restored.catalog.list_imports() == source.catalog.list_imports()
            and restore_result.current_generation_id == source.manager.current_id()
        )

        restored_first = restored.search(request)
        checks["search_differential"] = (
            restored_first.complete
            and restored_first.total == first_page.total
            and [
                item.occurrence_id for item in restored_first.results
            ]
            == [item.occurrence_id for item in first_page.results]
        )
        source_second = source.search(
            QueryRequest(
                query=request.query,
                mode=request.mode,
                fields=request.fields,
                limit=request.limit,
                cursor=first_page.next_cursor,
            )
        )
        restored_second = restored.search(
            QueryRequest(
                query=request.query,
                mode=request.mode,
                fields=request.fields,
                limit=request.limit,
                cursor=first_page.next_cursor,
            )
        )
        checks["cursor_differential"] = (
            first_page.next_cursor is not None
            and restored_second.complete
            and [
                item.occurrence_id for item in restored_second.results
            ]
            == [item.occurrence_id for item in source_second.results]
        )

        tampered_path = root / "tampered.lagb"
        with zipfile.ZipFile(backup_path, "r") as source_archive:
            with zipfile.ZipFile(
                tampered_path,
                "w",
                compression=zipfile.ZIP_STORED,
            ) as target_archive:
                for info in source_archive.infolist():
                    data = source_archive.read(info.filename)
                    if info.filename != "backup-manifest.json":
                        data += b"tamper"
                    target_archive.writestr(info, data)
        try:
            restore_backup(tampered_path, root / "tampered-restore")
        except BackupError as exc:
            checks["tamper_fails_closed"] = exc.code == "backup_hash_mismatch"

        nonempty_target = root / "nonempty"
        nonempty_target.mkdir()
        (nonempty_target / "marker").write_text("keep", encoding="utf-8")
        try:
            restore_backup(backup_path, nonempty_target)
        except BackupError as exc:
            checks["nonempty_target_fails_closed"] = (
                exc.code == "restore_target_not_empty"
                and (nonempty_target / "marker").read_text(encoding="utf-8") == "keep"
            )

        observed = {
            "backup_file_count": backup_result.file_count,
            "backup_byte_count": backup_result.byte_count,
            "restored_file_count": restore_result.file_count,
            "restored_byte_count": restore_result.byte_count,
            "generation_id": backup_result.current_generation_id,
        }
        restored.close()
        source.close()

    return {
        "phase": "5-backup-restore",
        "status": "PASS" if all(checks.values()) else "FAIL",
        "checks": checks,
        "observed": observed,
        "limitations": [
            "Native Windows power-loss, NTFS allocation, and capacity certificates remain open.",
            "Backup is a manifest-complete clean-room snapshot, not an incremental remote backup.",
        ],
    }


def main() -> int:
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--pretty", action="store_true")
    args = parser.parse_args()
    value = collect()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(
            value,
            ensure_ascii=False,
            sort_keys=True,
            indent=2 if args.pretty else None,
        )
        + "\n",
        encoding="utf-8",
    )
    print(json.dumps({"status": value["status"], "output": str(args.output)}))
    return 0 if value["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
