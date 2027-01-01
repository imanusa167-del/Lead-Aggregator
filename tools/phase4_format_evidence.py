from __future__ import annotations

import argparse
import gzip
import io
import json
import sqlite3
import sys
import tarfile
import tempfile
import zipfile
from pathlib import Path
from typing import Any

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase0.contract import Presence
from phase1.errors import IngestError
from phase1.store import Phase1Store


def _zip_source() -> bytes:
    output = io.BytesIO()
    with zipfile.ZipFile(output, "w") as archive:
        archive.writestr("one.csv", "email,name\none@example.test,One\n")
        archive.writestr(
            "nested/two.jsonl",
            '{"email":"two@example.test","name":"Two"}\n',
        )
    return output.getvalue()


def _tar_source() -> bytes:
    output = io.BytesIO()
    with tarfile.open(fileobj=output, mode="w") as archive:
        payload = b"email,name\nthree@example.test,Three\n"
        info = tarfile.TarInfo("three.csv")
        info.size = len(payload)
        archive.addfile(info, io.BytesIO(payload))
    return output.getvalue()


def _sqlite_source(root: Path) -> Path:
    path = root / "evidence.sqlite"
    connection = sqlite3.connect(path)
    connection.executescript(
        """
        CREATE TABLE first(email TEXT, city TEXT);
        INSERT INTO first VALUES ('four@example.test', 'Moscow');
        CREATE TABLE second(email TEXT, name TEXT);
        INSERT INTO second VALUES ('five@example.test', 'Five');
        """
    )
    connection.commit()
    connection.close()
    return path


def collect() -> dict[str, Any]:
    checks = {
        "json_union_and_presence": False,
        "jsonl_streaming": False,
        "sqlite_read_only_members": False,
        "zip_member_provenance": False,
        "tar_member_routing": False,
        "gzip_member_routing": False,
        "unsafe_archive_rejected": False,
        "manifest_member_registry": False,
    }
    observed: dict[str, Any] = {}
    with tempfile.TemporaryDirectory() as temporary:
        root = Path(temporary)
        store = Phase1Store(root / "data")
        json_source = json.dumps(
            [
                {"email": "one@example.test", "city": None},
                {"email": "two@example.test", "name": "Two"},
            ],
            ensure_ascii=False,
        ).encode("utf-8")
        store.ingest(io.BytesIO(json_source), "leads.json")
        records = list(store.iter_current_records())
        checks["json_union_and_presence"] = (
            records[0]["fields"]["city"]["presence"] == Presence.NULL.value
            and records[1]["fields"]["city"]["presence"] == Presence.MISSING.value
        )
        store.ingest(
            io.BytesIO(
                b'{"email":"jsonl@example.test","note":"\\\\N"}\n'
            ),
            "leads.jsonl",
        )
        jsonl_record = list(store.iter_current_records())[-1]
        checks["jsonl_streaming"] = jsonl_record["fields"]["note"]["raw"] == r"\N"

        database = _sqlite_source(root)
        with database.open("rb") as handle:
            store.ingest(handle, database.name)
        manifest = store.verify()["manifest"]
        sqlite_members = [
            member
            for item in manifest["imports"]
            if item.get("source_format") == "sqlite"
            for member in item["members"]
        ]
        checks["sqlite_read_only_members"] = (
            {member["logical_path"] for member in sqlite_members}
            == {"first", "second"}
            and {member["format"] for member in sqlite_members} == {"sqlite-table"}
        )

        store.ingest(io.BytesIO(_zip_source()), "bundle.zip")
        manifest = store.verify()["manifest"]
        zip_import = manifest["imports"][-1]
        zip_records = [
            record
            for record in store.iter_current_records()
            if record["import_id"] == zip_import["import_id"]
        ]
        checks["zip_member_provenance"] = (
            len(zip_import["members"]) == 2
            and len({record["provenance"]["source_member_id"] for record in zip_records}) == 2
        )

        store.ingest(io.BytesIO(_tar_source()), "bundle.tar")
        tar_import = store.verify()["manifest"]["imports"][-1]
        checks["tar_member_routing"] = (
            tar_import["members"][0]["logical_path"] == "three.csv"
            and tar_import["members"][0]["container"] == "tar"
        )

        store.ingest(
            io.BytesIO(gzip.compress(b"email\nsix@example.test\n")),
            "bundle.csv.gz",
        )
        gzip_import = store.verify()["manifest"]["imports"][-1]
        checks["gzip_member_routing"] = (
            gzip_import["members"][0]["format"] == "csv"
            and gzip_import["members"][0]["container"] == "gzip"
        )

        unsafe_store = Phase1Store(root / "unsafe-data")
        unsafe = io.BytesIO()
        with zipfile.ZipFile(unsafe, "w") as archive:
            archive.writestr("../escape.csv", "email\nbad@example.test\n")
        try:
            unsafe_store.ingest(io.BytesIO(unsafe.getvalue()), "unsafe.zip")
        except IngestError as exc:
            checks["unsafe_archive_rejected"] = exc.code == "unsafe_archive_member"

        final_manifest = store.verify()["manifest"]
        checks["manifest_member_registry"] = all(
            item.get("members")
            and item.get("source_format")
            and item.get("parser_profile")
            for item in final_manifest["imports"]
        )
        observed = {
            "import_count": len(final_manifest["imports"]),
            "formats": [
                item.get("source_format")
                for item in final_manifest["imports"]
            ],
            "member_counts": [
                len(item.get("members", []))
                for item in final_manifest["imports"]
            ],
        }

    return {
        "phase": "4-format-router",
        "status": "PASS" if all(checks.values()) else "FAIL",
        "checks": checks,
        "observed": observed,
        "limitations": [
            "ODS and unrecognized binary formats remain outside this adapter slice.",
            "Backup/restore, capacity, native Windows durability, and power-loss evidence remain open.",
        ],
    }


def main() -> int:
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
