from __future__ import annotations

import argparse
import io
import json
import os
import sys
from pathlib import Path

from phase0.contract import QueryRequest, SearchMode

from .backup import create_backup, restore_backup
from .errors import Phase1Error
from .store import Phase1Store
from .storage_location import resolve_data_root


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Lead Aggregator Phase 1")
    parser.add_argument(
        "--data-root",
        default=None,
        help="mutable data root; defaults to %LOCALAPPDATA%/LeadAggregator/data on Windows",
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("init")
    subparsers.add_parser("verify")
    subparsers.add_parser("stats")
    backup = subparsers.add_parser("backup")
    backup.add_argument("path", type=Path)
    restore = subparsers.add_parser("restore")
    restore.add_argument("path", type=Path)
    search = subparsers.add_parser("search")
    search.add_argument("query")
    search.add_argument("--mode", choices=[item.value for item in SearchMode], default="auto")
    search.add_argument("--field", action="append", default=[])
    search.add_argument("--limit", type=int, default=50)
    search.add_argument("--cursor")
    search.add_argument("--import-id")
    upload = subparsers.add_parser("ingest")
    upload.add_argument("path", type=Path)
    upload.add_argument("--encoding")
    upload.add_argument("--delimiter")
    delete = subparsers.add_parser("delete-import")
    delete.add_argument("import_id")
    return parser


def default_data_root() -> Path:
    import os

    if os.name == "nt":
        base = Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData/Local"))
        return base / "LeadAggregator" / "data"
    return Path.home() / ".local" / "share" / "lead-aggregator"


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    data_root, _ = resolve_data_root(args.data_root)
    try:
        if args.command == "backup":
            result = create_backup(data_root, args.path)
            print(json.dumps(result.to_json(), ensure_ascii=False, sort_keys=True))
            return 0
        if args.command == "restore":
            result = restore_backup(args.path, data_root)
            print(json.dumps(result.to_json(), ensure_ascii=False, sort_keys=True))
            return 0
        store = Phase1Store(
            data_root,
            storage_format=os.environ.get(
                "LEAD_AGGREGATOR_STORAGE_FORMAT",
                "segments-v2",
            ),
        )
        if args.command == "init":
            print(json.dumps(store.readiness(), ensure_ascii=False))
            return 0
        if args.command == "verify":
            print(json.dumps(store.verify(), ensure_ascii=False, sort_keys=True))
            return 0
        if args.command == "stats":
            print(json.dumps(store.stats(), ensure_ascii=False, sort_keys=True))
            return 0
        if args.command == "ingest":
            with args.path.open("rb") as handle:
                result = store.ingest(
                    handle,
                    args.path.name,
                    encoding=args.encoding,
                    delimiter=args.delimiter,
                )
            print(json.dumps(result.to_json(), ensure_ascii=False, sort_keys=True))
            return 0
        if args.command == "delete-import":
            result = store.delete_import(args.import_id)
            print(json.dumps(result.to_json(), ensure_ascii=False, sort_keys=True))
            return 0
        if args.command == "search":
            response = store.search(
                QueryRequest(
                    query=args.query,
                    mode=SearchMode(args.mode),
                    fields=tuple(args.field),
                    limit=args.limit,
                    cursor=args.cursor,
                ),
                import_id=args.import_id,
            )
            print(json.dumps(response.to_json(), ensure_ascii=False, sort_keys=True))
            return 0 if response.complete else 2
    except (Phase1Error, OSError, ValueError) as exc:
        print(
            json.dumps(
                {"status": "error", "error": {"code": getattr(exc, "code", "cli_error"), "message": str(exc)}},
                ensure_ascii=False,
            ),
            file=sys.stderr,
        )
        return 2
    return 2


if __name__ == "__main__":
    raise SystemExit(main())
