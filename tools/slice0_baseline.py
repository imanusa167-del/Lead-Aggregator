from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase0.baseline import BaselineRunner, write_evidence


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the read-only Slice 0 baseline evidence gate."
    )
    parser.add_argument("--fixture-dir", required=True, type=Path)
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument(
        "--data-root",
        type=Path,
        help="Optional existing data root. It is measured filesystem-only and never opened.",
    )
    parser.add_argument("--project-root", type=Path)
    parser.add_argument("--sample-rows", type=int, default=64)
    parser.add_argument("--warm-iterations", type=int, default=2)
    parser.add_argument("--pretty", action="store_true")
    args = parser.parse_args(argv)
    if args.data_root is not None:
        try:
            args.output.resolve().relative_to(args.data_root.resolve())
        except ValueError:
            pass
        else:
            parser.error("--output must not be inside --data-root")

    report = BaselineRunner(
        args.fixture_dir,
        project_root=args.project_root,
        sample_rows=args.sample_rows,
        warm_iterations=args.warm_iterations,
    ).run(existing_data_root=args.data_root)
    digest = write_evidence(report, args.output, pretty=args.pretty)
    print(
        json.dumps(
            {
                "status": report["status"],
                "certificate": report["certificate"]["status"],
                "output": str(args.output),
                "sha256": digest,
            },
            ensure_ascii=False,
        )
    )
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())

