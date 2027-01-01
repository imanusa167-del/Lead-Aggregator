from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from phase1.benchmark import (
    BenchmarkConfig,
    parse_counts,
    parse_profiles,
    run_benchmark_ladder,
)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Run the Forge-9 Step 8 measurement-only benchmark ladder."
    )
    parser.add_argument("--output", required=True, type=Path)
    parser.add_argument("--counts", default="32,128,512")
    parser.add_argument("--profiles", default="repetitive,near_unique")
    parser.add_argument("--warm-iterations", type=int, default=8)
    parser.add_argument(
        "--storage-format",
        choices=("segments-v2",),
        default="segments-v2",
    )
    parser.add_argument("--project-root", type=Path)
    parser.add_argument("--pretty", action="store_true")
    args = parser.parse_args(argv)

    try:
        config = BenchmarkConfig(
            counts=parse_counts(args.counts),
            profiles=parse_profiles(args.profiles),
            warm_iterations=args.warm_iterations,
            storage_format=args.storage_format,
            project_root=args.project_root,
        )
        report = run_benchmark_ladder(config)
    except (ValueError, OSError) as exc:
        parser.error(str(exc))

    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(
        json.dumps(
            report,
            ensure_ascii=False,
            sort_keys=True,
            indent=2 if args.pretty else None,
        )
        + "\n",
        encoding="utf-8",
    )
    print(
        json.dumps(
            {
                "status": report["status"],
                "certificate": report["certificate"]["status"],
                "promotion": report["promotion"],
                "output": str(args.output),
            },
            ensure_ascii=False,
        )
    )
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    raise SystemExit(main())
