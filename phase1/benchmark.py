from __future__ import annotations

import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable

from phase0.baseline import (
    HARD_LIMIT_BYTES,
    run_production_profile,
    runtime_metadata,
)
from phase0.evidence import oracle_is_independent


BENCHMARK_SCHEMA_VERSION = "step8-benchmark-ladder-1"
DEFAULT_COUNTS = (32, 128, 512)
DEFAULT_PROFILES = ("repetitive", "near_unique")
DEFAULT_WARM_ITERATIONS = 8
SUPPORTED_PROFILES = frozenset(DEFAULT_PROFILES)


@dataclass(frozen=True, slots=True)
class BenchmarkConfig:
    counts: tuple[int, ...] = DEFAULT_COUNTS
    profiles: tuple[str, ...] = DEFAULT_PROFILES
    warm_iterations: int = DEFAULT_WARM_ITERATIONS
    storage_format: str = "segments-v2"
    project_root: str | Path | None = None

    def validate(self) -> None:
        if not self.counts or any(
            not isinstance(value, int)
            or isinstance(value, bool)
            or value <= 0
            for value in self.counts
        ):
            raise ValueError("benchmark counts must contain positive integers")
        if tuple(sorted(set(self.counts))) != self.counts:
            raise ValueError("benchmark counts must be strictly increasing")
        if not self.profiles or any(
            str(value) not in SUPPORTED_PROFILES for value in self.profiles
        ):
            raise ValueError(
                "benchmark profiles must be selected from "
                + ", ".join(sorted(SUPPORTED_PROFILES))
            )
        if len(set(self.profiles)) != len(self.profiles):
            raise ValueError("benchmark profiles must not be duplicated")
        if (
            not isinstance(self.warm_iterations, int)
            or isinstance(self.warm_iterations, bool)
            or self.warm_iterations < 2
        ):
            raise ValueError("benchmark warm_iterations must be at least 2")
        if self.storage_format != "segments-v2":
            raise ValueError("Step 8 benchmark requires compact segments-v2")


def _percentile(values: Iterable[int], percentile: float) -> int | None:
    ordered = sorted(int(value) for value in values)
    if not ordered:
        return None
    if not 0.0 <= percentile <= 100.0:
        raise ValueError("percentile must be between 0 and 100")
    index = max(
        0,
        min(
            len(ordered) - 1,
            math.ceil((percentile / 100.0) * len(ordered)) - 1,
        ),
    )
    return ordered[index]


def _latency_summary(result: dict[str, Any]) -> dict[str, Any]:
    cases: list[dict[str, Any]] = []
    for trace in result.get("query_trace", {}).get("traces", ()):
        production = trace.get("production", {})
        warm = [int(value) for value in production.get("warm_ns", ())]
        cases.append(
            {
                "id": str(trace.get("id", "")),
                "mode": str(trace.get("mode", "")),
                "cold_ns": int(production.get("cold_ns", 0)),
                "warm_samples": len(warm),
                "warm_ns": {
                    "p50": _percentile(warm, 50.0),
                    "p95": _percentile(warm, 95.0),
                    "p99": _percentile(warm, 99.0),
                    "min": min(warm) if warm else None,
                    "max": max(warm) if warm else None,
                },
            }
        )
    all_warm = [
        int(value)
        for case in result.get("query_trace", {}).get("traces", ())
        for value in case.get("production", {}).get("warm_ns", ())
    ]
    cold = [
        int(case.get("production", {}).get("cold_ns", 0))
        for case in result.get("query_trace", {}).get("traces", ())
    ]
    return {
        "query_cases": len(cases),
        "warm_samples_total": len(all_warm),
        "first_call_ns": {
            "p50": _percentile(cold, 50.0),
            "p95": _percentile(cold, 95.0),
            "p99": _percentile(cold, 99.0),
        },
        "warm_ns": {
            "p50": _percentile(all_warm, 50.0),
            "p95": _percentile(all_warm, 95.0),
            "p99": _percentile(all_warm, 99.0),
        },
        "cases": cases,
    }


def _measurement_summary(result: dict[str, Any]) -> dict[str, Any]:
    ledger = result.get("final_serving_ledger", {})
    high_water = result.get("high_water", {})
    rows = int(result.get("row_count", 0))
    allocated = int(ledger.get("total_allocated_bytes", 0))
    operational_high_water = int(
        high_water.get("operational_high_water_bytes", allocated)
    )
    return {
        "profile": str(result.get("profile", "")),
        "storage_format": str(result.get("storage_format", "")),
        "rows": rows,
        "source_bytes": int(result.get("source_bytes", 0)),
        "source_sha256": result.get("source_sha256"),
        "serving_allocated_bytes": allocated,
        "operational_high_water_bytes": operational_high_water,
        "serving_allocated_bytes_per_row": (
            allocated / rows if rows else None
        ),
        "operational_high_water_bytes_per_row": (
            operational_high_water / rows if rows else None
        ),
        "allocation_modes": list(ledger.get("allocation_modes", ())),
        "measurement_complete": bool(
            ledger.get("measurement_complete", False)
        ),
        "high_water_measurement_complete": bool(
            high_water.get(
                "stable_measurement_complete",
                high_water.get("measurement_complete", False),
            )
        ),
        "all_samples_complete": bool(
            high_water.get("measurement_complete", False)
        ),
        "ledger_by_category": dict(ledger.get("by_category", {})),
        "latency": _latency_summary(result),
        "checks": dict(result.get("checks", {})),
    }


def run_benchmark_ladder(config: BenchmarkConfig | None = None) -> dict[str, Any]:
    selected = config or BenchmarkConfig()
    selected.validate()
    measurements: list[dict[str, Any]] = []
    failures: list[dict[str, Any]] = []

    for count in selected.counts:
        for profile in selected.profiles:
            try:
                raw = run_production_profile(
                    profile,
                    count=int(count),
                    warm_iterations=int(selected.warm_iterations),
                    storage_format=selected.storage_format,
                    query_limit=min(int(count) + 1, 500),
                )
                measurement = _measurement_summary(raw)
                measurement["raw_operations"] = dict(raw.get("operations", {}))
                if raw.get("status") != "PASS":
                    failures.append(
                        {
                            "profile": profile,
                            "rows": int(count),
                            "reason": "profile evidence failed",
                            "checks": raw.get("checks", {}),
                        }
                    )
                measurements.append(measurement)
            except Exception as exc:
                failures.append(
                    {
                        "profile": profile,
                        "rows": int(count),
                        "reason": "profile execution raised",
                        "error_type": type(exc).__name__,
                        "error": str(exc),
                    }
                )

    expected_measurements = len(selected.counts) * len(selected.profiles)
    all_rows = [item["rows"] for item in measurements]
    all_high_water = [
        int(item["operational_high_water_bytes"])
        for item in measurements
    ]
    checks = {
        "measurement_count": len(measurements) == expected_measurements,
        "profile_evidence": not failures,
        "query_parity": all(
            bool(item["checks"].get("query_parity", False))
            for item in measurements
        ),
        "oracle_independent": oracle_is_independent(),
        "ledger_complete": all(
            item["measurement_complete"] for item in measurements
        ),
        "high_water_complete": all(
            item["high_water_measurement_complete"]
            for item in measurements
        ),
        "within_hard_boundary": all(
            value < HARD_LIMIT_BYTES for value in all_high_water
        ),
        "row_ladder_matches": len(all_rows) == expected_measurements
        and all(
            all_rows.count(int(value)) == len(selected.profiles)
            for value in selected.counts
        ),
        "compact_serving_profile": (
            selected.storage_format == "segments-v2"
            and all(
                item["storage_format"] == "segments-v2"
                for item in measurements
            )
        ),
    }
    status = "PASS" if all(checks.values()) else "FAIL"
    return {
        "schema_version": BENCHMARK_SCHEMA_VERSION,
        "phase": "step8-benchmark-ladder",
        "status": status,
        "checks": checks,
        "failures": failures,
        "config": {
            "counts": list(selected.counts),
            "profiles": list(selected.profiles),
            "warm_iterations": int(selected.warm_iterations),
            "storage_format": selected.storage_format,
        },
        "runtime": runtime_metadata(selected.project_root or Path.cwd()),
        "measurements": measurements,
        "summary": {
            "measurement_count": len(measurements),
            "max_operational_high_water_bytes": max(all_high_water, default=0),
            "max_operational_high_water_bytes_per_row": max(
                (
                    float(item["operational_high_water_bytes_per_row"])
                    for item in measurements
                    if item["operational_high_water_bytes_per_row"] is not None
                ),
                default=None,
            ),
            "allocation_modes": sorted(
                {
                    mode
                    for item in measurements
                    for mode in item["allocation_modes"]
                }
            ),
        },
        "promotion": "NO_GO",
        "certificate": {
            "status": "UNISSUED",
            "capacity_certificate": "UNISSUED",
            "latency_certificate": "UNISSUED",
            "one_billion_row_claim": "NOT_ISSUED",
            "hard_boundary_allocated_bytes": HARD_LIMIT_BYTES,
            "named_corpus": None,
            "reasons": [
                "The ladder uses deterministic synthetic profiles, not R-RED.",
                "No universal capacity extrapolation is permitted.",
                "Native Windows allocation and power-loss qualification remain separate gates.",
                "Confidence intervals and a production workload acceptance set are not established here.",
            ],
        },
        "limitations": [
            "Measurements describe only the named synthetic profiles and selected hardware/runtime.",
            "The ladder is evidence, not a 1B-row or 30-50 GB promise.",
            "AI is not used and cannot affect retrieval or certification.",
            "Rebuild, compaction and GC are not part of this measurement-only slice.",
        ],
    }


def parse_counts(value: str) -> tuple[int, ...]:
    try:
        counts = tuple(int(item.strip()) for item in value.split(",") if item.strip())
    except ValueError as exc:
        raise ValueError("benchmark counts must be comma-separated integers") from exc
    config = BenchmarkConfig(counts=counts)
    config.validate()
    return counts


def parse_profiles(value: str) -> tuple[str, ...]:
    profiles = tuple(item.strip() for item in value.split(",") if item.strip())
    config = BenchmarkConfig(profiles=profiles)
    config.validate()
    return profiles
