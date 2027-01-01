# Forge-9 Step 8: benchmark ladder and certificate gate

Step 8 is a measurement-only module. It runs deterministic synthetic corpus
profiles through the compact `segments-v2` serving path and records:

- source bytes and source digest;
- serving allocated bytes;
- operational high-water during import, verify, query, backup and restore;
- allocation mode and measurement completeness;
- exact, token, prefix and auto query parity against the independent oracle;
- first-call latency and warm p50/p95/p99 samples;
- per-profile bytes-per-row observations at each ladder size.

The benchmark is deliberately not wired into online search and cannot alter
`CURRENT`, generation manifests, reader leases, cursors, or promotion policy.
Each run uses disposable storage and the existing independent oracle. The
receipt exposes both all-sample completeness and the final stable-sample gate;
transient filesystem races remain visible instead of being silently discarded.
The ladder uses a bounded full-result page size for its synthetic query cases,
so large repeated-token cases do not spend the benchmark entirely walking
artificially tiny pages.

## Windows command

Run from the extracted project root:

```bat
python -m unittest tests\phase8_tests\test_benchmark_ladder.py -v
python tools\phase8_benchmark_evidence.py --output artifacts\phase8\benchmark-evidence.json --pretty
type artifacts\phase8\benchmark-evidence.json
```

The default ladder is `32,128,512` rows for `repetitive` and `near_unique`
profiles with eight warm samples per query. For a longer run:

```bat
python tools\phase8_benchmark_evidence.py --counts 1024,4096,16384 --warm-iterations 32 --output artifacts\phase8\benchmark-evidence.json --pretty
```

## Certificate gate

The runner always reports `promotion: NO_GO` and
`certificate: UNISSUED`. Synthetic rows cannot issue a named-corpus capacity
certificate. R-RED data, native Windows allocation qualification, confidence
intervals, power-loss evidence, rebuild/compaction/GC coverage and a signed
production workload acceptance set remain separate gates.

Therefore the measured bytes-per-row values are observations for the selected
runtime and corpus profiles, not a universal 1-billion-row or 30-50 GB claim.
The reported first-call value is not a cache-cleared process-cold latency.
Warm p95/p99 values are descriptive sample quantiles, not confidence bounds or
tail-SLO guarantees.
