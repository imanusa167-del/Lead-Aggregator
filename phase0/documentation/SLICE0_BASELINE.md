# Slice 0: baseline evidence

Slice 0 freezes the current behavior and measures the current storage path
without changing production `CURRENT`, generations, indexes, cursors, imports,
or delete semantics.

Run it from the repository root:

```text
python tools/slice0_baseline.py --fixture-dir tests/fixtures/phase0 --output artifacts/slice0/baseline.json --pretty
```

The command creates disposable measurement stores for two controlled profiles:

- `repetitive`;
- `near_unique`.

It compares the production search adapter with the independent Phase 0 oracle
for exact, token, prefix, and auto queries. It records logical bytes,
allocated bytes, per-category ledger values, high-water samples, backup/restore
measurements, latency, resource counters, and artifact hashes.

An existing data root may be measured without opening it:

```text
python tools/slice0_baseline.py --fixture-dir tests/fixtures/phase0 --data-root "%LOCALAPPDATA%\LeadAggregator\data" --output artifacts/slice0/existing-root.json --pretty
```

That mode is deliberately filesystem-only. It does not instantiate
`Phase1Store`, does not rebuild an index, and does not mutate the supplied
root.

## Reading the result

`status: PASS` means the evidence harness and its controlled checks passed. It
does **not** mean that a capacity certificate was issued.

The certificate remains:

```text
capacity_certificate: UNISSUED
one_billion_row_claim: NOT_ISSUED
```

This is intentional until a named real-shape corpus, physical scale run,
Windows allocation measurement, rebuild/compaction/GC high-water trace,
clean-room restore, and the remaining crash gates are available.

Unknown and orphan files are charged instead of ignored. A logical-size
fallback is marked as incomplete and cannot silently qualify a capacity claim.

