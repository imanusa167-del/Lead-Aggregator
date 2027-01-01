# Forge-9 Step 7: derived archive and oracle lane

This step implements Forge-9 Slice 6 as a separate derived lane. It exports
the already validated immutable serving generation into an analytical bundle
without changing `CURRENT`, the LCR2 serving payload, compact indexes, reader
leases, cursors, delete semantics, or search results.

## Contract

The canonical generation remains the source of truth. A bundle contains:

- `source-manifest.json`, copied from the validated source generation;
- one canonical record row for every live occurrence;
- one field row for every schema field, including `missing` state;
- canonical record and field digests;
- artifact hashes and byte lengths;
- optional Parquet files;
- optional `bundle.duckdb` tables built from Parquet.

The dependency-free backend is `portable`. It stores canonical envelopes in
`records.jsonl` and `fields.jsonl`. The optional `parquet` backend writes
`records.parquet` and `fields.parquet` with bounded batches. DuckDB is
materialized only when explicitly requested.

## Safety rules

The destination must be outside the serving data root and must be absent.
Export holds the writer seam through the complete source snapshot,
validation and publication operation. It stages into a temporary directory,
seals and verifies the bundle, then publishes the directory atomically.

The derived bundle is never added to a generation manifest and is never read
by online search. Its availability cannot be required for exact, token, prefix
or auto search. A changed source binding, duplicate occurrence, invalid
presence state, artifact mismatch, source-manifest mismatch, or canonical
digest mismatch fails closed.

## Independent oracle

`query_derived_bundle(...)` scans the canonical record envelopes with an
independent normalization/tokenization/matching implementation. It does not
read the serving candidate index. `compare_derived_oracle(...)` compares the
complete declared query result set with the unchanged serving path for exact,
token, prefix and auto cases.

This proves a derived round-trip and query parity for the exercised corpus. The
tamper gate assumes the derived manifest is trusted; it detects changed or
missing artifacts without an authenticated signature. It does not prove a
universal compression ratio or a production capacity,
latency, native Windows allocation, or power-loss certificate.

## Evidence

Portable evidence:

```text
python tools\phase7_derived_lane_evidence.py --output artifacts\phase7\derived-lane-evidence.json --pretty
```

Optional Parquet/DuckDB dependencies can be installed separately:

```text
python -m pip install pyarrow duckdb
```

When they are absent, the portable lane remains the required evidence path
and the evidence records the optional backend as not installed. The evidence
must report `PASS`, `LCR2_CURRENT_UNCHANGED`, `promotion: NO_GO`, and
`certificate: UNISSUED`.
