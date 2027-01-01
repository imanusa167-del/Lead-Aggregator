# Phase 0 storage ledger

The quota unit is an integer **decimal allocated byte**. The hard boundary is
`50_000_000_000`. The evidence status remains `UNISSUED` until a named corpus,
host, filesystem, workload, and complete high-water measurement exist.

## Categories

Every application-owned physical object is charged exactly once:

```text
originals, provenance, canonical_payload, catalog_metadata,
exact_index, token_index, prefix_index, tombstone, scratch,
wal_journal_shm, backup, package_runtime, orphan, unclassified
```

Logical file length and allocated physical bytes are separate fields. An
unclassified or orphan object is charged, not ignored.

## Admission

Before a write:

```text
projected_peak_allocated_bytes
  + internal_reserve_bytes
  <= 50_000_000_000
```

The reserve and a host-volume free-space guard are separate policy values and
must not be double-counted. A rebuild must include the old generation, new
generation, indexes, WAL/SHM, staging, scratch, backups, package/runtime
files, and cleanup high-water, even if the final database is small.

## Certificate blockers

The certificate is invalid if any byte category is missing, measurement mode is
unknown, an operation exceeded its reservation, an orphan remains unexplained,
or crash/restore evidence is absent. Phase 0 only defines this ledger and
tests the arithmetic boundary; it does not claim capacity.
