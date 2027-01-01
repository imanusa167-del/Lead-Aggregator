+# Phase 7 compact serving index
+
+Phase 7 adds `segments-v2` with `compact-sidecar-v1`. A compact segment
+contains the canonical `payload.lcr` and one `index.c4`; it does not contain
+the redundant SQLite `records`, `exact`, `token`, or `tokens` projection.
+
+The index is a candidate generator only. Every candidate is read back from
+the canonical payload and checked by the deterministic matcher before it can
+appear in a result. Manifest artifact hashes, locator checks, import
+identity, row ordinals, and fail-closed corruption handling remain active.
+
+The current codec writes internal index version 2. It preserves the version 1
+reader for early development artifacts, but removes the repeated per-row
+canonical digest from new indexes. Payload identity is already bound by the
+manifest hash, payload locator, import identity, row ordinal, and canonical
+payload recheck.
+
+## Named benchmark
+
+The benchmark uses the deterministic lead-shaped CSV corpus already used for
+the storage investigation:
+
+| Corpus | Old v3 allocated | New v4 allocated | New compact index allocated |
+|---|---:|---:|---:|
+| 8,904 rows, 40 fields | 20,882,944 bytes | 3,499,520 bytes | 311,296 bytes |
+| 13,496 rows, 60 fields | 44,746,240 bytes | 7,489,024 bytes | 655,360 bytes |
+
+The compact index allocation is **34.96 bytes/row** and **48.56 bytes/row**
+respectively. These are measured serving-index figures for the named corpus,
+not a universal lossless full-record size claim. The full-fidelity payload
+still stores source values and therefore remains workload-dependent.
+
+Exact email, token city, prefix name, auto planning, independent oracle
+queries, migration from v3, manifest verification, and index tampering gates
+are covered by tests and evidence runners.
