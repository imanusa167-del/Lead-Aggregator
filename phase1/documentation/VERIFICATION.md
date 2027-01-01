# Phase 1 and Phase 3 verification runbook

Run from the extracted project directory. The commands work in Windows CMD;
use one physical line for each command.

```bat
python -m unittest discover -s tests -v
python -m compileall -q main.py leads-search-standalone/server phase0 phase1 tests tools
python tools\phase1_evidence.py --output artifacts\phase1\evidence.json --pretty
type artifacts\phase1\evidence.json
```

Expected:

- the full suite is green;
- compileall prints no error;
- evidence has `"status": "PASS"`;
- every value in `checks` is `true`;
- the evidence says `capacity_certificate: "UNISSUED"`.

## Large-import performance path

Large interactive imports previously paid for three avoidable costs at once:
the LCR3 and LCR4 candidate lanes were enabled by default, the newly built
compact segment was replayed by the generation validator immediately after its
independent semantic oracle had passed, and already validated segments were
replayed again whenever a new generation reused them. The production HTTP
entrypoint now keeps candidate lanes opt-in, and publication carries a
trusted-segment set for artifacts validated in the same build or inherited
from the current validated generation. Artifact hashes and manifest proof
shape are still checked; tampering remains fail-closed.

Every new compact segment still gets the independent semantic completeness
proof before publication. The safe optimizations are the ASCII tokenizer fast
path, disabled LCR3/LCR4 shadow lanes, one-pass oracle feeding, and trusted
reuse only after artifact hashes are checked. There is no production switch
that downgrades this proof to a structural-only claim.

The hardening suite additionally checks the public seams against an independent
reference oracle, authenticated cursor tampering and expiry, CLI contracts,
payload/index corruption, publication rollback, and quota refusal after a
serving snapshot already exists. The HTTP smoke test runs when the declared
Flask dependency is installed.

## Phase 3 publication-recovery slice

This slice proves only the first Phase 3 vertical invariant:

> after an interrupted import and restart, the store serves either the complete
> old generation or the complete new generation, never a mixed snapshot.

Run:

```bat
python -m unittest tests.phase3_tests.test_publication_recovery -v
python tools\phase3_publication_evidence.py --output artifacts\phase3\publication-evidence.json --pretty
type artifacts\phase3\publication-evidence.json
```

The evidence runner exercises:

- a no-fault publication control;
- process termination after `CURRENT` replacement;
- process termination after the catalog commit;
- startup reconciliation of stale `IMPORTING` and `PREPARED` work;
- cleanup of orphan temporary generations and staging;
- SQLite/catalog and manifest validation after restart;
- short-write and zero-write fail-closed behavior.

Expected:

- all Phase 0, Phase 1, and Phase 3 tests are green;
- the publication evidence status is `"PASS"`;
- the evidence reports `old_or_new_only: true`;
- the report does not issue a power-loss, Windows, backup/restore, 50-GB, or
  1-billion-row certificate.

## Phase 3B strict manifest and artifact graph

Run:

```bat
python -m unittest tests.phase3_tests.test_manifest_validation -v
python tools\phase3_manifest_evidence.py --output artifacts\phase3\manifest-evidence.json --pretty
type artifacts\phase3\manifest-evidence.json
```

The Phase 3B gate checks malformed nested types, unsupported formats, duplicate
artifact paths, content-addressed schemas, independent per-import counts,
segment path binding, and a real payload/index sidecar swap with corrected
byte hashes. The latter matters: byte hashes alone cannot prove that an index
belongs to the payload it describes.

The combined command is still the preferred release check:

```bat
python tools\phase3_publication_evidence.py --output artifacts\phase3\publication-evidence.json --pretty
```

Its `checks.manifest_validation` value must be `true`. This is still not a
multi-process, power-loss, native Windows durability, backup/restore, capacity,
or billion-row certificate.

## Phase 3C cross-process concurrency

The combined publication evidence now also runs four concurrency cases:

- a second process receives `writer_busy` while the first process is
  publishing;
- a stale parent generation is rejected by catalog compare-and-swap;
- a durable reader lease blocks reclamation until the reader closes;
- an expired reader fails with `snapshot_expired`.

The combined command is:

```bat
python tools\phase3_publication_evidence.py --output artifacts\phase3\publication-evidence.json --pretty
```

Expected values:

- `status` is `"PASS"`;
- `checks.concurrency` is `true`;
- `concurrency.checks.cross_process_writer_lock`,
  `parent_generation_cas`, `durable_reader_lease`, and `snapshot_expiry` are
  all `true`.

This proves process-level locking and lease behavior only. It does not issue
a power-loss, NTFS durability, backup/restore, capacity, or 1-billion-row
certificate.

## Phase 3D compressed postings

The compressed postings slice must pass both codec-level and live-search
differential checks:

```bat
python -m unittest tests.phase1_tests.test_postings -v
python -m unittest tests.phase1_tests.test_phase1.Phase1StoreTests.test_compressed_postings_and_sqlite_fallback_have_identical_results -v
python tools\phase3_publication_evidence.py --output artifacts\phase3\publication-evidence.json --pretty
type artifacts\phase3\publication-evidence.json
```

The combined evidence must report:

- `checks.compressed_postings: true`;
- `compressed_postings.checks.differential_completeness: true`;
- `compressed_postings.checks.compressed_matches_sqlite: true`;
- `compressed_postings.checks.auto_matches_sqlite: true`;
- `compressed_postings.checks.crc_corruption_fails_closed: true`;
- `compressed_postings.fallback.enabled: true`.

This proves the compact postings codec and its differential gate on the
named evidence corpus. It does not issue a 50-GB capacity certificate,
power-loss certificate, backup/restore certificate, or billion-row claim.

## Phase 4 format router

Run the adapter slice:

```bat
python -m unittest tests.phase1_tests.test_formats -v
python tools\phase4_format_evidence.py --output artifacts\phase4\format-evidence.json --pretty
type artifacts\phase4\format-evidence.json
```

The evidence must report `"status": "PASS"` and all of these checks as
`true`: JSON union/presence, JSONL streaming, read-only SQLite table members,
ZIP provenance, TAR routing, GZIP routing, unsafe archive rejection, and the
manifest member registry. The adapter gate proves format parsing and
provenance on the named corpus only; it does not issue Windows durability,
backup/restore, capacity, power-loss, or one-billion-row certificates.

## Phase 5 manifest-complete backup and restore

Run the clean-room backup/restore gate:

```bat
python -m unittest tests.phase4_tests.test_backup_restore -v
python tools\phase5_backup_restore_evidence.py --output artifacts\phase5\backup-restore-evidence.json --pretty
type artifacts\phase5\backup-restore-evidence.json
```

The evidence must report `"status": "PASS"` and all six checks as `true`:
manifest closure, clean-room restore, search differential, cursor
differential, tamper fail-closed behavior, and non-empty-target protection.
The tested restore keeps the SQLite catalog, `CURRENT`, cursor key, generation
manifests, and referenced immutable artifacts; it intentionally does not copy
runtime locks, leases, staging, or scratch state.

This is a process-level clean-room evidence gate on the named corpus. It does
not issue the native Windows durability, power-loss, capacity, or generic
one-billion-row certificates, and it does not claim remote or incremental
backup semantics.

## Phase 6 storage reduction and search quality

Run the Phase 6 gate:

```bat
python -m unittest tests.phase6_tests -v
python tools\phase6_evidence.py --output artifacts\phase6\evidence.json --pretty
type artifacts\phase6\evidence.json
```

The gate uses the named synthetic corpus
`phase6-synthetic-3905-cp1251-v1` and checks:

- new segments use `sqlite-sidecar-v3`;
- v2 segmented snapshots are rebuilt before a v3 manifest can reuse their
  logical records;
- `sequence`, `idx_records_order`, `idx_records_import`, and the redundant
  occurrence-ID index are absent from new records sidecars;
- SQLite and compressed-postings search return the same candidates;
- auto search exposes redacted plan evidence and result match tier/fields;
- the component ledger reports payload, SQLite, postings body, lexicon,
  manifest, catalog, and lock bytes separately;
- the named 3,905-row corpus remains below the 6,000,000-byte measured
  serving-store target on the evidence host;
- a v3 generation survives manifest-complete clean-room backup and restore.

The output deliberately keeps `capacity_certificate` as `UNISSUED`,
`one_billion_row_claim` as `NOT_ISSUED`, and native Windows allocation as
`NOT_QUALIFIED`. The named corpus result is an optimization measurement, not
a generic bytes-per-row extrapolation or a 50-GB certificate.

## Launch with the web UI

On Windows, double-click `RUN_WINDOWS.bat` in the project root. It installs
Flask if needed, starts `python -m phase1.http` on port 5010, and opens
`http://localhost:5010`. Drag CSV/TSV/TXT files onto the page to add bases, use
"Мои базы" to review or delete imports, and search from the same page. Data
lives under `%LOCALAPPDATA%\LeadAggregator\data`; override with the
`LEAD_AGGREGATOR_DATA_ROOT` environment variable.

Manual checks:

1. Create a clean temporary data root and run `python -m phase1.cli --data-root
   <root> init`.
2. Ingest a CSV containing quoted commas, quoted newlines, a leading-zero ID,
   empty text, `\N`, and literal `null`.
3. Search exact, token, prefix, and auto. Confirm results include
   `generation_id`, `import_id`, and an opaque cursor.
4. Upload the same display filename with different headers. Search each field
   and confirm schemas do not cross-decode.
5. Delete one `import_id`; confirm the duplicate occurrence from another import
   remains, while a cursor pinned to the old generation still reads the old
   snapshot.
6. Modify one byte in a generation payload or manifest, restart the store, and
   confirm readiness is `repair_required` or a validated older generation, never
   a false empty result.

Storage-location acceptance:

1. Open the gear icon and confirm the current server-side data path is shown.
2. In a clean project, validate an empty destination and select it. Restart
   the launcher and confirm the new root is `search_unavailable`, not a false
   populated or corrupted state.
3. In a populated project, validate a new empty destination. Confirm the
   operation reports progress and `restart_required`, the source directory
   remains present, and the destination contains the same current generation,
   row count, import IDs, compressed payload/index artifacts, exact/token/
   prefix/auto search behavior, and cursor continuation.
4. Restart into the destination, add a new import, delete that import, and
   confirm the existing search and reclamation behavior still passes.
5. Try a non-empty, nested, same, symlinked, or unwritable destination.
   Confirm no source or destination data is changed.

Passing this runbook proves the Phase 1 contract slice. It does **not** issue a
full Phase 3 production certificate, a power-loss certificate, a Windows
allocation/durability certificate, a backup/restore certificate, a
1-billion-row claim, or a 50-GB capacity certificate.
