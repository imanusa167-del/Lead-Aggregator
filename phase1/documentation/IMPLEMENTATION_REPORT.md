# Phase 1, Phase 3, Phase 4, Phase 5, and Phase 6 implementation report

## Current verdict

**Phase 1/2 baseline: PASS for its declared scope. Phase 3A publication
recovery, Phase 3B manifest/artifact validation, Phase 3C concurrency,
Phase 3D compressed postings, Phase 4 format routing, and Phase 5
manifest-complete backup/restore are PASS for their declared scopes. Phase 6
storage/search evidence is PASS for the named synthetic corpus. Full
production readiness: NO-GO until native Windows and real-user corpus
qualification are completed.

Implemented:

- bounded staged source copy with exact SHA-256 and byte count;
- quote-aware streaming CSV/TSV parser with BOM/explicit encoding support;
- deterministic schema registry and schema fingerprints;
- LCR v1 length-delimited canonical payload;
- SQLite catalog with WAL, full synchronous control-plane commits, imports,
  schemas, generations, and current-generation metadata;
- immutable per-generation exact/token SQLite sidecar;
- reusable immutable segments, import tombstones, reader leases, and bounded
  delete compaction;
- canonical readback verification before result emission;
- manifest artifact lengths/hashes and atomic `CURRENT`;
- startup recovery/fail-closed readiness;
- import-scoped delete through a successor generation;
- generation-bound HMAC cursor with expiry;
- all-in allocated-byte ledger and quota refusal;
- framework-neutral application seam and Windows-friendly CLI.

Phase 3 publication-recovery slice:

- a shared short-write-safe writer is used by source staging, canonical LCR
  writes, and atomic metadata publication;
- startup reconciles interrupted `IMPORTING` imports to `FAILED` and
  uncommitted `PREPARED` generations to `ABANDONED`;
- orphan temporary generation directories and known completed/failed staging
  directories are cleaned on restart;
- recovery prefers the recorded parent generation before considering other
  READY generations;
- publication has test-only failpoints after `CURRENT` replacement and after
  the catalog commit;
- process-kill tests prove OLD after the pointer-only window and NEW after the
  committed-publication window;
- reader close no longer triggers unsynchronized garbage collection during a
  writer's candidate build;
- segment reachability considers every valid on-disk generation manifest, not
  only READY catalog rows.

Phase 3B manifest/artifact-graph hardening:

- manifest formats, storage formats, index formats, artifact descriptors,
  imports, schemas, segments, tombstones, counts, and nested scalar types are
  parsed through a strict typed validation path;
- schema fingerprints are checked against schema content, not only against the
  manifest key;
- artifact paths are normalized, unique, hash/length checked, and for
  segments bound to their declared `segment_id`;
- every segment payload row is joined positionally with its SQLite projection
  and checked for occurrence identity, import, sequence, row ordinal, schema,
  canonical record ID, and payload locator;
- per-import row counts and ordinal ranges are checked independently, so an
  aggregate count cannot hide a missing or duplicated row;
- malformed manifests and projection mismatches map to stable integrity
  errors instead of leaking `TypeError`, `ValueError`, or SQLite exceptions;
- the combined Phase 3 evidence runner now includes the manifest graph gate;
- cursor decoding rejects non-canonical Base64 encodings, closing a
  last-character tamper edge case;
- the Flask index response reads and closes the static file explicitly,
  removing the previous `ResourceWarning`.

Phase 3C concurrency hardening:

- all mutating operations use a re-entrant OS file lock, shared across
  processes, with a bounded `writer_busy` failure instead of concurrent
  publication;
- startup reconciliation and garbage collection run under the same writer
  protocol, so a second process cannot mark an active writer's `PREPARED`
  generation abandoned;
- every writer operation receives a durable writer epoch;
- catalog publication uses parent-generation compare-and-swap plus writer
  epoch fencing, and stale candidates are rejected without changing the
  serving snapshot;
- reader holds are durable expiring lease files containing generation,
  owner ID, owner epoch, lease ID, heartbeat, and expiry;
- opening a reader and reclamation share a lease-registry lock, so an active
  cross-process reader protects its generation and referenced segments;
- readers heartbeat on access and return `snapshot_expired` after lease
  expiry; stale cursors therefore fail explicitly instead of reading a
  reclaimed snapshot.

Phase 3D compressed postings:

- each newly built immutable segment carries a delta/uvarint postings body
  and sorted lexicon beside the SQLite v2 sidecar;
- posting blocks are CRC-32 checked, the body is SHA-256 bound, and manifest
  descriptors bind the sidecars to the segment identity;
- an independent materialized SQLite oracle compares every posting group
  before the segment is publishable;
- `auto` and `compressed` search modes use the compact sidecar for token and
  prefix candidate generation, while SQLite remains selectable as a
  side-by-side fallback;
- compressed and SQLite searches are compared on the evidence corpus, and
  corruption fails closed at the block boundary.

Phase 4 format router:

- JSON arrays/objects and JSONL/NDJSON are parsed incrementally, with a
  deterministic union schema across records and explicit JSON `null` support;
- read-only SQLite imports enumerate user tables as separate source members
  and stream rows in batches without modifying the database;
- ZIP, TAR, TAR.GZ, TGZ, and GZIP containers route recursively through the
  same adapter seam, with staging-only extraction and fail-closed archive
  path/symlink/hardlink checks;
- every import manifest now records source format, parser profile, and a
  validated member registry; every canonical row records member provenance and
  its member-local row ordinal;
- the router evidence runner covers JSON, JSONL, SQLite, ZIP, TAR, GZIP,
  presence states, member identity, and unsafe archive rejection.

Phase 5 backup and restore:

- `phase1/backup.py` exposes a small `create_backup`/`restore_backup` seam;
- backup takes the shared writer lock, snapshots SQLite through the SQLite
  backup API, and closes over `CURRENT`, cursor authentication material,
  catalog-READY generations, and all referenced immutable segment artifacts;
- the archive manifest is canonical and binds every member to byte length and
  SHA-256, with strict path, duplicate, link, and member-closure validation;
- restore verifies the catalog integrity check, catalog/CURRENT agreement,
  generation manifest hashes, segment closure, and cursor-key presence in a
  private clean-room staging root before atomic rename;
- existing targets are never emptied or overwritten, and tampered members fail
  closed before a target is created;
- CLI commands `backup` and `restore` return machine-readable PASS results;
- the Phase 5 evidence runner compares manifests, catalog rows, exact search,
  cursor pagination, tamper rejection, and non-empty-target protection.

Phase 6 storage reduction and search quality:

- new segment sidecars use `sqlite-sidecar-v3`, retaining exact/token
  projections while deriving import sequence from the immutable generation
  manifest;
- the v3 records table removes the persisted sequence column, redundant order
  and import indexes, and the persistent occurrence-ID uniqueness index;
- duplicate occurrence IDs remain an explicit generation validation invariant,
  so removing the SQLite uniqueness index does not weaken fail-closed checks;
- v1/v2 sidecars remain readable and v3 backup/restore closes over the same
  manifest artifact graph;
- when a v2 segmented snapshot is followed by a v3 write, incompatible old
  segments are rebuilt from canonical payload records instead of being reused
  under a mixed-format manifest;
- search results now expose a safe match tier, matched fields, and match
  reasons, while plan evidence redacts query values and identifiers;
- the storage ledger separates payload, SQLite, postings body, lexicon,
  manifest, catalog, locks, staging, scratch, and backup categories;
- the Phase 6 evidence runner measures the named 3,905-row
  `phase6-synthetic-3905-cp1251-v1` corpus at below 6 MB on the evidence host.

## Verification

```text
python -m unittest discover -s tests -v
81 tests passed, 2 skipped in the current sandbox

python -m compileall -q main.py leads-search-standalone/server phase0 phase1 tests tools
PASS

python tools/phase1_evidence.py --output artifacts/phase1/evidence.json --pretty
PASS

python tools/phase3_publication_evidence.py \
  --output artifacts/phase3/publication-evidence.json --pretty
PASS

python tools/phase4_format_evidence.py \
  --output artifacts/phase4/format-evidence.json --pretty
PASS

python tools/phase5_backup_restore_evidence.py \
  --output artifacts/phase5/backup-restore-evidence.json --pretty
PASS
```

## What is not claimed

The Phase 3/4/5 slices do not certify power-loss recovery, native Windows
allocation or durability, full backup/restore qualification across filesystems,
benchmark SLOs, streaming memory at billion-row scale, or the 50 GB/1B target.
ODS and unrecognized binary formats remain outside the tested adapter set.

Phase 6 does not change those limits. Its named-corpus storage target is an
optimization gate only; no generic bytes-per-row extrapolation, 50-GB
capacity certificate, one-billion-row claim, or native Windows allocation
certificate is issued.

## Windows regression fixed

The first archive opened sealed artifacts with a read-only handle before
calling `os.fsync`. Windows returned `OSError: [Errno 9] Bad file descriptor`.
`phase1/generation.py` now opens sealed artifacts as `r+b` for the durability
barrier, and `tests/phase1_tests/test_windows_flush.py` locks that behavior.
The supplied Linux verification cannot certify NTFS power-loss durability; a
native Windows run is still required.
