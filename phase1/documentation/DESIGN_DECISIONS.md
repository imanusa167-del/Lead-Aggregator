# Phase 1 design decisions

## Verdict

The first real slice is a correctness boundary around the legacy application,
not a second mutable database. The serving authority is an immutable
generation directory; SQLite is a control plane and an immutable per-generation
candidate projection.

## Decisions

1. **Stage and hash before interpretation.** The exact source bytes get a
   digest and byte count before parsing. Parser choices are part of the schema
   descriptor, so a changed encoding, delimiter, or null policy cannot silently
   reinterpret old rows.
2. **LCR is the source of truth.** The row frame preserves the Phase 0
   presence state and raw/display value. Search keys are derived and never
   replace the source value.
3. **Schema identity is not filename identity.** The same label can produce
   multiple imports and schema fingerprints. Field IDs are deterministic from
   normalized field meaning and are scoped through the immutable descriptor.
4. **Indexes produce candidates, not truth.** Exact and token sidecars are
   generation-bound. Search reads the LCR frame and re-evaluates every clause
   before returning it.
5. **Visibility is one pointer.** A manifest closes over payload and sidecar
   hashes. `CURRENT` is the visibility boundary; startup validates it and
   falls back only to catalog-registered, fully validated generations.
6. **Deletes create a successor.** Import deletion is scoped by `import_id`.
   No old snapshot is edited. After readers release their leases, a sealed
   snapshot is physically reclaimed when it contains no currently live import;
   old-generation queries work while that snapshot is retained.
7. **The budget is all-in.** Payload, sidecar, catalog/WAL/SHM, staging,
   scratch, retained generations, keys, logs, backups, and unclassified files
   are charged. The default hard boundary is exactly
   `50,000,000,000` decimal allocated bytes.
8. **AI is outside the truth path.** No model is used to parse exact values,
   choose a generation, authorize access, decide absence, or claim
   completeness.

## Research conclusions carried forward

The 30-agent review agreed on the high-risk mechanisms: filename-keyed
schemas, whole-file parsing, lossy null handling, stale external indexes,
partial publication, unbounded fallback scans, cursor generation drift,
Windows sharing/flush behavior, and incomplete high-water accounting. The
implementation addresses the first slice; the remaining risks are explicit
gates rather than hidden claims.

## Storage format v2 (compressed slice)

8. **LCR2 blocks keep the payload authoritative and shrink it 9x.** The
   canonical record stream is sealed as independently compressed zlib blocks
   (~1 MiB uncompressed each) with a block table and footer (format
   `lcr2-blocked-zlib`). Frames keep the LCR1 shape inside blocks; records
   reference frames by logical (uncompressed-stream) offset, so random
   access decompresses one block, not the file. Readers auto-detect the
   magic and keep reading legacy LCR1 generations.
9. **Token postings are interned.** Token strings live once in a `tokens`
   dictionary; postings store `(field_id, token_id, occ_key)` integers
   (index format `sqlite-sidecar-v2`). Readers branch on the manifest's
   `index_format`, so `sqlite-sidecar-v1` generations remain queryable.
   Measured on a real 19,912-row CP1251 base: generation size 61.3 MB ->
   28.0 MB (payload 33.9 -> 3.7 MB, index 27.5 -> 24.3 MB), with identical
   search semantics and the same canonical re-verification.
10. **Compressed postings stay side-by-side with SQLite.** Each immutable
    segment now carries a delta/uvarint postings body plus a sorted lexicon
    (`postings-v1-delta-uvarint-crc32`). Every block has CRC-32, the body has
    SHA-256, and the manifest stores a differential completeness proof against
    an independent materialized SQLite oracle. `auto` and `compressed` modes
    can read the compact sidecar; `auto` and legacy generations retain the
    SQLite path as a safe fallback. The fallback is not removed until the
    differential gate and search-result comparison pass.
11. **SQLite sidecar v3 removes duplicated ordering state.** New segment
    sidecars do not persist import sequence, order/import secondary indexes,
    or a redundant occurrence-ID uniqueness index. Sequence is derived from
    the generation manifest, while duplicate occurrence identity remains a
    strict validation invariant. v1/v2 sidecars remain readable.
12. **The index remains the cost center until measured otherwise.** At ~1,400
    all-in bytes per record a 50 GB certificate for any named corpus remains
    unissued until the benchmark ladder measures it.

## Segment generation slice

13. **New writes reuse immutable segments.** A successor generation stores
    only a small manifest over global `segments/` artifacts. The first write
    after a legacy v1 generation performs one migration copy; later imports
    append one new segment without copying existing records. Segment-local
    SQLite projections keep the canonical payload authoritative.
14. **Deletes use import tombstones.** A delete successor reuses existing
    segments and removes the import from the live manifest. Searches filter
    stale occurrences by live import identity before canonical verification.
    When stale rows reach 25% of the referenced physical rows, a bounded
    compaction writes one replacement segment. Empty snapshots reference no
    segments, so deleting the last import reclaims its bytes immediately.
15. **Reader leases protect active snapshots.** A generation directory and
    every segment it references remain until open readers close. At most the
    current generation and its live parent are retained for old-generation
    compatibility; superseded generations and unreferenced segments are
    reclaimed on the next safe boundary.

## Phase 3C concurrency hardening

14. **One writer is a process-wide invariant.** The store uses an OS file
    lock, not only a Python mutex. Startup reconciliation, publication, and
    reclamation share the writer protocol, so a second process cannot
    reinterpret active `PREPARED` work as abandoned.
15. **Publication is fenced twice.** The catalog compares the candidate's
    expected parent with the durable current generation and compares the
    operation's writer epoch with the latest epoch. Either mismatch returns
    `stale_writer` before the catalog can make the candidate READY.
16. **Reader protection is durable and expiring.** A reader creates a lease
    file under a registry lock before opening artifacts. The lease carries an
    owner ID and owner epoch, heartbeats on access, and expires if the owner
    stops progressing. Reclamation treats unreadable leases as protective,
    never as permission to delete.
17. **Expired snapshots fail explicitly.** An old generation or cursor that
    is no longer retained returns `snapshot_expired`; it cannot silently turn
    into an empty successful search.

## Phase 4 format router

18. **One import, one union schema, many source members.** JSON objects,
    JSONL records, SQLite tables, spreadsheet sheets, and archive members are
    projected into one deterministic union schema for the import. A missing
    member key remains `missing`; explicit JSON/SQLite `NULL` becomes `NULL`.
    The canonical payload retains member-local provenance instead of merging
    rows by filename or table name.
19. **Containers are staging-only.** ZIP, TAR, TAR.GZ, TGZ, and GZIP members
    are materialized only under the import staging directory, streamed through
    the same row seam, and removed with the operation directory after
    publication. Absolute, traversal, duplicate, symlink, and hardlink
    members fail closed before a generation can be published.
20. **SQLite input is read-only and table-scoped.** User tables are enumerated
    deterministically, each table is a separate member identity, and rows are
    fetched in batches through a read-only URI. SQLite is never modified by
    ingestion.
21. **Adapters share the canonical gate.** Format-specific parsing only emits
    rows and provenance. The existing schema fingerprint, LCR payload,
    generation manifest, quota, index construction, and canonical
    verification gates remain unchanged.

## Phase 5 backup and restore

22. **Backups are manifest-complete clean-room snapshots.** A backup contains
    a WAL-safe SQLite catalog snapshot, the cursor key, `CURRENT`, every
    catalog-READY generation manifest, and every immutable payload/index/postings
    artifact referenced by those manifests. Runtime locks, leases, staging, and
    scratch state are intentionally recreated on the destination.
23. **Restore is fail-closed and non-destructive.** The archive is a canonical
    ZIP with a strict member closure, per-file byte length and SHA-256, safe
    relative paths, and no links or directories. Restore writes to a private
    staging root, validates the catalog, CURRENT, generation manifests, and
    segment closure, then atomically renames into a path that did not already
    exist. It never empties or overwrites an existing target.
24. **Cursor identity survives restore.** The cursor signing key is part of the
    backup closure, so generation-pinned cursors created before backup remain
    verifiable after clean-room restore. This does not authorize restoring a
    cursor after its normal TTL.

