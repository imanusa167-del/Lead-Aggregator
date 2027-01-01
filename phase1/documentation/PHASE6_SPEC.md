# Phase 6 specification: storage reduction and search quality

## Problem statement

Phase 5 proves clean-room backup/restore, but a 3,905-row XLSX import still
costs about 9.4 MB all-in on the user's machine and roughly 7.6 MB on the
measured Linux corpus. The canonical payload is only about 0.8-0.9 MB; most
of the cost is the retained SQLite projection plus verbose JSON lexicon. The
current auto search is also hard to diagnose: typed matches and ordinary
token fallback are indistinguishable in the UI, and broad auto behavior can
feel like an irrelevant substring/domain hit.

## Decision: goals and explicit limits

Phase 6 is not a capacity certificate and does not promise 1 MB or 50 GB.
It is a measured optimization and quality slice. The first acceptance gate
is: preserve all search semantics and reduce the named 3,905-row corpus to
<=6 MB final serving bytes, while retaining the canonical payload, exact
verification, immutable generations, backup/restore, and fail-closed
integrity. The existing compressed postings body is about 180 KB and the
payload about 790 KB, so replacing the verbose lexicon and removing
unnecessary SQLite index overhead is the first vertical slice.

## User stories

1. As an operator, I want a 3,905-row XLSX base to remain close to payload
   plus a compact candidate index, so storage growth stays predictable.
2. As an operator, I want an exact per-component byte ledger, so I know why
   storage changed instead of trusting a total.
3. As an operator, I want the project to keep old Phase 5 backups readable,
   so optimization does not strand existing data.
4. As an operator, I want candidate corruption to fail closed, never to
   become a successful empty result.
5. As a user, I want a Cyrillic whole-token query such as `алекс` to match
   token boundaries only, so names are not silently broadened.
6. As a user, I want explicit prefix search for `алекс*`, so partial-name
   behavior is intentional.
7. As a user, I want typed email, phone, identifier, date, year and city
   spans recognized before residual text, so auto is exact-first.
8. As a user, I want the response to show which fields and match tier were
   used, so I can see why a result appeared.
9. As a maintainer, I want independent payload-derived postings proof, so a
   shared SQLite projection bug cannot certify itself.
10. As a maintainer, I want v3 artifacts to be backward-compatible at read
    time with v1/v2, so existing backups remain usable.

## Implementation decisions

1. Add `postings-v2-binary-lexicon-v1`: sorted front-coded UTF-8 token
   blocks, fixed checkpoints, per-block CRC-32, global SHA-256, canonical
   uvarints, strict closure and explicit segment binding. JSON v1 remains
   readable.
2. Add `sqlite-sidecar-v3`: remove `idx_records_order`, `idx_records_import`,
   the persistent unique occurrence-ID index, and derive `sequence` from
   manifest imports. Keep `records`, `fields`, `exact`, and the interned token
   projection in the first vertical slice; token and prefix use compact
   postings with canonical payload verification.
3. Build postings from canonical payload identity, then run an independent
   payload-derived differential gate before publication. The existing
   SQLite oracle remains for v1/v2 compatibility and test comparison.
4. Add a per-component storage ledger: payload, SQLite, postings body,
   lexicon, manifest, catalog, locks and backup are reported separately
   with logical and allocated bytes.
5. Harden LCR2 block-table validation: first logical start is zero, ranges
   are contiguous, physical blocks are ordered and non-overlapping, and
   every table entry matches its block header.
6. Add query explain evidence: redacted clause types, profiles, selected
   fields, candidate source, matched fields and match tier. Do not expose
   rejected candidate IDs, raw query values, source labels or payload
   locators.
7. Auto planning remains deterministic: explicit field selectors, typed
   spans, aliases, whole-token residual text, and explicit prefix only. No
   implicit substring, transliteration or fuzzy matching.
8. Backup/restore and generation validation must support v1, v2 and v3
   artifact graphs. Unsupported future formats fail explicitly.
9. A v2 segmented snapshot must not be reused under a v3 manifest. When an
   older segment graph is encountered, the writer rebuilds it from canonical
   payload records before publishing the new v3 generation.
9. Compaction and cancellation cleanup must remove candidate artifacts on
   `BaseException`, with quota admission before old+new high-water work.
10. A full migration to postings-only SQLite v3/v4 is a later slice. The
    first slice does not remove exact SQLite candidates or public result
    identity.

## Testing decisions

External behavior tests at existing seams come first. RED tests cover binary
lexicon round-trip, prefix lookup, corruption, v3 SQLite sidecar savings,
result parity, backup/restore, LCR block-table tampering, query explain,
and a measured ledger gate. The independent oracle remains separate from
production indexing. Full regression, compileall, Phase 0/1/3/4/5 evidence,
and a new Phase 6 evidence runner are required before the archive is
released.

## Out of scope

Power-loss, native Windows allocation/durability, remote/incremental
backup, arbitrary 50-GB or billion-row capacity, fuzzy/semantic matching,
entity resolution, and provider-specific email equivalence.
