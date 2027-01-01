# Phase 1 contract

Status: **implemented vertical production slice; capacity and production
certificates are not issued**.

## What this slice does

- Streams a binary source into a staged file, hashes the exact bytes, and
  parses CSV/TSV with Python's quote-aware reader without materialising the
  whole source or row set. The CSV family accepts comma, tab, semicolon, and
  pipe delimiters plus BOM-based UTF-8/16/32 and legacy-codec detection.
- Registers an immutable schema fingerprint that includes field profiles,
  parser profile, encoding, delimiter, and null policy.
- Uses a multilingual header registry for common identity, date, phone,
  passport, tax-ID, division-code, name, address, issuer, and location
  columns. Header meaning is a schema hint, never a replacement for the raw
  value.
- Writes lossless, length-delimited LCR v1 payload frames. Every field keeps
  one of `missing`, `null`, `empty`, literal `"null"`, `value`, or `invalid`.
- Builds an immutable, generation-local SQLite sidecar for exact and token
  candidates. The canonical payload is authoritative; every candidate is
  verified before it becomes a result.
- Builds a checksummed delta/uvarint postings sidecar beside the SQLite
  projection. A differential completeness proof compares every compressed
  `(field, token, occurrence)` group with an independent SQLite materialized
  oracle. SQLite remains available as the fallback path.
- Publishes one complete generation through a checksummed manifest and an
  atomically replaced `CURRENT` pointer. A query pins one generation.
- Deletes by `import_id`, publishes a successor tombstone snapshot, and
  leaves old generations queryable while they are retained. Superseded
  snapshots and unreferenced segments are reclaimed after active readers
  release them; bounded compaction removes stale rows at the 25% threshold.
- Uses authenticated, expiring cursors bound to the query, fields, limit,
  import filter, and generation.
- Measures application-owned allocated bytes and refuses operations that exceed
  the configured hard boundary.

## Identity rules

`source_id`, `source_digest`, `import_id`, `occurrence_id`,
`canonical_record_id`, physical locator, and generation ID are separate. A
filename is a display label only. Duplicate values from two imports remain two
occurrences. Entity resolution is not implemented and no entity merge is
inferred.

## Fail-closed rules

An invalid pointer, manifest, payload, or sidecar never becomes an empty
search result. The adapter returns `repair_required`, `search_unavailable`,
`invalid_cursor`, or another stable error. Approximate, fuzzy, semantic, and
AI retrieval remain disabled.

## Deliberate Phase 1 boundary

Legacy generations are rebuilt once when first touched by the segment writer.
After that, imports append reusable immutable segments and deletes publish
import tombstones with bounded compaction. This is still not a
1-billion-row claim, a 50-GB certificate, a power-loss certificate, a
clean-room restore certificate, or a Windows capacity qualification. Those
remain later acceptance gates.
