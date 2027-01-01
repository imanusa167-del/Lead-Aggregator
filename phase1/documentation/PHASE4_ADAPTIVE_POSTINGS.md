# Step 4: adaptive posting codecs

Step 4 adds an isolated candidate lane for immutable token postings. The
existing serving path remains the binary-lexicon v2 format and `CURRENT` is
not changed.

## Contract

The candidate implements one small `PostingCodec` seam. Every posting list is
encoded independently and selected by measured encoded byte length:

1. delta-uvarint for sparse lists;
2. block-packed deltas for compact monotone lists;
3. bounded Roaring-style array/bitmap containers for dense lists;
4. Elias-Fano for suitable immutable monotone lists.

Ties are deterministic and prefer the earlier codec in that order. Codec
metadata is stored per lexicon entry, so one segment may contain different
codecs without changing the logical posting interface.

The body and lexicon are independently checksummed. The lexicon is bound to
the segment identity, and every decoded list is checked for count, ordering,
codec validity, block CRC and body hash. Unknown, truncated or corrupt data
fails closed; it never becomes an empty posting list.

## Completeness gate

The adaptive builder first creates a candidate from the SQLite token
projection, then replays the canonical payload independently. Publication of
the candidate result is allowed only when:

```text
adaptive postings == canonical payload oracle
selected codec == measured minimum-cost enabled codec
```

The proof records both artifact hashes and the selection fingerprint. A
projection with an extra or missing occurrence fails with
`postings_incomplete`.

## Evidence command

```text
python tools\phase4_adaptive_postings_evidence.py --output artifacts\phase4\adaptive-postings-evidence.json --pretty
```

The evidence must report `PASS` for codec round trips, cost-based selection,
canonical differential equality, v2 result equality, corruption fail-closed
behavior and unchanged serving format.

## Deliberate non-promotion

This slice does **not**:

- add the adaptive files to generation manifests;
- change `CURRENT`;
- replace the v2 serving reader;
- remove the v2 builder or reader;
- issue a storage-capacity or latency certificate;
- claim Windows power-loss durability or R-RED coverage.

Promotion remains `NO_GO` until named-corpus storage, latency, resource,
Windows, crash/recovery, rollback and restore gates pass.
