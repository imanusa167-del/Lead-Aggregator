# Step 3: compact-index semantic completeness oracle

## Status

Step 3 adds an independent semantic oracle for compact `segments-v2`
sidecars. The canonical LCR2 payload remains authoritative. LCR3 remains
shadow-only and is not part of this step's serving or publication format.

## What is proved

Before a new compact segment can be published, the system replays the
canonical payload and derives, independently of the compact writer:

- every typed exact posting `(profile, field, normalized key)`;
- every token posting `(field, token)`;
- every occurrence locator in each posting list;
- the set of searchable field names;
- row and posting counts;
- a semantic digest over the complete derived maps.

The derived maps are compared to the decoded compact sidecar. Any missing,
extra, reordered, duplicated or mismatched posting fails the operation with
`compact_index_incomplete`. No successor generation is published.

Token-prefix semantics are covered by the complete token map: prefix
candidate sets are unions over all matching token terms, so the prefix path
cannot silently omit a term that the semantic map contains.

## Publication and migration

New compact segments carry a `semantic_completeness` proof bound to the
payload and sidecar byte hashes and lengths. The generation validator checks
the proof shape and binding. Historical compact generations without this proof
remain readable, but they are not reused for a new compact successor; the
next mutation rebuilds them and creates a proof.

## Evidence

Run:

```text
python tools\phase3_compact_semantic_evidence.py --output artifacts\phase3\compact-semantic-evidence.json --pretty
```

The evidence must report `PASS`, `promotion: NO_GO`, and
`certificate: UNISSUED`. This is a correctness gate, not a capacity or
latency certificate.
