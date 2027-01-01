# Step 5: schema-aware binary payload

Step 5 adds a schema-aware binary payload as a shadow candidate. The
canonical LCR2 payload remains the serving source of truth, and this step does
not change `CURRENT`, generation manifests, readers, cursors, delete/re-import
semantics or search behavior.

## Candidate contract

The candidate format is `lcr4-schema-aware-zlib-v1`. It stores schema
descriptors once per artifact and encodes each row using schema field ordinals
instead of repeating field names inside every row. It retains:

- occurrence, import, canonical-record and row identity;
- duplicate-header names after schema normalization;
- missing, NULL, empty, literal `null`, value and invalid states;
- raw, display and diagnostic values;
- opaque byte values in field extensions and provenance;
- provenance and unknown top-level fields;
- independently compressed, checksummed blocks with a bounded directory.

Low-cardinality field values are not globally pooled in this slice. Admission
of local dictionaries, typed column streams, RLE, bit packing and Zstandard
profiles remains a later measured optimization. The first goal is a correct,
bounded, schema-aware wire shape, not an optimistic compression claim.

## Differential gate

The candidate is accepted only after:

```text
decode(LCR4) == decode(LCR2)      for every canonical row
verify(LCR4) == PASS               for the complete candidate stream
```

The candidate reader validates frame sizes, decoded block sizes, compressed
block sizes, expansion behavior, CRC-32, SHA-256 block digests, directory
binding, schema IDs, field masks, duplicate keys and the complete canonical
stream digest. Corruption or uncertainty raises an integrity error and never
becomes an empty successful result.

## Shadow integration

During staging, accepted rows are written to:

```text
LCR2 serving payload
LCR3 shadow payload
LCR4 schema-aware shadow payload
```

LCR3 and LCR4 are different candidate lanes. Each has its own differential
gate and cleanup policy. The LCR4 artifact is removed after evidence unless
`LEAD_AGGREGATOR_LCR4_RETAIN_SHADOW=1` is explicitly set.

Configuration:

```text
LEAD_AGGREGATOR_LCR4_SHADOW_WRITE=1
LEAD_AGGREGATOR_LCR4_DIFFERENTIAL_CHECK=1
LEAD_AGGREGATOR_LCR4_RETAIN_SHADOW=0
LEAD_AGGREGATOR_LCR4_BLOCK_TARGET=1048576
```

Disabling differential checking while shadow writing is enabled is rejected
fail-closed.

## Evidence command

```text
python tools\phase5_schema_payload_evidence.py --output artifacts\phase5\schema-aware-payload-evidence.json --pretty
```

The evidence must report `PASS` for schema-aware round-trip, presence and
duplicate-header preservation, opaque bytes, LCR2 differential equality,
corruption and decoder-limit handling, ingestion shadow cleanup and unchanged
serving format.

## Deliberate non-promotion

This slice does **not**:

- publish LCR4 in a generation manifest;
- replace LCR2 in `CURRENT`;
- delete or rewrite existing LCR2 generations;
- claim that binary schema awareness alone reaches 30--50 bytes per lead;
- issue a capacity, latency, Windows durability, crash or migration
  certificate.

Promotion remains `NO_GO` until named-corpus storage and latency measurements,
R-RED coverage, Windows acceptance, crash/recovery, rollback, backup/restore
and high-water gates pass.
