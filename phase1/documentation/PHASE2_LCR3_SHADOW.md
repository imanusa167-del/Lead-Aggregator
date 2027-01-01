# Step 2: PayloadCodec and LCR3 shadow-write

## Status

Step 2 introduces the `PayloadCodec` seam and a non-publishing LCR3 candidate.
The verified serving path remains LCR1/LCR2. No `CURRENT`, generation
manifest, index locator, cursor, delete/re-import, or reader lease is changed
to LCR3 by this step.

## Contract

The shadow codec must:

- preserve the canonical record object, including presence states, raw values,
  provenance and occurrence identity;
- support arbitrary UTF-8 strings and opaque byte values in the candidate
  binary value envelope;
- use independently compressed bounded blocks;
- validate block checksums, directory checksums, row counts and canonical
  stream digest;
- support block iteration, row access and occurrence lookup;
- fail closed on truncation, corruption, invalid tags, oversized frames,
  excessive expansion, excessive nesting and oversized containers;
- compare its decoded rows with the authoritative LCR2 stream before an import
  can finish shadow validation.

LCR3 is intentionally not included in generation artifact closure. It is
created in staging and removed after a successful differential check unless
`LEAD_AGGREGATOR_LCR3_RETAIN_SHADOW=1` is set for diagnostics.

## Runtime flags

```text
LEAD_AGGREGATOR_LCR3_SHADOW_WRITE=1
LEAD_AGGREGATOR_LCR3_DIFFERENTIAL_CHECK=1
LEAD_AGGREGATOR_LCR3_RETAIN_SHADOW=0
LEAD_AGGREGATOR_LCR3_BLOCK_TARGET=1048576
```

Shadow write and differential checking are enabled by default. The format is
still never published or selected for serving. Disabling the shadow lane is
allowed for diagnosis and does not change the LCR2 payload contract. Setting
`LEAD_AGGREGATOR_LCR3_DIFFERENTIAL_CHECK=0` while shadow writing is enabled is
rejected fail-closed; use `LEAD_AGGREGATOR_LCR3_SHADOW_WRITE=0` when no
validation is wanted.

## Format outline

```text
LCR3 magic and bounded header
metadata envelope
independent zlib-compressed blocks
bounded typed value frames
directory with physical ranges and SHA-256 block digests
footer with row count, canonical stream digest and directory digest
```

The current compression backend is deliberately labelled
`lcr3-shadow-zlib-v1`. A future Zstandard adapter can satisfy the same deep
interface without changing callers. This step does not claim a capacity
improvement or production readiness.

## Promotion gate

Promotion remains forbidden until a later Forge-9 gate proves:

- occurrence-by-occurrence canonical equality;
- exact, token AND and declared prefix result equality;
- independent candidate completeness;
- bounded decoder resources;
- crash/reopen, backup/restore and rollback behavior;
- named-corpus storage and high-water measurements;
- Windows acceptance and latency evidence.
