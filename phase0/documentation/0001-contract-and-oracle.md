# Decision 0001: freeze a semantic contract before optimized storage

## Status

Accepted for Phase 0.

## Decision

The replacement search system starts with a versioned semantic contract,
synthetic golden corpus, and independent brute-force oracle. Production
indexes and storage are projections behind the contract. The oracle does not
import production parser, normalizer, planner, or index code.

## Why

The legacy application uses mutable filename-keyed metadata, lossy tab-joined
rows, a separate FTS database, and a readiness flag that cannot prove
generation completeness. Building a faster version of those assumptions would
preserve silent false negatives and schema reinterpretation.

## Consequences

Phase 0 can pass before the full storage engine exists, and every later
implementation can be compared with an independent answer. The corpus and
contract become release evidence. This adds upfront work but prevents
benchmarks or AI behavior from becoming an accidental correctness
specification.
