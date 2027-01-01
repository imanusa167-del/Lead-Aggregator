# Lead Aggregator context

This repository is building a production, exact-first search system for
heterogeneous lead sources. Phase 0 freezes behavior and evidence before the
streaming importer, immutable payload, and generation publisher are built.

## Invariants

1. Source, import, occurrence, canonical record, entity, physical locator, and
   generation are different identities.
2. Raw/display values and derived normalized values are both retained.
3. `missing`, `NULL`, empty, literal `"null"`, valid, and invalid values are
   different states.
4. Exact structured search is deterministic and canonically verified.
5. Token search is record-level AND; prefix search is explicitly profiled.
6. AI is disabled by default and cannot establish exactness or completeness.
7. An unavailable/incomplete projection is never a successful empty result.
8. The capacity boundary is 50,000,000,000 decimal allocated bytes at
   operational high-water, not a promise that arbitrary one-billion-row data
   fits.

Storage layouts, compression settings, SQLite pragmas, and index structures
belong in implementation ADRs, not in this glossary/context file.
