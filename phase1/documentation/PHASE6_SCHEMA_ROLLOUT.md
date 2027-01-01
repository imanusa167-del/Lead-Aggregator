# Step 6: successor migration and canary rollout

Step 6 adds the Forge-9 migration seam for the schema-aware candidate. It
does not publish LCR4 and does not replace the current LCR2 serving path.
The operation is deliberately a **successor canary**, not an in-place
conversion.

## Migration protocol

The rollout follows:

```text
read and validate CURRENT
-> reserve all-in high-water
-> seal backup
-> decode immutable LCR2 source
-> encode LCR4 candidate outside the serving graph
-> differential-verify every row and identity
-> run canary queries against the unchanged serving generation
-> verify clean-room restore
-> issue CANARY_PASS receipt
-> retain rollback backup
```

The old generation remains complete and readable throughout. The candidate
files are never added to `generations`, never referenced by a generation
manifest, and never written into `CURRENT`.

## Deep rollout interface

`RolloutPolicy` requires explicit reservations for candidate and backup
allocation. The module checks the current storage ledger before creating
either artifact. Unknown and unclassified bytes remain charged by the
existing ledger.

The backup reservation covers the temporary backup staging tree and the
archive while both coexist. Candidate and backup roots must be disjoint and
outside the serving root. The receipt reports the larger of observed and
reserved high-water, including the configured safety reserve.

`prepare_schema_payload_rollout(...)` returns a signed-by-content receipt
containing:

- source generation and manifest hash;
- candidate artifact hashes, sizes and row counts;
- LCR2/LCR4 differential proofs;
- backup and restore result;
- canary query identity closure;
- measured high-water estimate;
- promotion and rollback state.

If `CURRENT` or the source manifest changes during the operation, the
operation fails closed. Candidate and backup cleanup is deterministic when
retention is disabled.

## Promotion gate

`promote_schema_payload_rollout(...)` currently rejects with
`rollout_promotion_disabled`. This is intentional: LCR4 has no serving
`GenerationReader` adapter yet. Publishing it would be fake progress and
could strand old readers, cursors or rollback.

The next promotion work must add, and independently verify:

- a generation manifest artifact closure for LCR4;
- old LCR2 reader compatibility;
- exact/token/prefix result equality and candidate completeness;
- full high-water reservation including backup and retained generations;
- p50/p95/p99 latency evidence;
- native Windows allocation and directory durability;
- crash/power-loss, rollback and restore gates;
- named-corpus and R-RED evidence.

## Evidence command

```text
python tools\phase6_schema_rollout_evidence.py --output artifacts\phase6\schema-rollout-evidence.json --pretty
```

Expected result:

```text
status: PASS
promotion: NO_GO
certificate: UNISSUED
serving_format: LCR2_CURRENT_UNCHANGED
```

This is a migration/canary evidence receipt, not a production capacity
certificate.
