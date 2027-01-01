# Phase 0 contract

Status: **implemented as an executable contract, not a production-readiness
certificate**. The reference package lives in `phase0/` and the synthetic
corpus lives in `tests/fixtures/phase0/`.

## Scope

Phase 0 freezes identities, value states, query modes, availability semantics,
pagination, the AI boundary, the oracle boundary, and the storage ledger. It
does not claim that the legacy SQLite/FTS implementation satisfies this
contract.

## Identity

Every import records `source_digest`, `import_id`, `schema_fp`, parser/profile
versions, and provenance. A filename is display metadata only. A result is an
occurrence by default. Duplicate values from different imports remain distinct
occurrences even when they share a canonical record candidate.

## Value states

The contract preserves `missing`, `null`, `empty`, literal `"null"`, `value`,
and `invalid`. A normalized search key never overwrites the raw/display value.

## Query modes

- `exact`: typed equality for a declared field profile such as email, phone,
  identifier, city, or year. Exact mode does not silently broaden to tokens.
- `token`: all required tokens must occur in one record across the selected
  searchable fields.
- `prefix`: one token prefix, only for selected fields that advertise it.
- `auto`: deterministic schema-driven planning into the above clauses. It is
  not an AI interpretation and does not hard-code one example phrase.
- `approximate`: explicitly rejected in Phase 0.

The planner accepts field aliases from the registry. The example
`Тимур Васильевич 1927 года Москва` is one case: it becomes text-token AND
year AND city-alias clauses when the registry declares those roles. Other
queries use the same registry and profiles.

## Completeness and availability

`complete=true` means the declared query ran against one validated snapshot.
An empty complete result is different from `index_not_ready`,
`repair_required`, or `search_unavailable`. Later optimized indexes may return
complete results only after canonical verification and generation validation.

## Pagination

Results have a deterministic `(import sequence, row ordinal, occurrence ID)`
order. Cursors are opaque, signed test capabilities bound to generation,
query-plan fingerprint, and limit. A cursor cannot silently switch generation,
query, or page size.

## AI

AI is off by default. If added later, it may classify an unresolved request or
rerank already retrieved authorized candidates. It may not retrieve the only
match, rewrite exact identifiers, choose a generation, make authorization
decisions, mutate data, or claim completeness.

## Capacity boundary

The hard boundary is exactly `50_000_000_000` decimal allocated bytes at
operational high-water. It includes payload, indexes, catalog/WAL/SHM,
staging, scratch, retained generations, tombstones, provenance, backups,
runtime/cache bytes, reserve, and unclassified bytes. The Phase 0 evidence
command does not issue a capacity certificate.
