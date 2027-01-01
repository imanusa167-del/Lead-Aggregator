# Phase 12: safe storage-location migration

## Contract

The active `Phase1Store` is bound to one absolute `data_root` for its whole
process lifetime. The settings feature never changes that object in place.
Instead it:

1. validates a destination;
2. classifies the current project as empty or populated;
3. copies a complete validated serving closure into private staging;
4. verifies the destination with a fresh store;
5. atomically writes an external location configuration;
6. reports `restart_required`;
7. leaves the source root untouched.

The source is never deleted automatically.

## Empty project

An empty project means there is no current generation and no catalog import
history. A new writable directory is initialized through the normal
`Phase1Store` startup path. The result is `search_unavailable` with
`startup_ready: true`, never a false successful empty search.

If a project previously contained imports that were deleted, it is treated as
populated. This preserves its catalog and generation history rather than
silently treating an existing project as new.

## Populated project

The migration adapter uses the same verified closure rules as backup/restore,
but copies directly into a private staging directory instead of creating a
long-lived archive. It preserves:

- SQLite catalog state through SQLite backup;
- `CURRENT`;
- cursor signing key;
- every catalog-`READY` generation;
- every manifest-referenced payload, index, postings, and lexicon artifact;
- compressed bytes without decompression or rebuilding.

Locks, reader leases, staging, and scratch files are recreated on the
destination and are not copied.

The source writer barrier is held from snapshot through destination validation,
installation, and configuration commit. A mutation gate is checked again
after a waiting writer acquires the lock, so a queued import or delete cannot
publish into the old root after the new location has been committed.

## Configuration and restart

The selected root is stored outside the data root:

- Windows: `%LOCALAPPDATA%\LeadAggregator\config.json`;
- Linux/macOS: `$XDG_CONFIG_HOME/lead-aggregator/config.json`, or
  `~/.config/lead-aggregator/config.json`;
- override: `LEAD_AGGREGATOR_CONFIG_PATH`.

Root precedence is:

```text
explicit --data-root
→ LEAD_AGGREGATOR_DATA_ROOT
→ persisted configuration
→ platform default
```

Explicit and environment roots are intentionally locked from the UI because a
settings change would otherwise appear successful and then be ignored on the
next launch.

The web process does not self-restart. After verification it shows
`restart_required`; the launcher is restarted normally. On the next startup,
the new root is validated before the configuration transaction is marked
complete.

When the current project is empty, the settings flow also accepts an existing
Lead Aggregator root. It validates `CURRENT`, the catalog, the manifest, and
the serving generation, then records an `attach_existing` transaction and
restarts into that root without copying or deleting it. A nonempty arbitrary
folder is still rejected, and a populated current project still requires an
empty destination for copy-based migration.

## HTTP contract

```text
GET  /api/storage-location
POST /api/storage-location/validate
POST /api/storage-location/operations
GET  /api/storage-location/operations/<operation_id>
```

Each route also exists under `/leads-api/...`. The browser sends a server-side
path as text because a normal browser cannot reliably provide an arbitrary
absolute path on the computer running Flask. A future native directory picker
can be added as an adapter without changing the migration module.

## Failure rules

- Same, nested, symlinked, junction/reparse, non-directory, or unwritable
  destinations are rejected. A non-empty destination is accepted only when the
  current project is empty and the destination is a complete, verified Lead
  Aggregator root; that case uses `attach_existing` and does not copy data.
- Parent identity is captured during validation and rechecked before staging
  and installation.
- A corrupted source fails before migration and never becomes a successful
  empty result.
- A failed copy or config write leaves the source authoritative.
- A complete destination is not automatically removed after a successful
  configuration commit.
- Temporary migration staging is deliberately not deleted by an unrelated
  process; an interrupted operation is safer to leave for explicit cleanup
  than to risk deleting another project's active staging.

## Verification gate

The migration tests compare:

- current generation and row count;
- visible import IDs;
- exact search and cursor continuation;
- import and delete behavior after reopening the target;
- source preservation;
- empty-project readiness;
- nested and non-empty path rejection;
- writer-gate rejection after cutover.

This slice does not issue a native Windows power-loss, NTFS allocation, or
cross-volume atomicity certificate. Those remain separate acceptance gates.
