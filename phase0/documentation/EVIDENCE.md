# Phase 0 evidence

Run:

```bash
python -m phase0.cli \
  --fixture-dir tests/fixtures/phase0 \
  --output artifacts/phase0/evidence.json \
  --pretty
```

The command validates the fixture manifest, loads the synthetic corpus,
executes the independent brute-force oracle, checks golden queries, checks
same-label schema isolation, checks all presence states, checks
delete-by-import behavior, and confirms approximate/AI mode is disabled.

The report is intentionally PII-safe: query text is represented by a SHA-256
digest and the fixture contains synthetic opaque identities only.

Passing Phase 0 evidence means the contract/oracle fixture gate passed. It
does not mean that the legacy backend is production-ready, that LCR or
immutable generations exist, or that 50 GB / one billion rows are certified.
