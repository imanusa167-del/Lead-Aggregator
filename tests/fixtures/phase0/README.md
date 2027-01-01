# Phase 0 micro corpus

This fixture is synthetic, deterministic, and safe for local CI. It contains no
customer records, real contact data, credentials, or scraped personal data.

`corpus.json` is the semantic source bundle. `queries.json` is the golden query
manifest. `manifest.json` hashes both files and is checked before the oracle
runs. The two imports labelled `same.csv` intentionally have different schema
fingerprints to prove that a display filename is not an identity key.
