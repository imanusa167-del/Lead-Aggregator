# Input format matrix

## Implemented in the current slice

| Family | Examples | Handling |
| --- | --- | --- |
| Delimited text | CSV, TSV, semicolon, pipe | Quote-aware streaming parser |
| Spreadsheets | XLSX, XLSM, XLS | Streaming openpyxl/xlrd; sheets merge by header union, per-sheet absence stays `missing` |
| JSON | JSON object or array of objects | Incremental decoder; object keys merge into a deterministic union schema |
| JSON Lines | JSONL, NDJSON | One object per line; rows are streamed and explicit JSON `null` stays `NULL` |
| SQL dumps | MySQL-style `.sql` dumps | Streaming statement scanner; `INSERT ... VALUES` tuples, `CREATE TABLE` fallback schemas, SQL string escapes, explicit `NULL`, and width mismatches are handled without CSV misrouting |
| SQLite | SQLite, SQLite3, DB | Read-only connection; every user table is a separate source member and rows are fetched in batches |
| Containers | ZIP, TAR, TAR.GZ, TGZ, GZIP | Members are materialized under staging only, checked for traversal/symlink hazards, then routed recursively |
| Encodings | UTF-8, UTF-8 BOM, UTF-16/32 BOM, CP1251 fallback/detection | Encoding is recorded in the immutable schema |
| Headers | English and common Russian field labels | Deterministic schema registry hints |

Spreadsheet cells render deterministically: dates become `DD.MM.YYYY`, whole
numbers below 2^53 render without a decimal point, booleans render TRUE/FALSE.
The index stores numeric occurrence keys and interned field names, which cut a
19,912-row generation from ~257 MB to ~61 MB on the measured corpus.

Every routed import records `source_format`, parser profile, and a member
registry in the generation manifest. Each payload row also keeps
`source_member_id`, logical member path, member digest, encoding, parser
profile, and the member-local row ordinal. Missing object keys, explicit JSON
`null`, empty strings, literal `"null"`, and valid values remain different
presence states. SQLite input is opened read-only and archives reject absolute,
traversal, symlink, hardlink, and duplicate member paths before publication.

The attached Russian export is a valid acceptance source for this slice:
semicolon-delimited, CP1251 without a BOM, ten columns, and 19,912 data rows.
It is parsed without rejected-width rows. The importer preserves the raw
scientific-notation strings in the tax-ID column; it must not invent digits
that a spreadsheet export may already have lost.

SQL dumps use the `mysql-insert-dump-v1` parser profile. Only deterministic
`INSERT`/`REPLACE ... VALUES` forms are accepted; unsupported `INSERT ...
SELECT`, missing column metadata, malformed quoting, and malformed tuple
syntax fail closed instead of being reinterpreted as a delimited file. A
tuple whose width does not match its column list is counted as rejected and
cannot shift subsequent values into the wrong fields.

## Remaining adapter work

ODS and other spreadsheet/container formats remain out of scope until they
have a bounded tested adapter. Backup/restore is implemented as a separate
manifest-complete snapshot phase; capacity measurement and native Windows
durability remain separate qualification phases.
