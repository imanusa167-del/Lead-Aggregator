# Phase 0 query grammar

The public request has `query`, `mode`, optional `fields`, `limit`, and an
opaque `cursor`. The semantic output is a `QueryPlan` containing ANDed clauses.

## Deterministic clauses

```text
Text(terms, fields)
Exact(fields, profile, canonical_value)
Prefix(fields, prefix)
Year(fields, year)
City(fields, canonical_city_id)
```

`OR`, `NOT`, regular expressions, arbitrary wildcards, fuzzy matching, and
semantic matching are not enabled by this phase. Unsupported syntax is an
error, not a reason to broaden the search.

## Auto planning

`auto` uses the schema registry:

- a declared `field:value` expression binds to that field;
- a four-digit year binds to a declared year/date role;
- a registered city alias binds to a city role;
- email/phone-shaped values bind only when those profiles exist;
- remaining terms become token clauses;
- connector words such as Russian `года` are grammar vocabulary only when
  adjacent to a recognized year.

A number is not automatically an identifier or a full date. Ambiguous aliases
or dates produce a typed error in the final planner rather than a hidden guess.

## Examples

```text
mode=exact, fields=[email], query=ivan@example.test
mode=exact, fields=[external_id], query=00127
mode=token, fields=[name], query=Тимур Васильевич
mode=prefix, fields=[name], query=Васил*
mode=auto, query=Тимур Васильевич 1927 года Москва
```

All examples are test cases, not a fixed product shape.
