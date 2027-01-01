# Phase 0 error codes

Error codes are stable, machine-readable, and never contain raw lead values,
filesystem paths, stack traces, or secrets.

| Code | Meaning | Default action |
| --- | --- | --- |
| `empty_query` | Query is empty or whitespace-only. | Ask for a search term. |
| `no_search_terms` | Query became tokenless under the pinned profile. | Reject; never match all. |
| `invalid_query` | Query syntax or value is invalid. | Change the request. |
| `query_too_large` | Query exceeds byte/node/term limits. | Reduce the request. |
| `unsupported_mode` | Mode is outside the current contract. | Use exact, token, prefix, or auto. |
| `exact_field_required` | Exact search lacks one typed field profile. | Name the field. |
| `unknown_field` | Field or alias is not in the registry. | Use a registered field. |
| `ambiguous_city` | More than one city interpretation is valid. | Choose an interpretation. |
| `invalid_cursor` | Cursor encoding or signature is invalid. | Start a new search. |
| `cursor_mismatch` | Cursor does not match query, generation, or limit. | Start a new search. |
| `cursor_expired` | Cursor's generation is no longer retained. | Start a new search. |
| `index_not_ready` | Required projection is not complete. | Retry or use a validated snapshot. |
| `repair_required` | Integrity validation requires repair. | Do not return a false empty result. |
| `search_unavailable` | No validated snapshot can answer. | Retry after recovery. |
| `quota_exceeded` | Predicted high-water exceeds the declared budget. | No side effect; clean up or reduce scope. |
