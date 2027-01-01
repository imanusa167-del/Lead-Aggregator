from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Mapping

from .contract import ContractError, Corpus, ImportBundle, SchemaView


def corpus_from_json(value: Mapping[str, Any]) -> Corpus:
    if value.get("synthetic_only") is not True:
        raise ContractError("corpus_not_synthetic", "Phase 0 corpus must be synthetic_only=true")
    imports = tuple(ImportBundle.from_json(item) for item in value.get("imports", ()))
    if not imports:
        raise ContractError("empty_corpus", "corpus must contain at least one import")

    fields_by_name: dict[str, Any] = {}
    for item in imports:
        for field in item.fields.fields:
            existing = fields_by_name.get(field.name.casefold())
            if existing is None:
                fields_by_name[field.name.casefold()] = field
            elif existing != field:
                # A shared display name is safe only when it keeps the same
                # stable field identity and semantics.
                if (
                    existing.field_id != field.field_id
                    or existing.exact_profile != field.exact_profile
                    or existing.role != field.role
                ):
                    raise ContractError(
                        "schema_field_conflict",
                        f"conflicting field definitions for {field.name}",
                    )

    schema = SchemaView(tuple(fields_by_name.values()))
    return Corpus(
        corpus_id=str(value["corpus_id"]),
        version=str(value["version"]),
        schema=schema,
        imports=imports,
    )


def load_corpus(path: str | Path) -> Corpus:
    corpus_path = Path(path)
    if corpus_path.is_dir():
        corpus_path = corpus_path / "corpus.json"
    try:
        value = json.loads(corpus_path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ContractError("corpus_missing", str(corpus_path)) from exc
    except json.JSONDecodeError as exc:
        raise ContractError("corpus_invalid_json", str(exc)) from exc
    return corpus_from_json(value)


def load_query_cases(path: str | Path) -> list[dict[str, Any]]:
    query_path = Path(path)
    if query_path.is_dir():
        query_path = query_path / "queries.json"
    value = json.loads(query_path.read_text(encoding="utf-8"))
    if not isinstance(value, list):
        raise ContractError("queries_invalid", "queries.json must be an array")
    return [dict(item) for item in value]
