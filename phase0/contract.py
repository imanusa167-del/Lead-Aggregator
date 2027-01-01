from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from enum import Enum
from typing import Any, Mapping


CONTRACT_VERSION = "phase0-contract-1"
MAX_QUERY_BYTES = 65_536
MAX_PAGE_SIZE = 500


class Presence(str, Enum):
    MISSING = "missing"
    NULL = "null"
    EMPTY = "empty"
    LITERAL_NULL = "literal_null"
    VALUE = "value"
    INVALID = "invalid"


class SearchMode(str, Enum):
    EXACT = "exact"
    TOKEN = "token"
    PREFIX = "prefix"
    AUTO = "auto"
    APPROXIMATE = "approximate"


class Availability(str, Enum):
    READY = "ready"
    INDEX_NOT_READY = "index_not_ready"
    REPAIR_REQUIRED = "repair_required"
    SEARCH_UNAVAILABLE = "search_unavailable"


class ContractError(ValueError):
    """A deterministic, user-visible contract failure."""

    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code
        self.message = message


def canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def sha256_text(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


@dataclass(frozen=True, slots=True)
class FieldValue:
    presence: Presence
    raw: str | None = None
    display: str | None = None
    diagnostic: str | None = None

    def __post_init__(self) -> None:
        presence = Presence(self.presence)
        object.__setattr__(self, "presence", presence)
        if presence is Presence.MISSING and (self.raw is not None or self.display is not None):
            raise ValueError("missing values cannot carry raw/display data")
        if presence in (Presence.VALUE, Presence.INVALID) and self.raw is None:
            raise ValueError(f"{presence.value} values require raw data")
        if presence is Presence.EMPTY and self.raw not in (None, ""):
            raise ValueError("empty values must have an empty raw value")

    @classmethod
    def from_json(cls, value: Mapping[str, Any]) -> "FieldValue":
        return cls(
            presence=Presence(value["presence"]),
            raw=value.get("raw"),
            display=value.get("display"),
            diagnostic=value.get("diagnostic"),
        )

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {"presence": self.presence.value}
        if self.raw is not None:
            result["raw"] = self.raw
        if self.display is not None:
            result["display"] = self.display
        if self.diagnostic is not None:
            result["diagnostic"] = self.diagnostic
        return result


@dataclass(frozen=True, slots=True)
class FieldSpec:
    field_id: str
    name: str
    role: str = "text"
    aliases: tuple[str, ...] = ()
    exact_profile: str | None = None
    searchable_modes: tuple[str, ...] = ("token",)
    city_aliases: tuple[tuple[str, str], ...] = ()

    def __post_init__(self) -> None:
        if not self.field_id or not self.name:
            raise ValueError("field_id and name are required")
        object.__setattr__(self, "aliases", tuple(self.aliases))
        object.__setattr__(self, "searchable_modes", tuple(self.searchable_modes))
        object.__setattr__(self, "city_aliases", tuple(self.city_aliases))

    @classmethod
    def from_json(cls, value: Mapping[str, Any]) -> "FieldSpec":
        city_aliases = tuple(
            (str(item["alias"]), str(item["canonical"]))
            for item in value.get("city_aliases", ())
        )
        return cls(
            field_id=str(value["field_id"]),
            name=str(value["name"]),
            role=str(value.get("role", "text")),
            aliases=tuple(value.get("aliases", ())),
            exact_profile=value.get("exact_profile"),
            searchable_modes=tuple(value.get("searchable_modes", ("token",))),
            city_aliases=city_aliases,
        )

    def to_json(self) -> dict[str, Any]:
        result: dict[str, Any] = {
            "field_id": self.field_id,
            "name": self.name,
            "role": self.role,
            "aliases": list(self.aliases),
            "searchable_modes": list(self.searchable_modes),
        }
        if self.exact_profile is not None:
            result["exact_profile"] = self.exact_profile
        if self.city_aliases:
            result["city_aliases"] = [
                {"alias": alias, "canonical": canonical}
                for alias, canonical in self.city_aliases
            ]
        return result


@dataclass(frozen=True, slots=True)
class SchemaView:
    fields: tuple[FieldSpec, ...]

    def __post_init__(self) -> None:
        fields = tuple(self.fields)
        ids = [field.field_id for field in fields]
        names = [field.name.casefold() for field in fields]
        if len(ids) != len(set(ids)):
            raise ValueError("field IDs must be unique")
        if len(names) != len(set(names)):
            raise ValueError("field names must be unique in a schema view")
        object.__setattr__(self, "fields", fields)

    @property
    def by_name(self) -> dict[str, FieldSpec]:
        result: dict[str, FieldSpec] = {}
        for field in self.fields:
            for name in (field.name, *field.aliases):
                result.setdefault(name.casefold(), field)
        return result

    def resolve(self, reference: str) -> FieldSpec:
        field = self.by_name.get(reference.strip().casefold())
        if field is None:
            raise ContractError("unknown_field", f"Unknown field: {reference}")
        return field

    def fields_for_role(self, role: str) -> tuple[FieldSpec, ...]:
        role_key = role.casefold()
        return tuple(field for field in self.fields if field.role.casefold() == role_key)

    def fields_for_profile(self, profile: str) -> tuple[FieldSpec, ...]:
        profile_key = profile.casefold()
        return tuple(
            field
            for field in self.fields
            if (field.exact_profile or "").casefold() == profile_key
        )

    def searchable(self, mode: SearchMode) -> tuple[FieldSpec, ...]:
        mode_key = mode.value
        return tuple(
            field
            for field in self.fields
            if mode_key in field.searchable_modes
            or (mode is SearchMode.TOKEN and field.role in {"text", "name", "notes"})
        )

    def city_aliases(self) -> tuple[tuple[FieldSpec, str, str], ...]:
        result: list[tuple[FieldSpec, str, str]] = []
        for field in self.fields:
            for alias, canonical in field.city_aliases:
                result.append((field, alias, canonical))
        return tuple(result)

    def to_json(self) -> dict[str, Any]:
        return {"fields": [field.to_json() for field in self.fields]}


@dataclass(frozen=True, slots=True)
class Record:
    occurrence_id: str
    canonical_record_id: str
    import_id: str
    row_ordinal: int
    schema_fp: str
    fields: tuple[tuple[str, FieldValue], ...]

    def __post_init__(self) -> None:
        if self.row_ordinal < 0:
            raise ValueError("row_ordinal must be non-negative")
        names = [name for name, _ in self.fields]
        if len(names) != len(set(names)):
            raise ValueError("record field names must be unique")
        object.__setattr__(self, "fields", tuple(self.fields))

    @classmethod
    def from_json(cls, value: Mapping[str, Any], schema_fp: str) -> "Record":
        fields = tuple(
            (str(name), FieldValue.from_json(field_value))
            for name, field_value in value.get("fields", {}).items()
        )
        return cls(
            occurrence_id=str(value["occurrence_id"]),
            canonical_record_id=str(value["canonical_record_id"]),
            import_id=str(value["import_id"]),
            row_ordinal=int(value["row_ordinal"]),
            schema_fp=str(value.get("schema_fp", schema_fp)),
            fields=fields,
        )

    @property
    def field_map(self) -> dict[str, FieldValue]:
        return dict(self.fields)

    def value(self, field_name: str) -> FieldValue:
        return self.field_map.get(field_name, FieldValue(Presence.MISSING))

    def to_json(self) -> dict[str, Any]:
        return {
            "occurrence_id": self.occurrence_id,
            "canonical_record_id": self.canonical_record_id,
            "import_id": self.import_id,
            "row_ordinal": self.row_ordinal,
            "schema_fp": self.schema_fp,
            "fields": {
                name: value.to_json()
                for name, value in self.fields
            },
        }


@dataclass(frozen=True, slots=True)
class ImportBundle:
    import_id: str
    source_id: str
    source_label: str
    source_digest: str
    schema_fp: str
    sequence: int
    fields: SchemaView
    records: tuple[Record, ...]

    def __post_init__(self) -> None:
        if self.sequence < 0:
            raise ValueError("import sequence must be non-negative")
        object.__setattr__(self, "records", tuple(self.records))

    @classmethod
    def from_json(cls, value: Mapping[str, Any]) -> "ImportBundle":
        schema_fp = str(value["schema_fp"])
        schema = SchemaView(
            tuple(FieldSpec.from_json(field) for field in value.get("fields", ()))
        )
        records = tuple(
            Record.from_json(record, schema_fp)
            for record in value.get("records", ())
        )
        if any(record.import_id != str(value["import_id"]) for record in records):
            raise ValueError("record import_id does not match its import")
        return cls(
            import_id=str(value["import_id"]),
            source_id=str(value["source_id"]),
            source_label=str(value["source_label"]),
            source_digest=str(value["source_digest"]),
            schema_fp=schema_fp,
            sequence=int(value.get("sequence", 0)),
            fields=schema,
            records=records,
        )

    def to_json(self) -> dict[str, Any]:
        return {
            "import_id": self.import_id,
            "source_id": self.source_id,
            "source_label": self.source_label,
            "source_digest": self.source_digest,
            "schema_fp": self.schema_fp,
            "sequence": self.sequence,
            "fields": [field.to_json() for field in self.fields.fields],
            "records": [record.to_json() for record in self.records],
        }


@dataclass(frozen=True, slots=True)
class Corpus:
    corpus_id: str
    version: str
    schema: SchemaView
    imports: tuple[ImportBundle, ...]

    def __post_init__(self) -> None:
        imports = tuple(self.imports)
        ids = [item.import_id for item in imports]
        if len(ids) != len(set(ids)):
            raise ValueError("import IDs must be unique")
        object.__setattr__(self, "imports", imports)

    @property
    def records(self) -> tuple[Record, ...]:
        return tuple(record for item in self.imports for record in item.records)

    @property
    def import_sequences(self) -> dict[str, int]:
        return {item.import_id: item.sequence for item in self.imports}

    def import_by_id(self, import_id: str) -> ImportBundle:
        for item in self.imports:
            if item.import_id == import_id:
                return item
        raise ContractError("unknown_import", f"Unknown import: {import_id}")


@dataclass(frozen=True, slots=True)
class TextClause:
    terms: tuple[str, ...]
    fields: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ExactClause:
    fields: tuple[str, ...]
    profile: str
    value: str


@dataclass(frozen=True, slots=True)
class PrefixClause:
    fields: tuple[str, ...]
    prefix: str
    profile: str = "text"
    token_prefix: bool = True


@dataclass(frozen=True, slots=True)
class YearClause:
    fields: tuple[str, ...]
    year: int


@dataclass(frozen=True, slots=True)
class CityClause:
    fields: tuple[str, ...]
    canonical: str


Clause = TextClause | ExactClause | PrefixClause | YearClause | CityClause


def _clause_json(clause: Clause) -> dict[str, Any]:
    if isinstance(clause, TextClause):
        return {"type": "text", "terms": list(clause.terms), "fields": list(clause.fields)}
    if isinstance(clause, ExactClause):
        return {
            "type": "exact",
            "fields": list(clause.fields),
            "profile": clause.profile,
            "value": clause.value,
        }
    if isinstance(clause, PrefixClause):
        return {
            "type": "prefix",
            "fields": list(clause.fields),
            "prefix": clause.prefix,
            "profile": clause.profile,
            "token_prefix": clause.token_prefix,
        }
    if isinstance(clause, YearClause):
        return {"type": "year", "fields": list(clause.fields), "year": clause.year}
    if isinstance(clause, CityClause):
        return {"type": "city", "fields": list(clause.fields), "canonical": clause.canonical}
    raise TypeError(f"unsupported clause: {type(clause)!r}")


@dataclass(frozen=True, slots=True)
class QueryPlan:
    mode: SearchMode
    raw_query: str
    clauses: tuple[Clause, ...]
    fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "mode", SearchMode(self.mode))
        object.__setattr__(self, "clauses", tuple(self.clauses))
        object.__setattr__(self, "fields", tuple(self.fields))

    def to_json(self) -> dict[str, Any]:
        return {
            "contract_version": CONTRACT_VERSION,
            "mode": self.mode.value,
            "raw_query": self.raw_query,
            "fields": list(self.fields),
            "clauses": [_clause_json(clause) for clause in self.clauses],
        }

    @property
    def fingerprint(self) -> str:
        return sha256_text(canonical_json(self.to_json()))


@dataclass(frozen=True, slots=True)
class QueryRequest:
    query: str
    mode: SearchMode = SearchMode.AUTO
    limit: int = 50
    cursor: str | None = None
    fields: tuple[str, ...] = ()
    generation_id: str | None = None
    allow_partial: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.query, str):
            raise ContractError("invalid_query", "query must be a string")
        object.__setattr__(self, "mode", SearchMode(self.mode))
        object.__setattr__(self, "fields", tuple(self.fields))
        if len(self.query.encode("utf-8")) > MAX_QUERY_BYTES:
            raise ContractError("query_too_large", "query exceeds the byte limit")
        if self.limit < 1 or self.limit > MAX_PAGE_SIZE:
            raise ContractError("invalid_limit", f"limit must be between 1 and {MAX_PAGE_SIZE}")


@dataclass(frozen=True, slots=True)
class SearchResult:
    occurrence_id: str
    canonical_record_id: str
    import_id: str
    row_ordinal: int
    display_values: tuple[tuple[str, str], ...]
    match_tier: str | None = None
    matched_fields: tuple[str, ...] = ()
    match_reasons: tuple[str, ...] = ()
    source_label: str | None = None

    def to_json(self) -> dict[str, Any]:
        result = {
            "occurrence_id": self.occurrence_id,
            "canonical_record_id": self.canonical_record_id,
            "import_id": self.import_id,
            "row_ordinal": self.row_ordinal,
            "display_values": dict(self.display_values),
        }
        if self.match_tier is not None:
            result["match_tier"] = self.match_tier
        if self.matched_fields:
            result["matched_fields"] = list(self.matched_fields)
        if self.match_reasons:
            result["match_reasons"] = list(self.match_reasons)
        if self.source_label is not None:
            result["source_label"] = self.source_label
        return result


@dataclass(frozen=True, slots=True)
class SearchResponse:
    generation_id: str | None
    results: tuple[SearchResult, ...] = ()
    next_cursor: str | None = None
    has_more: bool = False
    total: int | None = None
    count_mode: str | None = None
    complete: bool = True
    availability: Availability = Availability.READY
    error_code: str | None = None
    error_message: str | None = None
    plan: QueryPlan | None = None
    plan_evidence: dict[str, Any] | None = None

    def to_json(self) -> dict[str, Any]:
        if self.complete:
            status = "complete"
        elif self.error_code and self.availability is Availability.READY:
            status = "error"
        else:
            status = self.availability.value
        result: dict[str, Any] = {
            "status": status,
            "complete": self.complete,
            "availability": self.availability.value,
            "generation_id": self.generation_id,
            "results": [item.to_json() for item in self.results],
            "next_cursor": self.next_cursor,
            "has_more": self.has_more,
            "total": self.total,
        }
        if self.count_mode is not None:
            result["count_mode"] = self.count_mode
        if self.plan is not None:
            result["plan_fingerprint"] = self.plan.fingerprint
            result["mode"] = self.plan.mode.value
        if self.plan_evidence is not None:
            result["plan_evidence"] = self.plan_evidence
        if self.error_code is not None:
            result["error"] = {
                "code": self.error_code,
                "message": self.error_message or self.error_code,
            }
        return result
