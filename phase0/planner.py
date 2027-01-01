from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass
from functools import lru_cache

from .contract import (
    ContractError,
    ExactClause,
    FieldSpec,
    PrefixClause,
    QueryPlan,
    QueryRequest,
    SchemaView,
    SearchMode,
    TextClause,
    YearClause,
    CityClause,
)


_FIELD_TERM = re.compile(r"(?P<field>[\w.-]+):(?P<value>\"[^\"]*\"|\S+)", re.UNICODE)
_YEAR = re.compile(r"^(?:18|19|20|21)\d{2}$")
_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_PHONE = re.compile(r"^\+?[\d\s().-]{7,}$", re.UNICODE)
_EMAIL_SPAN = re.compile(r"[^@\s]+@[^@\s]+\.[^@\s]+")
_PHONE_SPAN = re.compile(r"\+?[\d][\d\s().-]{6,}\d", re.UNICODE)
_DATE_SPAN = re.compile(
    r"(?<!\d)(?:0[1-9]|[12]\d|3[01])[./-](?:0[1-9]|1[0-2])[./-]\d{4}(?!\d)"
)
_ASCII_TOKEN_RE = re.compile(r"[A-Za-z0-9]+")
_UNICODE_TOKEN_RE = re.compile(r"[^\W_]+", re.UNICODE)
_SAFE_LATIN_CYRILLIC_RE = re.compile(r"^[\x00-\x02FF\u0400-\u052F]*$")
_CONNECTORS = {"год", "года", "year", "years"}
_TOKEN_MARKERS = ("CJK", "HIRAGANA", "KATAKANA", "HANGUL")


@lru_cache(maxsize=8192)
def _unicode_category(value: str) -> str:
    return unicodedata.category(value)


@lru_cache(maxsize=8192)
def _is_token_break_char(value: str) -> bool:
    name = unicodedata.name(value, "")
    return any(marker in name for marker in _TOKEN_MARKERS)


def _safe_latin_cyrillic_token_text(value: str) -> bool:
    """Gate a fast path for common no-mark Latin/Cyrillic text."""

    return bool(_SAFE_LATIN_CYRILLIC_RE.fullmatch(value))


def normalize_text(value: str) -> str:
    """Versioned free-text profile used by the deterministic planner."""

    return unicodedata.normalize("NFC", value).casefold()


@lru_cache(maxsize=32768)
def tokenize_text(value: str) -> tuple[str, ...]:
    """Tokenize letters/numbers while keeping CJK characters searchable."""

    normalized = normalize_text(value)
    if normalized.isascii():
        return tuple(_ASCII_TOKEN_RE.findall(normalized))
    if _safe_latin_cyrillic_token_text(normalized):
        return tuple(_UNICODE_TOKEN_RE.findall(normalized))
    tokens: list[str] = []
    current: list[str] = []

    def flush() -> None:
        if current:
            tokens.append("".join(current))
            current.clear()

    for char in normalized:
        category = _unicode_category(char)
        if category.startswith(("L", "N", "M")):
            if _is_token_break_char(char):
                flush()
                tokens.append(char)
            else:
                current.append(char)
        else:
            flush()
    flush()
    return tuple(token for token in tokens if token)


@lru_cache(maxsize=32768)
def tokenize_text_set(value: str) -> frozenset[str]:
    return frozenset(tokenize_text(value))


@lru_cache(maxsize=32768)
def exact_key(profile: str, value: str) -> str:
    profile = profile.casefold()
    if profile == "email":
        if "@" not in value:
            return value
        local, domain = value.rsplit("@", 1)
        return f"{local}@{normalize_text(domain)}"
    if profile == "phone":
        digits = "".join(
            str(unicodedata.digit(char))
            for char in value
            if char.isdigit()
        )
        return ("+" if value.lstrip().startswith("+") else "") + digits
    if profile in {"year", "integer"}:
        return value.strip()
    if profile == "date":
        return re.sub(r"[-/]", ".", value.strip())
    if profile == "city":
        return normalize_text(value).strip()
    if profile == "domain":
        return normalize_text(value).strip().rstrip(".")
    if profile == "text":
        return normalize_text(value).strip()
    return value


@dataclass(frozen=True, slots=True)
class QueryPlanner:
    schema: SchemaView

    def _resolve_fields(
        self,
        names: tuple[str, ...],
        *,
        profile: str | None = None,
        mode: SearchMode | None = None,
    ) -> tuple[FieldSpec, ...]:
        if names:
            return tuple(self.schema.resolve(name) for name in names)
        if profile is not None:
            fields = self.schema.fields_for_profile(profile)
        elif mode is not None:
            fields = self.schema.searchable(mode)
        else:
            fields = self.schema.fields
        if not fields:
            raise ContractError("field_not_available", "no searchable field is available")
        return fields

    @staticmethod
    def _field_names(fields: tuple[FieldSpec, ...]) -> tuple[str, ...]:
        return tuple(field.name for field in fields)

    def _parse_fielded(self, raw: str) -> tuple[list[tuple[FieldSpec, str]], str]:
        fielded: list[tuple[FieldSpec, str]] = []
        spans: list[tuple[int, int]] = []
        for match in _FIELD_TERM.finditer(raw):
            field = self.schema.resolve(match.group("field"))
            value = match.group("value")
            if value.startswith('"') and value.endswith('"'):
                value = value[1:-1]
            fielded.append((field, value))
            spans.append(match.span())
        if not spans:
            return fielded, raw
        remaining = raw
        for start, end in reversed(spans):
            remaining = remaining[:start] + " " + remaining[end:]
        return fielded, remaining

    def _auto(self, request: QueryRequest) -> QueryPlan:
        fielded, remaining = self._parse_fielded(request.query)
        clauses = []
        for field, value in fielded:
            profile = field.exact_profile
            if profile in {
                "email",
                "phone",
                "domain",
                "identifier",
                "year",
                "date",
                "city",
            }:
                clauses.append(
                    ExactClause(
                        fields=(field.name,),
                        profile=profile,
                        value=exact_key(profile, value),
                    )
                )
            else:
                terms = tokenize_text(value)
                if terms:
                    clauses.append(TextClause(terms=terms, fields=(field.name,)))

        typed_fields = self.schema.fields
        year_fields = tuple(
            field
            for field in typed_fields
            if field.exact_profile == "year" or field.role in {"year", "birth_year", "date"}
        )
        date_fields = tuple(field for field in typed_fields if field.exact_profile == "date")
        email_fields = tuple(field for field in typed_fields if field.exact_profile == "email")
        phone_fields = tuple(field for field in typed_fields if field.exact_profile == "phone")

        typed_spans: list[tuple[int, int]] = []
        for match in _EMAIL_SPAN.finditer(remaining):
            if email_fields:
                clauses.append(
                    ExactClause(
                        fields=self._field_names(email_fields),
                        profile="email",
                        value=exact_key("email", match.group(0)),
                    )
                )
                typed_spans.append(match.span())
        for match in _PHONE_SPAN.finditer(remaining):
            if _DATE_SPAN.fullmatch(match.group(0)):
                continue
            if phone_fields:
                clauses.append(
                    ExactClause(
                        fields=self._field_names(phone_fields),
                        profile="phone",
                        value=exact_key("phone", match.group(0)),
                    )
                )
                typed_spans.append(match.span())
        for match in _DATE_SPAN.finditer(remaining):
            if date_fields:
                clauses.append(
                    ExactClause(
                        fields=self._field_names(date_fields),
                        profile="date",
                        value=exact_key("date", match.group(0)),
                    )
                )
                typed_spans.append(match.span())
        for start, end in reversed(typed_spans):
            remaining = remaining[:start] + " " + remaining[end:]

        raw_tokens = tokenize_text(remaining)
        consumed: set[int] = set()

        for index, token in enumerate(raw_tokens):
            if token in _CONNECTORS and index > 0 and _YEAR.match(raw_tokens[index - 1]):
                consumed.add(index)
                continue
            if _YEAR.match(token) and year_fields:
                clauses.append(
                    YearClause(
                        fields=self._field_names(year_fields),
                        year=int(token),
                    )
                )
                consumed.add(index)
                continue
            city_matches = [
                (field, canonical)
                for field, alias, canonical in self.schema.city_aliases()
                if normalize_text(alias) == token
            ]
            if len(city_matches) > 1:
                raise ContractError("ambiguous_city", f"ambiguous city token: {token}")
            if city_matches:
                field, canonical = city_matches[0]
                clauses.append(CityClause(fields=(field.name,), canonical=normalize_text(canonical)))
                consumed.add(index)

        text_terms = tuple(token for index, token in enumerate(raw_tokens) if index not in consumed)
        if text_terms:
            fields = self._resolve_fields(request.fields, mode=SearchMode.TOKEN)
            clauses.append(TextClause(terms=text_terms, fields=self._field_names(fields)))

        if not clauses:
            raise ContractError("no_search_terms", "query contains no searchable terms")
        return QueryPlan(
            mode=SearchMode.AUTO,
            raw_query=request.query,
            clauses=tuple(clauses),
            fields=request.fields,
        )

    def plan(self, request: QueryRequest) -> QueryPlan:
        mode = request.mode
        if mode is SearchMode.APPROXIMATE:
            raise ContractError("unsupported_mode", "approximate search is disabled in Phase 0")
        if not request.query.strip():
            raise ContractError("empty_query", "query must not be empty")

        if mode is SearchMode.AUTO:
            return self._auto(request)

        if mode is SearchMode.EXACT and not request.fields and not self.schema.searchable(mode):
            # A base with no typed fields (e.g. every header is '?') has no
            # exact-searchable field: fall back to raw exact over all fields.
            fields = tuple(self.schema.fields)
        else:
            fields = self._resolve_fields(request.fields, mode=mode)
        names = self._field_names(fields)
        if mode is SearchMode.EXACT:
            if len(request.query.split()) > 1 and not request.fields:
                raise ContractError("exact_field_required", "exact search requires an explicit field")
            profiles = {field.exact_profile for field in fields if field.exact_profile}
            if len(profiles) > 1:
                raise ContractError("exact_field_required", "exact search requires one typed field profile")
            # Untyped fields use the raw "text" profile: case-insensitive
            # full-value equality verified against the canonical payload.
            profile = next(iter(profiles)) if profiles else "text"
            return QueryPlan(
                mode=mode,
                raw_query=request.query,
                clauses=(ExactClause(names, profile, exact_key(profile, request.query)),),
                fields=request.fields,
            )

        tokens = tokenize_text(request.query)
        if not tokens:
            raise ContractError("no_search_terms", "query contains no searchable terms")
        if mode is SearchMode.TOKEN:
            return QueryPlan(
                mode=mode,
                raw_query=request.query,
                clauses=(TextClause(tokens, names),),
                fields=request.fields,
            )

        if len(tokens) != 1:
            raise ContractError("prefix_requires_one_term", "prefix search requires one term")
        prefix = tokens[0]
        if request.query.rstrip().endswith("*"):
            stripped = tokenize_text(request.query.rstrip()[:-1])
            if not stripped:
                raise ContractError("no_search_terms", "prefix contains no searchable term")
            prefix = stripped[0]
        return QueryPlan(
            mode=mode,
            raw_query=request.query,
            clauses=(PrefixClause(names, prefix),),
            fields=request.fields,
        )
