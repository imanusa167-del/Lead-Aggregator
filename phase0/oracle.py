from __future__ import annotations

import base64
import hashlib
import hmac
import json
import re
import unicodedata
from dataclasses import dataclass

from .contract import (
    Availability,
    CityClause,
    ContractError,
    Corpus,
    ExactClause,
    FieldValue,
    Presence,
    PrefixClause,
    QueryPlan,
    QueryRequest,
    Record,
    SearchMode,
    SearchResponse,
    SearchResult,
    TextClause,
    YearClause,
    canonical_json,
)


_REF_YEAR = re.compile(r"^(?:18|19|20|21)\d{2}$")
_REF_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_REF_PHONE = re.compile(r"^\+?[\d\s().-]{7,}$", re.UNICODE)
_REF_EMAIL_SPAN = re.compile(r"[^@\s]+@[^@\s]+\.[^@\s]+")
_REF_PHONE_SPAN = re.compile(r"\+?[\d][\d\s().-]{6,}\d", re.UNICODE)
_REF_FIELD_TERM = re.compile(r"(?P<field>[\w.-]+):(?P<value>\"[^\"]*\"|\S+)", re.UNICODE)
_REF_CONNECTORS = {"год", "года", "year", "years"}


def _ref_text(value: str) -> str:
    return unicodedata.normalize("NFC", value).casefold()


def _ref_tokens(value: str) -> tuple[str, ...]:
    # This is intentionally independent from phase0.planner.  The oracle
    # must be able to catch a planner normalization mistake later.
    normalized = _ref_text(value)
    result: list[str] = []
    current: list[str] = []
    for char in normalized:
        category = unicodedata.category(char)
        if category.startswith(("L", "N", "M")):
            name = unicodedata.name(char, "")
            if any(marker in name for marker in ("CJK", "HIRAGANA", "KATAKANA", "HANGUL")):
                if current:
                    result.append("".join(current))
                    current.clear()
                result.append(char)
            else:
                current.append(char)
        elif current:
            result.append("".join(current))
            current.clear()
    if current:
        result.append("".join(current))
    return tuple(token for token in result if token)


def _ref_exact(profile: str, value: str) -> str:
    profile = profile.casefold()
    if profile == "email" and "@" in value:
        local, domain = value.rsplit("@", 1)
        return f"{local}@{_ref_text(domain)}"
    if profile == "phone":
        digits = "".join(
            str(unicodedata.digit(char))
            for char in value
            if char.isdigit()
        )
        return ("+" if value.lstrip().startswith("+") else "") + digits
    if profile == "domain":
        return _ref_text(value).strip().rstrip(".")
    if profile in {"city", "text"}:
        return _ref_text(value).strip()
    if profile == "year":
        return value.strip()
    return value


def _ref_display(value: FieldValue) -> str | None:
    if value.presence in {Presence.MISSING, Presence.NULL}:
        return None
    return value.display if value.display is not None else value.raw


@dataclass(frozen=True, slots=True)
class _Snapshot:
    generation_id: str
    visible_ids: frozenset[str]


class _CursorCodec:
    """Test-only opaque cursor codec; production keys must be injected later."""

    def __init__(self, secret: bytes):
        self._secret = secret

    def encode(self, payload: dict[str, object]) -> str:
        body = canonical_json(payload).encode("utf-8")
        tag = hmac.new(self._secret, body, hashlib.sha256).digest()
        return ".".join(
            (
                base64.urlsafe_b64encode(body).decode("ascii").rstrip("="),
                base64.urlsafe_b64encode(tag).decode("ascii").rstrip("="),
            )
        )

    def decode(self, value: str) -> dict[str, object]:
        try:
            body_part, tag_part = value.split(".", 1)
            body = base64.urlsafe_b64decode(body_part + "=" * (-len(body_part) % 4))
            tag = base64.urlsafe_b64decode(tag_part + "=" * (-len(tag_part) % 4))
            expected = hmac.new(self._secret, body, hashlib.sha256).digest()
            if not hmac.compare_digest(tag, expected):
                raise ValueError("cursor signature mismatch")
            payload = json.loads(body.decode("utf-8"))
            if not isinstance(payload, dict) or payload.get("v") != 1:
                raise ValueError("unsupported cursor")
            if not isinstance(payload.get("generation_id"), str):
                raise ValueError("cursor generation is invalid")
            if not isinstance(payload.get("query_fingerprint"), str):
                raise ValueError("cursor query fingerprint is invalid")
            if not isinstance(payload.get("limit"), int):
                raise ValueError("cursor limit is invalid")
            last_key = payload.get("last_key")
            if (
                not isinstance(last_key, list)
                or len(last_key) != 3
                or not isinstance(last_key[0], int)
                or not isinstance(last_key[1], int)
                or not isinstance(last_key[2], str)
            ):
                raise ValueError("cursor sort key is invalid")
            return payload
        except Exception as exc:
            raise ContractError("invalid_cursor", "cursor is invalid") from exc


class ReferenceOracle:
    """Independent O(N) semantic oracle over immutable logical snapshots."""

    def __init__(self, corpus: Corpus, *, secret: bytes = b"phase0-oracle-key"):
        self.corpus = corpus
        self._records = {record.occurrence_id: record for record in corpus.records}
        self._sequence = corpus.import_sequences
        self._snapshots: dict[str, _Snapshot] = {}
        self._current = "gen-0001"
        self._cursor = _CursorCodec(secret)
        self._publish(self._current, frozenset(self._records))

    @property
    def current_generation(self) -> str:
        return self._current

    @property
    def generations(self) -> tuple[str, ...]:
        return tuple(self._snapshots)

    def _publish(self, generation_id: str, visible_ids: frozenset[str]) -> str:
        if generation_id in self._snapshots:
            raise ValueError("generation IDs cannot be reused")
        self._snapshots[generation_id] = _Snapshot(generation_id, visible_ids)
        self._current = generation_id
        return generation_id

    def _next_generation(self) -> str:
        return f"gen-{len(self._snapshots) + 1:04d}"

    def add_import(self, import_id: str) -> str:
        bundle = self.corpus.import_by_id(import_id)
        visible = set(self._snapshots[self._current].visible_ids)
        visible.update(record.occurrence_id for record in bundle.records)
        return self._publish(self._next_generation(), frozenset(visible))

    def delete_import(self, import_id: str) -> str:
        self.corpus.import_by_id(import_id)
        visible = frozenset(
            occurrence_id
            for occurrence_id in self._snapshots[self._current].visible_ids
            if self._records[occurrence_id].import_id != import_id
        )
        return self._publish(self._next_generation(), visible)

    def _resolve_fields(self, names: tuple[str, ...], profile: str | None = None) -> tuple[str, ...]:
        if names:
            return tuple(self.corpus.schema.resolve(name).name for name in names)
        if profile is not None:
            fields = self.corpus.schema.fields_for_profile(profile)
        else:
            fields = self.corpus.schema.fields
        return tuple(field.name for field in fields)

    def _reference_plan(self, request: QueryRequest) -> QueryPlan:
        """A reference parser kept independent from QueryPlanner."""

        if request.mode is SearchMode.APPROXIMATE:
            raise ContractError("unsupported_mode", "approximate search is disabled in Phase 0")
        if not request.query.strip():
            raise ContractError("empty_query", "query must not be empty")
        if request.mode is SearchMode.EXACT:
            fields = self._resolve_fields(request.fields)
            profiles = {
                self.corpus.schema.resolve(name).exact_profile
                for name in fields
                if self.corpus.schema.resolve(name).exact_profile
            }
            if len(profiles) != 1:
                raise ContractError("exact_field_required", "exact search requires one typed field profile")
            profile = next(iter(profiles))
            return QueryPlan(
                request.mode,
                request.query,
                (ExactClause(fields, profile, _ref_exact(profile, request.query)),),
                request.fields,
            )
        if request.mode is SearchMode.TOKEN:
            fields = self._resolve_fields(request.fields)
            terms = _ref_tokens(request.query)
            if not terms:
                raise ContractError("no_search_terms", "query contains no searchable terms")
            return QueryPlan(request.mode, request.query, (TextClause(terms, fields),), request.fields)
        if request.mode is SearchMode.PREFIX:
            fields = self._resolve_fields(request.fields)
            terms = _ref_tokens(request.query.rstrip().removesuffix("*"))
            if len(terms) != 1:
                raise ContractError("prefix_requires_one_term", "prefix search requires one term")
            return QueryPlan(
                request.mode,
                request.query,
                (PrefixClause(fields, terms[0]),),
                request.fields,
            )

        fielded: list[tuple[str, str]] = []
        spans: list[tuple[int, int]] = []
        for match in _REF_FIELD_TERM.finditer(request.query):
            field = self.corpus.schema.resolve(match.group("field"))
            value = match.group("value")
            if value.startswith('"') and value.endswith('"'):
                value = value[1:-1]
            fielded.append((field.name, value))
            spans.append(match.span())
        remaining = request.query
        for start, end in reversed(spans):
            remaining = remaining[:start] + " " + remaining[end:]

        clauses = []
        for field_name, value in fielded:
            field = self.corpus.schema.resolve(field_name)
            if field.exact_profile in {"email", "phone", "domain", "identifier", "city", "year"}:
                clauses.append(
                    ExactClause(
                        (field.name,),
                        field.exact_profile,
                        _ref_exact(field.exact_profile, value),
                    )
                )
            else:
                terms = _ref_tokens(value)
                if terms:
                    clauses.append(TextClause(terms, (field.name,)))

        year_fields = tuple(
            field.name
            for field in self.corpus.schema.fields
            if field.exact_profile == "year" or field.role in {"year", "birth_year", "date"}
        )
        email_fields = tuple(
            field.name for field in self.corpus.schema.fields if field.exact_profile == "email"
        )
        phone_fields = tuple(
            field.name for field in self.corpus.schema.fields if field.exact_profile == "phone"
        )

        typed_spans: list[tuple[int, int]] = []
        for match in _REF_EMAIL_SPAN.finditer(remaining):
            if email_fields:
                clauses.append(
                    ExactClause(
                        email_fields,
                        "email",
                        _ref_exact("email", match.group(0)),
                    )
                )
                typed_spans.append(match.span())
        for match in _REF_PHONE_SPAN.finditer(remaining):
            if phone_fields:
                clauses.append(
                    ExactClause(
                        phone_fields,
                        "phone",
                        _ref_exact("phone", match.group(0)),
                    )
                )
                typed_spans.append(match.span())
        for start, end in reversed(typed_spans):
            remaining = remaining[:start] + " " + remaining[end:]

        tokens = _ref_tokens(remaining)
        used: set[int] = set()
        for index, token in enumerate(tokens):
            if token in _REF_CONNECTORS and index > 0 and _REF_YEAR.match(tokens[index - 1]):
                used.add(index)
            elif _REF_YEAR.match(token) and year_fields:
                clauses.append(YearClause(year_fields, int(token)))
                used.add(index)
            else:
                matches = [
                    (field.name, canonical)
                    for field, alias, canonical in self.corpus.schema.city_aliases()
                    if _ref_text(alias) == token
                ]
                if len(matches) > 1:
                    raise ContractError("ambiguous_city", f"ambiguous city token: {token}")
                if matches:
                    field_name, canonical = matches[0]
                    clauses.append(CityClause((field_name,), _ref_text(canonical)))
                    used.add(index)
        text_terms = tuple(token for index, token in enumerate(tokens) if index not in used)
        if text_terms:
            fields = self._resolve_fields(request.fields)
            clauses.append(TextClause(text_terms, fields))
        if not clauses:
            raise ContractError("no_search_terms", "query contains no searchable terms")
        return QueryPlan(SearchMode.AUTO, request.query, tuple(clauses), request.fields)

    def _matches_clause(self, record: Record, clause: object) -> bool:
        if isinstance(clause, TextClause):
            token_set: set[str] = set()
            for field in clause.fields:
                value = record.value(field)
                if value.presence in {Presence.VALUE, Presence.LITERAL_NULL} and value.raw is not None:
                    token_set.update(_ref_tokens(value.raw))
            return all(term in token_set for term in clause.terms)
        if isinstance(clause, ExactClause):
            for field in clause.fields:
                value = record.value(field)
                if value.presence is not Presence.VALUE or value.raw is None:
                    continue
                if _ref_exact(clause.profile, value.raw) == clause.value:
                    return True
            return False
        if isinstance(clause, PrefixClause):
            for field in clause.fields:
                value = record.value(field)
                if value.presence is not Presence.VALUE or value.raw is None:
                    continue
                if any(token.startswith(clause.prefix) for token in _ref_tokens(value.raw)):
                    return True
            return False
        if isinstance(clause, YearClause):
            for field in clause.fields:
                value = record.value(field)
                if value.presence is Presence.VALUE and value.raw is not None:
                    raw = value.raw.strip()
                    if _REF_YEAR.match(raw) and int(raw) == clause.year:
                        return True
            return False
        if isinstance(clause, CityClause):
            for field in clause.fields:
                value = record.value(field)
                if value.presence is not Presence.VALUE or value.raw is None:
                    continue
                if _ref_text(value.raw).strip() == clause.canonical:
                    return True
                for spec, alias, canonical in self.corpus.schema.city_aliases():
                    if spec.name == field and _ref_text(value.raw).strip() == _ref_text(alias):
                        if _ref_text(canonical) == clause.canonical:
                            return True
            return False
        raise TypeError(f"unsupported clause: {type(clause)!r}")

    def _sort_key(self, record: Record) -> tuple[int, int, str]:
        return (
            self._sequence.get(record.import_id, 0),
            record.row_ordinal,
            record.occurrence_id,
        )

    @staticmethod
    def _result(record: Record) -> SearchResult:
        values: list[tuple[str, str]] = []
        for name, value in record.fields:
            display = _ref_display(value)
            if display is not None:
                values.append((name, display))
        return SearchResult(
            occurrence_id=record.occurrence_id,
            canonical_record_id=record.canonical_record_id,
            import_id=record.import_id,
            row_ordinal=record.row_ordinal,
            display_values=tuple(values),
        )

    def search(self, request: QueryRequest) -> SearchResponse:
        try:
            plan = self._reference_plan(request)
        except ContractError as exc:
            availability = (
                Availability.SEARCH_UNAVAILABLE
                if exc.code in {"index_not_ready", "repair_required", "search_unavailable"}
                else Availability.READY
            )
            return SearchResponse(
                generation_id=None,
                complete=False,
                availability=availability,
                error_code=exc.code,
                error_message=exc.message,
            )

        cursor_payload: dict[str, object] | None = None
        generation_id = request.generation_id or self._current
        if request.cursor:
            try:
                cursor_payload = self._cursor.decode(request.cursor)
            except ContractError as exc:
                return SearchResponse(
                    generation_id=None,
                    complete=False,
                    availability=Availability.READY,
                    error_code=exc.code,
                    error_message=exc.message,
                    plan=plan,
                )
            generation_id = str(cursor_payload.get("generation_id", ""))
            if (
                cursor_payload.get("query_fingerprint") != plan.fingerprint
                or cursor_payload.get("limit") != request.limit
                or (request.generation_id and request.generation_id != generation_id)
            ):
                return SearchResponse(
                    generation_id=generation_id,
                    complete=False,
                    availability=Availability.READY,
                    error_code="cursor_mismatch",
                    error_message="cursor does not belong to this query",
                    plan=plan,
                )
        snapshot = self._snapshots.get(generation_id)
        if snapshot is None:
            return SearchResponse(
                generation_id=generation_id,
                complete=False,
                availability=Availability.SEARCH_UNAVAILABLE,
                error_code="cursor_expired" if request.cursor else "generation_unavailable",
                error_message="requested generation is not retained",
                plan=plan,
            )

        matches = [
            self._records[occurrence_id]
            for occurrence_id in snapshot.visible_ids
            if all(
                self._matches_clause(self._records[occurrence_id], clause)
                for clause in plan.clauses
            )
        ]
        matches.sort(key=self._sort_key)
        total = len(matches)
        start = 0
        if cursor_payload is not None:
            last_key = tuple(cursor_payload.get("last_key", ()))
            for index, record in enumerate(matches):
                if self._sort_key(record) > last_key:
                    start = index
                    break
            else:
                start = len(matches)
        page = matches[start:start + request.limit]
        has_more = start + len(page) < len(matches)
        next_cursor = None
        if has_more:
            next_cursor = self._cursor.encode(
                {
                    "v": 1,
                    "generation_id": generation_id,
                    "query_fingerprint": plan.fingerprint,
                    "limit": request.limit,
                    "last_key": list(self._sort_key(page[-1])),
                }
            )
        return SearchResponse(
            generation_id=generation_id,
            results=tuple(self._result(record) for record in page),
            next_cursor=next_cursor,
            has_more=has_more,
            total=total,
            complete=True,
            availability=Availability.READY,
            plan=plan,
        )

    def all_pages(self, request: QueryRequest) -> tuple[SearchResult, ...]:
        response = self.search(request)
        if not response.complete:
            return ()
        results = list(response.results)
        while response.next_cursor:
            response = self.search(
                QueryRequest(
                    query=request.query,
                    mode=request.mode,
                    limit=request.limit,
                    cursor=response.next_cursor,
                    fields=request.fields,
                    generation_id=request.generation_id,
                )
            )
            if not response.complete:
                raise ContractError(
                    response.error_code or "pagination_failed",
                    response.error_message or "",
                )
            results.extend(response.results)
        return tuple(results)
