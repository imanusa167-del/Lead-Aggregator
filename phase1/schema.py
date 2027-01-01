from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import datetime
from typing import Iterable

from phase0.contract import FieldSpec, FieldValue, Presence, SchemaView
from phase0.planner import normalize_text

from .errors import IngestError
from .ids import canonical_json, sha256_json


_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")
_PHONE = re.compile(r"^\+?[\d\s().-]{7,}$")
_YEAR = re.compile(r"^(?:18|19|20|21)\d{2}$")
_DATE = re.compile(r"^(?:0[1-9]|[12]\d|3[01])[./-](?:0[1-9]|1[0-2])[./-]\d{4}$")


@dataclass(frozen=True, slots=True)
class SchemaDescriptor:
    """Immutable schema plus the parser semantics that produced it."""

    schema_fp: str
    view: SchemaView
    parser_profile: str = "csv-rfc4180-v1"
    encoding: str = "utf-8"
    delimiter: str = ","
    null_policy: str = "backslash-n-null-v1"

    def to_json(self) -> dict[str, object]:
        return {
            "schema_fp": self.schema_fp,
            "fields": self.view.to_json()["fields"],
            "parser_profile": self.parser_profile,
            "encoding": self.encoding,
            "delimiter": self.delimiter,
            "null_policy": self.null_policy,
        }

    @classmethod
    def from_json(cls, value: dict[str, object]) -> "SchemaDescriptor":
        view = SchemaView(
            tuple(FieldSpec.from_json(item) for item in value.get("fields", ()))
        )
        return cls(
            schema_fp=str(value["schema_fp"]),
            view=view,
            parser_profile=str(value.get("parser_profile", "csv-rfc4180-v1")),
            encoding=str(value.get("encoding", "utf-8")),
            delimiter=str(value.get("delimiter", ",")),
            null_policy=str(value.get("null_policy", "backslash-n-null-v1")),
        )

    @classmethod
    def from_headers(
        cls,
        headers: Iterable[str],
        *,
        parser_profile: str,
        encoding: str,
        delimiter: str,
    ) -> "SchemaDescriptor":
        normalized: list[str] = []
        seen: dict[str, int] = {}
        for raw in headers:
            name = str(raw).strip()
            if not name:
                raise IngestError("invalid_schema", "header names must not be empty")
            key = normalize_text(name)
            count = seen.get(key, 0) + 1
            seen[key] = count
            if count > 1:
                name = f"{name} #{count}"
            normalized.append(name)

        fields = tuple(_field_spec(name) for name in normalized)
        view = SchemaView(fields)
        descriptor_without_fp = {
            "fields": view.to_json()["fields"],
            "parser_profile": parser_profile,
            "encoding": encoding,
            "delimiter": delimiter,
            "null_policy": "backslash-n-null-v1",
        }
        schema_fp = f"schema-{sha256_json(descriptor_without_fp)[:32]}"
        return cls(
            schema_fp=schema_fp,
            view=view,
            parser_profile=parser_profile,
            encoding=encoding,
            delimiter=delimiter,
        )


def _field_spec(name: str) -> FieldSpec:
    """Infer only conservative, deterministic profiles from a header label."""

    key = re.sub(r"[^0-9a-zа-яё]+", "_", normalize_text(name)).strip("_")
    if (
        "email" in key
        or key in {"mail", "e_mail", "почта", "электронная_почта"}
    ):
        role, profile = "email", "email"
        modes = ("exact", "auto", "token", "prefix")
    elif (
        "phone" in key
        or "tel" in key
        or "mobile" in key
        or key in {"телефон", "тел", "мобильный", "мобильный_телефон"}
    ):
        role, profile = "phone", "phone"
        modes = ("exact", "auto", "token", "prefix")
    elif key in {
        "дата_рождения",
        "дата_выдачи_паспорта",
        "birth_date",
        "date_of_birth",
        "dob",
        "issue_date",
        "passport_issue_date",
    }:
        role = "birth_date" if "рождения" in key or "birth" in key or key == "dob" else "issue_date"
        profile = "date"
        modes = ("exact", "auto", "token", "prefix")
    elif key in {
        "место_рождения",
        "birth_place",
        "birthplace",
    }:
        role, profile = "birth_place", "text"
        modes = ("token", "prefix", "auto")
    elif key in {
        "серия_и_номер_паспорта",
        "номер_паспорта",
        "passport",
        "passport_number",
        "passport_id",
    }:
        role, profile = "passport_number", "identifier"
        modes = ("exact", "auto", "token", "prefix")
    elif key in {
        "инн",
        "inn",
        "tax_id",
        "taxpayer_id",
        "налоговый_номер",
    }:
        role, profile = "tax_id", "identifier"
        modes = ("exact", "auto", "token", "prefix")
    elif key in {
        "код_подразделения_мвд",
        "код_подразделения",
        "division_code",
        "department_code",
    }:
        role, profile = "division_code", "identifier"
        modes = ("exact", "auto", "token", "prefix")
    elif key in {
        "кем_выдан_паспорт",
        "орган_выдавший_паспорт",
        "passport_issuer",
        "issuer",
    }:
        role, profile = "issuer", "text"
        modes = ("token", "prefix", "auto")
    elif key in {"адрес", "address", "адрес_проживания", "residence_address"}:
        role, profile = "address", "text"
        modes = ("token", "prefix", "auto")
    elif (
        key in {"id", "uid", "uuid", "external_id", "client_id", "lead_id"}
        or key.endswith("_id")
    ):
        role, profile = "identifier", "identifier"
        modes = ("exact", "auto", "token", "prefix")
    elif "year" in key or key in {"birth_year", "year"}:
        role, profile = "year", "year"
        modes = ("exact", "auto", "token", "prefix")
    elif (
        "city" in key
        or "town" in key
        or "location" in key
        or key in {"город", "город_проживания"}
    ):
        role, profile = "city", "city"
        modes = ("exact", "auto", "token", "prefix")
    elif (
        "name" in key
        or "fio" in key
        or key in {"фио", "имя", "полное_имя"}
        or "person" in key
    ):
        role, profile = "name", "text"
        modes = ("token", "prefix", "auto")
    elif "note" in key or "comment" in key or "description" in key:
        role, profile = "notes", "text"
        modes = ("token", "prefix", "auto")
    else:
        role, profile = "text", "text"
        modes = ("token", "prefix", "auto")

    field_id = f"field-{sha256_json({'name': normalize_text(name), 'role': role, 'profile': profile})[:24]}"
    return FieldSpec(
        field_id=field_id,
        name=name,
        role=role,
        exact_profile=profile if profile != "text" else None,
        searchable_modes=modes,
    )


def make_field_value(
    raw: str | None,
    field: FieldSpec,
    *,
    backslash_n_is_null: bool = True,
) -> FieldValue:
    return FieldValue.from_json(
        make_field_value_json(
            raw,
            field,
            backslash_n_is_null=backslash_n_is_null,
        )
    )


def make_field_value_json(
    raw: str | None,
    field: FieldSpec,
    *,
    backslash_n_is_null: bool = True,
) -> dict[str, str]:
    if raw is None:
        return {"presence": Presence.MISSING.value}
    if raw == "":
        return {"presence": Presence.EMPTY.value, "raw": "", "display": ""}
    if backslash_n_is_null and raw == r"\N":
        return {"presence": Presence.NULL.value}
    if raw.casefold() == "null":
        return {
            "presence": Presence.LITERAL_NULL.value,
            "raw": raw,
            "display": raw,
        }

    profile = (field.exact_profile or "").casefold()
    if profile == "email" and not _EMAIL.fullmatch(raw.strip()):
        return {
            "presence": Presence.INVALID.value,
            "raw": raw,
            "display": raw,
            "diagnostic": "invalid_email",
        }
    if profile == "phone" and not _PHONE.fullmatch(raw.strip()):
        return {
            "presence": Presence.INVALID.value,
            "raw": raw,
            "display": raw,
            "diagnostic": "invalid_phone",
        }
    if profile == "year" and not _YEAR.fullmatch(raw.strip()):
        return {
            "presence": Presence.INVALID.value,
            "raw": raw,
            "display": raw,
            "diagnostic": "invalid_year",
        }
    normalized_date = raw.strip().replace("-", ".").replace("/", ".")
    valid_date = _DATE.fullmatch(raw.strip()) and _valid_calendar_date(normalized_date)
    if profile == "date" and not valid_date:
        return {
            "presence": Presence.INVALID.value,
            "raw": raw,
            "display": raw,
            "diagnostic": "invalid_date",
        }
    return {"presence": Presence.VALUE.value, "raw": raw, "display": raw}


def _valid_calendar_date(value: str) -> bool:
    try:
        datetime.strptime(value, "%d.%m.%Y")
    except ValueError:
        return False
    return True
