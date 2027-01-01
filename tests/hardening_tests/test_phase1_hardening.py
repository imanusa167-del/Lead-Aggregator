from __future__ import annotations

import io
import json
import contextlib
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from phase0.contract import (
    Corpus,
    FieldSpec,
    FieldValue,
    ImportBundle,
    QueryRequest,
    Record,
    SchemaView,
    SearchMode,
)
from phase0.oracle import ReferenceOracle
from phase1.errors import IngestError, QuotaExceeded, StorageError
from phase1.store import Phase1Store


CONTACTS = (
    "external_id,email,name,city,birth_year,phone,notes\n"
    "00127,ivan@example.test,Тимур Васильевич,Moscow,1927,+7 (900) 000-00-01,Café 東京\n"
    "00128,maria@example.test,Мария Ли,Санкт-Петербург,1984,not-a-phone,\n"
).encode("utf-8")


def _reference_corpus() -> Corpus:
    schema = SchemaView(
        (
            FieldSpec("external-id", "external_id", "identifier", exact_profile="identifier"),
            FieldSpec("email", "email", "email", exact_profile="email"),
            FieldSpec("name", "name", "name", exact_profile="text"),
            FieldSpec("city", "city", "city", exact_profile="city"),
            FieldSpec("birth-year", "birth_year", "year", exact_profile="year"),
            FieldSpec("phone", "phone", "phone", exact_profile="phone"),
            FieldSpec("notes", "notes", "notes", exact_profile="text"),
        )
    )
    records = (
        Record(
            occurrence_id="oracle-0",
            canonical_record_id="canonical-0",
            import_id="imp-contacts",
            row_ordinal=1,
            schema_fp="schema-contacts",
            fields=(
                ("external_id", FieldValue("value", "00127")),
                ("email", FieldValue("value", "ivan@example.test")),
                ("name", FieldValue("value", "Тимур Васильевич")),
                ("city", FieldValue("value", "Moscow")),
                ("birth_year", FieldValue("value", "1927")),
                ("phone", FieldValue("value", "+7 (900) 000-00-01")),
                ("notes", FieldValue("value", "Café 東京")),
            ),
        ),
        Record(
            occurrence_id="oracle-1",
            canonical_record_id="canonical-1",
            import_id="imp-contacts",
            row_ordinal=2,
            schema_fp="schema-contacts",
            fields=(
                ("external_id", FieldValue("value", "00128")),
                ("email", FieldValue("value", "maria@example.test")),
                ("name", FieldValue("value", "Мария Ли")),
                ("city", FieldValue("value", "Санкт-Петербург")),
                ("birth_year", FieldValue("value", "1984")),
                ("phone", FieldValue("invalid", "not-a-phone")),
                ("notes", FieldValue("empty", "")),
            ),
        ),
    )
    bundle = ImportBundle(
        import_id="imp-contacts",
        source_id="src-contacts",
        source_label="contacts.csv",
        source_digest="sha256:test",
        schema_fp="schema-contacts",
        sequence=1,
        fields=schema,
        records=records,
    )
    return Corpus(
        corpus_id="hardening",
        version="1",
        schema=schema,
        imports=(bundle,),
    )


class Phase1HardeningTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.store = Phase1Store(self.temp_dir.name)
        self.extra_stores: list[Phase1Store] = []

    def tearDown(self) -> None:
        # create_app owns a second store for the same temporary root. Close
        # those cached readers before Windows removes the directory.
        for store in reversed(self.extra_stores):
            store.close()
        self.store.close()
        self.temp_dir.cleanup()

    def _import_contacts(self):
        return self.store.ingest(io.BytesIO(CONTACTS), "contacts.csv")

    def test_search_matches_independent_reference_oracle(self) -> None:
        self._import_contacts()
        compact_store = Phase1Store(
            Path(self.temp_dir.name) / "compact",
            storage_format="segments-v2",
        )
        try:
            compact_store.ingest(io.BytesIO(CONTACTS), "contacts.csv")
            corpus = _reference_corpus()
            oracle = ReferenceOracle(corpus)
            cases = (
                QueryRequest("ivan@example.test", SearchMode.EXACT, fields=("email",)),
                QueryRequest("+7 (900) 000-00-01", SearchMode.EXACT, fields=("phone",)),
                QueryRequest("00127", SearchMode.EXACT, fields=("external_id",)),
                QueryRequest("Тимур Васильевич", SearchMode.TOKEN, fields=("name",)),
                QueryRequest("Тимур 1927", SearchMode.AUTO),
                QueryRequest("Тимур*", SearchMode.PREFIX, fields=("name",)),
                QueryRequest("東京", SearchMode.TOKEN, fields=("notes",)),
            )
            for store_name, store in (
                ("sqlite-v3", self.store),
                ("compact-v4", compact_store),
            ):
                for request in cases:
                    with self.subTest(
                        store=store_name,
                        query=request.query,
                        mode=request.mode.value,
                    ):
                        expected = oracle.search(request)
                        actual = store.search(request)
                        self.assertTrue(actual.complete, actual.to_json())
                        expected_rows = [
                            next(
                                record.row_ordinal - 1
                                for record in corpus.records
                                if record.occurrence_id == item.occurrence_id
                            )
                            for item in expected.results
                        ]
                        self.assertEqual(
                            [item.row_ordinal for item in actual.results],
                            expected_rows,
                        )
        finally:
            compact_store.close()

    def test_cursor_tampering_and_expiry_fail_closed(self) -> None:
        self.store.ingest(
            io.BytesIO(
                b"email,name\n"
                b"duplicate@example.test,one\n"
                b"duplicate@example.test,two\n"
            ),
            "duplicates.csv",
        )
        first = self.store.search(
            QueryRequest(
                "duplicate@example.test",
                SearchMode.EXACT,
                fields=("email",),
                limit=1,
            )
        )
        self.assertTrue(first.next_cursor)
        tampered = first.next_cursor[:-1] + (
            "A" if first.next_cursor[-1] != "A" else "B"
        )
        invalid = self.store.search(
            QueryRequest(
                "duplicate@example.test",
                SearchMode.EXACT,
                fields=("email",),
                limit=1,
                cursor=tampered,
            )
        )
        self.assertFalse(invalid.complete)
        self.assertEqual(invalid.error_code, "invalid_cursor")

        with patch("phase1.cursor.time.time", return_value=10**12):
            expired = self.store.search(
                QueryRequest(
                    "duplicate@example.test",
                    SearchMode.EXACT,
                    fields=("email",),
                    limit=1,
                    cursor=first.next_cursor,
                )
            )
        self.assertFalse(expired.complete)
        self.assertEqual(expired.error_code, "cursor_expired")

    def test_payload_corruption_is_not_reported_as_empty_search(self) -> None:
        self._import_contacts()
        pointer = json.loads(
            (Path(self.temp_dir.name) / "CURRENT").read_text(encoding="utf-8")
        )
        generation_dir = (
            Path(self.temp_dir.name)
            / "generations"
            / pointer["generation_id"]
        )
        manifest = json.loads(
            (generation_dir / "manifest.json").read_text(encoding="utf-8")
        )
        payload = (
            Path(self.temp_dir.name) / manifest["files"][0]["path"]
        )
        data = bytearray(payload.read_bytes())
        data[-1] ^= 0x01
        payload.write_bytes(data)

        broken = Phase1Store(self.temp_dir.name)
        try:
            self.assertEqual(broken.readiness()["status"], "repair_required")
            response = broken.search(QueryRequest("ivan@example.test"))
            self.assertFalse(response.complete)
            self.assertEqual(response.error_code, "repair_required")
        finally:
            broken.close()

    def test_index_corruption_is_not_reported_as_empty_search(self) -> None:
        self._import_contacts()
        pointer = json.loads(
            (Path(self.temp_dir.name) / "CURRENT").read_text(encoding="utf-8")
        )
        generation_dir = (
            Path(self.temp_dir.name)
            / "generations"
            / pointer["generation_id"]
        )
        manifest = json.loads(
            (generation_dir / "manifest.json").read_text(encoding="utf-8")
        )
        index = (
            Path(self.temp_dir.name) / manifest["files"][1]["path"]
        )
        data = bytearray(index.read_bytes())
        data[-1] ^= 0x01
        index.write_bytes(data)

        broken = Phase1Store(self.temp_dir.name)
        try:
            self.assertEqual(broken.readiness()["status"], "repair_required")
            response = broken.search(QueryRequest("ivan@example.test"))
            self.assertFalse(response.complete)
            self.assertEqual(response.error_code, "repair_required")
        finally:
            broken.close()

    def test_publication_failure_restores_the_previous_serving_snapshot(self) -> None:
        first = self._import_contacts()
        pointer_path = Path(self.temp_dir.name) / "CURRENT"
        previous_pointer = pointer_path.read_bytes()
        with patch.object(
            self.store.catalog,
            "publish_generation",
            side_effect=StorageError(
                "catalog_publish_failed", "injected publication failure"
            ),
        ):
            with self.assertRaises(StorageError):
                self.store.ingest(
                    io.BytesIO(b"email,name\nnew@example.test,New\n"),
                    "new.csv",
                )

        self.assertEqual(pointer_path.read_bytes(), previous_pointer)
        response = self.store.search(
            QueryRequest(
                "ivan@example.test",
                SearchMode.EXACT,
                fields=("email",),
            )
        )
        self.assertEqual([item.import_id for item in response.results], [first.import_id])
        self.assertEqual(self.store.readiness()["status"], "ready")

    def test_pointer_write_failure_restores_the_previous_serving_snapshot(self) -> None:
        first = self._import_contacts()
        pointer_path = Path(self.temp_dir.name) / "CURRENT"
        previous_pointer = pointer_path.read_bytes()
        with patch.object(
            self.store.manager,
            "_write_pointer",
            side_effect=OSError("injected CURRENT write failure"),
        ):
            with self.assertRaises(StorageError):
                self.store.ingest(
                    io.BytesIO(b"email,name\nnew@example.test,New\n"),
                    "new.csv",
                )

        self.assertEqual(pointer_path.read_bytes(), previous_pointer)
        response = self.store.search(
            QueryRequest(
                "ivan@example.test",
                SearchMode.EXACT,
                fields=("email",),
            )
        )
        self.assertEqual([item.import_id for item in response.results], [first.import_id])
        self.assertEqual(self.store.readiness()["status"], "ready")

    def test_quota_failure_after_a_published_import_has_no_serving_side_effect(self) -> None:
        first = self._import_contacts()
        baseline = self.store.verify()["ledger"]["total_allocated_bytes"]
        self.store.quota_bytes = baseline + 1

        with self.assertRaises(QuotaExceeded):
            self.store.ingest(
                io.BytesIO(b"email,name\nnew@example.test,New\n"),
                "new.csv",
            )

        response = self.store.search(
            QueryRequest(
                "ivan@example.test",
                SearchMode.EXACT,
                fields=("email",),
            )
        )
        self.assertEqual([item.import_id for item in response.results], [first.import_id])
        self.assertEqual(self.store.readiness()["status"], "ready")

    def test_http_health_readiness_upload_and_search(self) -> None:
        try:
            from phase1.http import create_app
        except ModuleNotFoundError as exc:
            if exc.name == "flask":
                self.skipTest("Flask is not installed in this test environment")
            raise
        app = create_app(self.temp_dir.name)
        self.extra_stores.append(app.extensions["phase1_store"])
        client = app.test_client()
        self.assertEqual(client.get("/api/healthz").status_code, 200)
        self.assertEqual(client.get("/api/readyz").status_code, 503)

        upload = client.post(
            "/api/upload",
            data={"file": (io.BytesIO(CONTACTS), "contacts.csv")},
            content_type="multipart/form-data",
        )
        self.assertEqual(upload.status_code, 200, upload.get_json())
        self.assertEqual(client.get("/api/readyz").status_code, 200)

        search = client.get(
            "/api/search",
            query_string={
                "q": "ivan@example.test",
                "mode": "exact",
                "fields": "email",
            },
        )
        self.assertEqual(search.status_code, 200, search.get_json())
        self.assertEqual(len(search.get_json()["results"]), 1)

    def test_cp1251_semicolon_csv_without_bom_is_detected(self) -> None:
        source = (
            "ФИО;Дата рождения;Место рождения;Телефон;"
            "Серия и номер паспорта;Дата выдачи паспорта;"
            "Кем выдан паспорт;Код подразделения МВД;ИНН;Адрес\n"
            "Иван Иванов;05.06.1998;Москва;79000000000;"
            "1234567890;10.07.2018;Орган;380-017;123456789012;Москва\n"
        ).encode("cp1251")
        imported = self.store.ingest(io.BytesIO(source), "russian-export.csv")
        self.assertEqual(imported.records_count, 1)

        reader = self.store.manager.open()
        try:
            descriptor = next(iter(reader.schemas.values()))
            self.assertEqual(descriptor.encoding, "cp1251")
            self.assertEqual(descriptor.delimiter, ";")
            by_name = {field.name: field for field in descriptor.view.fields}
            self.assertEqual(by_name["ФИО"].role, "name")
            self.assertEqual(by_name["Телефон"].exact_profile, "phone")
            self.assertEqual(by_name["Дата рождения"].exact_profile, "date")
            self.assertEqual(by_name["ИНН"].exact_profile, "identifier")
            self.assertEqual(by_name["Адрес"].role, "address")
        finally:
            reader.close()

        response = self.store.search(
            QueryRequest("Иван", SearchMode.TOKEN, fields=("ФИО",))
        )
        self.assertTrue(response.complete, response.to_json())
        self.assertEqual(len(response.results), 1)
        date_response = self.store.search(
            QueryRequest("05.06.1998", SearchMode.EXACT, fields=("Дата рождения",))
        )
        self.assertTrue(date_response.complete, date_response.to_json())
        self.assertEqual(len(date_response.results), 1)
        auto_date_response = self.store.search(
            QueryRequest("05-06-1998", SearchMode.AUTO)
        )
        self.assertTrue(auto_date_response.complete, auto_date_response.to_json())
        self.assertEqual(len(auto_date_response.results), 1)

    def test_short_cp1251_csv_does_not_silently_choose_an_asian_codec(self) -> None:
        source = (
            "name,city,year\n"
            "Иван Иванов,Москва,2020\n"
        ).encode("cp1251")

        imported = self.store.ingest(
            io.BytesIO(source),
            "short-russian.csv",
        )
        self.assertEqual(imported.records_count, 1)

        record = next(self.store.iter_current_records())
        self.assertEqual(
            record["provenance"]["source_member_encoding"],
            "cp1251",
        )
        self.assertEqual(record["fields"]["name"]["raw"], "Иван Иванов")
        self.assertEqual(record["fields"]["city"]["raw"], "Москва")
        self.assertEqual(record["fields"]["name"]["display"], "Иван Иванов")
        self.assertEqual(record["fields"]["city"]["display"], "Москва")

    def test_ambiguous_short_legacy_csv_fails_closed(self) -> None:
        source = "name,city\nJosé,Québec\n".encode("cp1252")

        with self.assertRaises(IngestError) as raised:
            self.store.ingest(
                io.BytesIO(source),
                "ambiguous-western.csv",
            )

        self.assertEqual(raised.exception.code, "ambiguous_encoding")

    def test_ui_is_served_and_imports_endpoint_lists_and_deletes_uploads(self) -> None:
        try:
            from phase1.http import create_app
        except ModuleNotFoundError as exc:
            if exc.name == "flask":
                self.skipTest("Flask is not installed in this test environment")
            raise

        app = create_app(self.temp_dir.name)
        self.extra_stores.append(app.extensions["phase1_store"])
        client = app.test_client()

        page = client.get("/")
        self.assertEqual(page.status_code, 200)
        self.assertIn("Lead", page.get_data(as_text=True))

        upload = client.post(
            "/api/upload",
            data={"file": (io.BytesIO(CONTACTS), "contacts.csv")},
            content_type="multipart/form-data",
        )
        self.assertEqual(upload.status_code, 200, upload.get_json())
        import_id = upload.get_json()["import_id"]

        listed = client.get("/api/imports")
        self.assertEqual(listed.status_code, 200)
        imports = listed.get_json()["imports"]
        self.assertEqual([item["import_id"] for item in imports], [import_id])
        self.assertEqual(imports[0]["source_label"], "contacts.csv")
        self.assertEqual(imports[0]["state"], "READY")
        self.assertTrue(imports[0]["visible"])
        self.assertEqual(imports[0]["row_count"], 2)

        searched = client.get(
            "/api/search",
            query_string={"q": "Тимур 1927", "mode": "auto", "limit": 10},
        )
        self.assertEqual(searched.status_code, 200, searched.get_json())
        search_body = searched.get_json()
        self.assertTrue(search_body["complete"])
        self.assertTrue(search_body["plan_evidence"])
        self.assertEqual(search_body["results"][0]["match_tier"], "typed_exact")
        self.assertIn("name", search_body["results"][0]["matched_fields"])

        deleted = client.delete(f"/api/imports/{import_id}")
        self.assertEqual(deleted.status_code, 200, deleted.get_json())
        after = client.get("/api/imports").get_json()["imports"]
        self.assertEqual(after[0]["state"], "DELETED")
        self.assertFalse(after[0]["visible"])

    def test_xlsx_roundtrip_dates_numbers_and_sheet_union(self) -> None:
        try:
            import openpyxl
        except ModuleNotFoundError:
            self.skipTest("openpyxl is not installed in this test environment")
        from datetime import datetime as dt

        buf = io.BytesIO()
        workbook = openpyxl.Workbook()
        sheet = workbook.active
        sheet.append(["ФИО", "Дата рождения", "Телефон", "ИНН"])
        sheet.append(["Иван Иванов", dt(1998, 6, 5), 79148934743, 381234567890])
        sheet.append(["Петр Петров", dt(1980, 1, 2), None, 381234567891])
        second = workbook.create_sheet("Второй")
        second.append(["ФИО", "Адрес"])
        second.append(["Сидор Сидоров", "Москва, Тверская 1"])
        workbook.save(buf)

        imported = self.store.ingest(io.BytesIO(buf.getvalue()), "clients.xlsx")
        self.assertEqual(imported.records_count, 3)

        date_hit = self.store.search(
            QueryRequest("05.06.1998", SearchMode.EXACT, fields=("Дата рождения",))
        )
        self.assertEqual(len(date_hit.results), 1)
        inn_hit = self.store.search(
            QueryRequest("381234567891", SearchMode.EXACT, fields=("ИНН",))
        )
        self.assertEqual(len(inn_hit.results), 1)
        address_hit = self.store.search(QueryRequest("Тверская", SearchMode.TOKEN))
        self.assertEqual(len(address_hit.results), 1)

        record = next(
            item for item in self.store.iter_current_records() if item["row_ordinal"] == 2
        )
        self.assertEqual(record["fields"]["Дата рождения"]["presence"], "missing")

    def test_cli_ingest_verify_stats_and_search_contract(self) -> None:
        from phase1.cli import main

        source_path = Path(self.temp_dir.name) / "contacts.csv"
        source_path.write_bytes(CONTACTS)

        def run(*args: str) -> tuple[int, dict]:
            output = io.StringIO()
            with contextlib.redirect_stdout(output):
                code = main(["--data-root", self.temp_dir.name, *args])
            return code, json.loads(output.getvalue())

        code, imported = run("ingest", str(source_path))
        self.assertEqual(code, 0)
        self.assertEqual(imported["records_count"], 2)

        code, verified = run("verify")
        self.assertEqual(code, 0)
        self.assertEqual(verified["status"], "PASS")

        code, stats = run("stats")
        self.assertEqual(code, 0)
        self.assertEqual(stats["visible_imports"], 1)

        code, searched = run(
            "search",
            "ivan@example.test",
            "--mode",
            "exact",
            "--field",
            "email",
        )
        self.assertEqual(code, 0)
        self.assertEqual(len(searched["results"]), 1)


if __name__ == "__main__":
    unittest.main()
