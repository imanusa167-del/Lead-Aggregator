from __future__ import annotations

import importlib.util
import io
import json
import tempfile
import unittest
from pathlib import Path

from phase0.contract import QueryRequest, SearchMode
from phase1 import derived_lane
from phase1.ids import canonical_json
from phase1.derived_lane import (
    compare_derived_oracle,
    export_derived_bundle,
    query_derived_bundle,
    verify_derived_bundle,
)
from phase1.errors import IntegrityError, StorageError
from phase1.store import Phase1Store


class DerivedLaneTests(unittest.TestCase):
    def test_sealed_file_flush_reopens_with_a_writable_handle(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "sealed.bin"
            path.write_bytes(b"sealed")
            modes: list[str] = []

            class RecordingPath:
                def open(self, mode: str):
                    modes.append(mode)
                    return path.open(mode)

            derived_lane._fsync_file(RecordingPath())  # type: ignore[arg-type]
            self.assertEqual(modes, ["r+b"])

    def _import(self, store: Phase1Store) -> None:
        store.ingest(
            io.BytesIO(
                (
                    "email,name,city,birth_year\n"
                    "alex@example.test,Алекс Тимур,Москва,1927\n"
                    "ivan@example.test,Иван,Сочи,1980\n"
                    "alex@example.test,Другой,London,1990\n"
                ).encode("utf-8")
            ),
            "people.csv",
        )

    def _queries(self) -> tuple[QueryRequest, ...]:
        return (
            QueryRequest(
                query="alex@example.test",
                mode=SearchMode.EXACT,
                fields=("email",),
                limit=500,
            ),
            QueryRequest(
                query="алекс",
                mode=SearchMode.TOKEN,
                fields=("name",),
                limit=500,
            ),
            QueryRequest(
                query="ал*",
                mode=SearchMode.PREFIX,
                fields=("name",),
                limit=500,
            ),
            QueryRequest(query="Алекс 1927 Москва", limit=500),
        )

    def test_portable_derived_bundle_is_lossless_and_does_not_change_current(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root / "store", storage_format="segments-v2") as store:
                self._import(store)
                before = store.verify()
                before_binding = store.manager.current_binding()
                bundle = root / "derived"

                receipt = export_derived_bundle(
                    store,
                    bundle,
                    backend="portable",
                )

                self.assertEqual(receipt.status, "PASS")
                self.assertEqual(receipt.generation_id, before["generation_id"])
                self.assertEqual(receipt.row_count, 3)
                self.assertGreater(receipt.field_count, 0)
                self.assertEqual(
                    store.manager.current_binding(),
                    before_binding,
                )
                verified = verify_derived_bundle(bundle)
                self.assertEqual(verified["status"], "PASS")
                self.assertEqual(verified["row_count"], 3)
                self.assertEqual(
                    verified["canonical_sha256"],
                    receipt.canonical_sha256,
                )
                source_bytes = [
                    canonical_json(record).encode("utf-8")
                    for record in store.iter_current_records()
                ]
                exported_bytes = [
                    json.loads(line)["record_json"].encode("utf-8")
                    for line in (bundle / "records.jsonl").read_text(
                        encoding="utf-8"
                    ).splitlines()
                ]
                self.assertEqual(exported_bytes, source_bytes)

                for request in self._queries():
                    derived_ids = query_derived_bundle(bundle, request)
                    serving = store.search(request)
                    self.assertTrue(serving.complete, serving.to_json())
                    self.assertEqual(
                        list(derived_ids),
                        [item.occurrence_id for item in serving.results],
                    )

                oracle = compare_derived_oracle(
                    store,
                    bundle,
                    self._queries(),
                )
                self.assertEqual(oracle["status"], "PASS")
                self.assertEqual(oracle["queries_checked"], 4)

    @unittest.skipUnless(
        importlib.util.find_spec("pyarrow") is not None,
        "pyarrow is an optional derived-lane dependency",
    )
    def test_parquet_and_optional_duckdb_bundle_round_trip(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root / "store", storage_format="segments-v2") as store:
                self._import(store)
                build_duckdb = importlib.util.find_spec("duckdb") is not None
                receipt = export_derived_bundle(
                    store,
                    root / "parquet-derived",
                    backend="parquet",
                    build_duckdb=build_duckdb,
                )
                self.assertEqual(receipt.status, "PASS")
                self.assertIn("records.parquet", receipt.artifact_names)
                self.assertIn("fields.parquet", receipt.artifact_names)
                if build_duckdb:
                    self.assertIn("bundle.duckdb", receipt.artifact_names)
                verified = verify_derived_bundle(receipt.bundle_root)
                self.assertEqual(verified["status"], "PASS")
                self.assertEqual(
                    verified["duckdb_status"],
                    "PASS" if build_duckdb else "not_requested",
                )
                oracle = compare_derived_oracle(
                    store,
                    receipt.bundle_root,
                    self._queries(),
                )
                self.assertEqual(oracle["status"], "PASS")

    def test_destination_inside_serving_root_is_rejected_without_side_effects(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root / "store", storage_format="segments-v2") as store:
                self._import(store)
                before = store.manager.current_binding()
                with self.assertRaises(StorageError) as raised:
                    export_derived_bundle(
                        store,
                        root / "store" / "derived",
                        backend="portable",
                    )
                self.assertEqual(
                    raised.exception.code,
                    "derived_destination_inside_serving_root",
                )
                self.assertEqual(store.manager.current_binding(), before)
                self.assertFalse((root / "store" / "derived").exists())

    def test_existing_empty_destination_is_rejected_before_staging(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root / "store", storage_format="segments-v2") as store:
                self._import(store)
                destination = root / "external"
                destination.mkdir()
                with self.assertRaises(StorageError) as raised:
                    export_derived_bundle(store, destination, backend="portable")
                self.assertEqual(
                    raised.exception.code,
                    "derived_destination_exists",
                )
                self.assertEqual(list(destination.iterdir()), [])

    def test_tampered_derived_artifact_fails_closed(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root / "store", storage_format="segments-v2") as store:
                self._import(store)
                bundle = root / "derived"
                export_derived_bundle(store, bundle, backend="portable")
                records = bundle / "records.jsonl"
                records.write_bytes(records.read_bytes() + b"tampered\n")
                with self.assertRaises(IntegrityError) as raised:
                    verify_derived_bundle(bundle)
                self.assertEqual(
                    raised.exception.code,
                    "derived_artifact_hash_mismatch",
                )

    def test_malformed_artifact_metadata_returns_integrity_error(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root / "store", storage_format="segments-v2") as store:
                self._import(store)
                bundle = root / "derived"
                export_derived_bundle(store, bundle, backend="portable")
                manifest_path = bundle / "derived-manifest.json"
                manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
                manifest["artifacts"][0]["bytes"] = "not-an-integer"
                manifest_path.write_text(
                    canonical_json(manifest) + "\n",
                    encoding="utf-8",
                )
                with self.assertRaises(IntegrityError) as raised:
                    verify_derived_bundle(bundle)
                self.assertEqual(
                    raised.exception.code,
                    "derived_manifest_invalid",
                )

    def test_presence_states_are_retained_in_the_derived_field_projection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root / "store", storage_format="segments-v2") as store:
                store.ingest(
                    io.BytesIO(
                        (
                            "value,empty,null,literal\n"
                            "ok,,\\N,null\n"
                        ).encode("utf-8")
                    ),
                    "states.csv",
                )
                bundle = root / "derived"
                export_derived_bundle(store, bundle, backend="portable")
                states = {
                    json.loads(line)["presence"]
                    for line in (bundle / "fields.jsonl").read_text(
                        encoding="utf-8"
                    ).splitlines()
                }
                self.assertTrue(
                    {"value", "empty", "null", "literal_null"}.issubset(states)
                )
                self.assertEqual(verify_derived_bundle(bundle)["status"], "PASS")


if __name__ == "__main__":
    unittest.main()
