from __future__ import annotations

import io
import json
import tempfile
import unittest
from pathlib import Path

from phase1.errors import IntegrityError
from phase1.generation import GenerationReader, sha256_file
from phase1.ids import canonical_json
from phase1.store import Phase1Store


class Phase3ManifestValidationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.store = Phase1Store(self.root)

    def tearDown(self) -> None:
        self.store.close()
        self.temp_dir.cleanup()

    def _seed_two_segments(self) -> Path:
        self.store.ingest(
            io.BytesIO(b"email,name\nfirst@example.test,first\n"),
            "first.csv",
        )
        self.store.ingest(
            io.BytesIO(b"email,name\nsecond@example.test,second\n"),
            "second.csv",
        )
        pointer = json.loads((self.root / "CURRENT").read_text(encoding="utf-8"))
        return self.root / "generations" / pointer["generation_id"]

    def _manifest(self, generation_dir: Path) -> dict:
        return json.loads(
            (generation_dir / "manifest.json").read_text(encoding="utf-8")
        )

    def _rewrite(self, generation_dir: Path, manifest: dict) -> None:
        (generation_dir / "manifest.json").write_bytes(
            (canonical_json(manifest) + "\n").encode("utf-8")
        )

    def _assert_invalid(self, generation_dir: Path) -> None:
        with self.assertRaises(IntegrityError) as raised:
            GenerationReader(generation_dir, storage_root=self.root)
        self.assertEqual(raised.exception.code, "invalid_manifest")

    def test_unknown_storage_format_is_rejected(self) -> None:
        generation_dir = self._seed_two_segments()
        manifest = self._manifest(generation_dir)
        manifest["storage_format"] = "future-format"
        self._rewrite(generation_dir, manifest)

        self._assert_invalid(generation_dir)

    def test_schema_fingerprint_binds_schema_content(self) -> None:
        generation_dir = self._seed_two_segments()
        manifest = self._manifest(generation_dir)
        schema_fp, schema = next(iter(manifest["schemas"].items()))
        schema["fields"][0]["name"] = "tampered-name"
        manifest["schemas"][schema_fp] = schema
        self._rewrite(generation_dir, manifest)

        self._assert_invalid(generation_dir)

    def test_malformed_nested_types_map_to_integrity_error(self) -> None:
        generation_dir = self._seed_two_segments()
        manifest = self._manifest(generation_dir)
        manifest["row_count"] = {"not": "an integer"}
        self._rewrite(generation_dir, manifest)

        self._assert_invalid(generation_dir)

    def test_duplicate_artifact_paths_are_rejected(self) -> None:
        generation_dir = self._seed_two_segments()
        manifest = self._manifest(generation_dir)
        manifest["files"][1]["path"] = manifest["files"][0]["path"]
        self._rewrite(generation_dir, manifest)

        self._assert_invalid(generation_dir)

    def test_per_import_counts_are_checked_independently(self) -> None:
        generation_dir = self._seed_two_segments()
        manifest = self._manifest(generation_dir)
        self.assertEqual([item["row_count"] for item in manifest["imports"]], [1, 1])
        manifest["imports"][0]["row_count"] = 2
        manifest["imports"][1]["row_count"] = 0
        self._rewrite(generation_dir, manifest)

        with self.assertRaises(IntegrityError) as raised:
            GenerationReader(generation_dir, storage_root=self.root)
        self.assertEqual(raised.exception.code, "row_count_mismatch")

    def test_segment_id_binds_payload_and_index_to_the_same_segment(self) -> None:
        generation_dir = self._seed_two_segments()
        manifest = self._manifest(generation_dir)
        first, second = manifest["segments"]
        first_payload = next(
            item for item in first["files"] if item["path"].endswith("/payload.lcr")
        )
        second_payload = next(
            item for item in second["files"] if item["path"].endswith("/payload.lcr")
        )
        first_payload["path"], second_payload["path"] = (
            second_payload["path"],
            first_payload["path"],
        )
        self._rewrite(generation_dir, manifest)

        self._assert_invalid(generation_dir)

    def test_index_rows_are_logically_bound_to_payload_records(self) -> None:
        generation_dir = self._seed_two_segments()
        manifest = self._manifest(generation_dir)
        first, second = manifest["segments"]
        first_index = next(
            item for item in first["files"] if item["path"].endswith("/index.sqlite3")
        )
        second_index = next(
            item for item in second["files"] if item["path"].endswith("/index.sqlite3")
        )
        first_path = self.root / first_index["path"]
        second_path = self.root / second_index["path"]
        first_bytes = first_path.read_bytes()
        second_bytes = second_path.read_bytes()
        first_path.write_bytes(second_bytes)
        second_path.write_bytes(first_bytes)
        for item in [
            *manifest["files"],
            *first["files"],
            *second["files"],
        ]:
            path = self.root / item["path"]
            item["byte_length"], item["sha256"] = sha256_file(path)
        self._rewrite(generation_dir, manifest)

        with self.assertRaises(IntegrityError) as raised:
            GenerationReader(generation_dir, storage_root=self.root)
        self.assertEqual(raised.exception.code, "index_payload_mismatch")

    def test_artifact_hashes_are_checked_after_manifest_shape_validation(self) -> None:
        generation_dir = self._seed_two_segments()
        manifest = self._manifest(generation_dir)
        artifact = manifest["files"][0]
        path = self.root / artifact["path"]
        artifact["byte_length"] = path.stat().st_size + 1
        self._rewrite(generation_dir, manifest)

        with self.assertRaises(IntegrityError) as raised:
            GenerationReader(generation_dir, storage_root=self.root)
        self.assertEqual(raised.exception.code, "artifact_length_mismatch")

    def test_postings_completeness_proof_is_bound_to_artifacts(self) -> None:
        generation_dir = self._seed_two_segments()
        manifest = self._manifest(generation_dir)
        manifest["segments"][0]["postings_completeness"]["postings_sha256"] = (
            "0" * 64
        )
        self._rewrite(generation_dir, manifest)

        with self.assertRaises(IntegrityError) as raised:
            GenerationReader(generation_dir, storage_root=self.root)
        self.assertEqual(raised.exception.code, "postings_proof_mismatch")


if __name__ == "__main__":
    unittest.main()
