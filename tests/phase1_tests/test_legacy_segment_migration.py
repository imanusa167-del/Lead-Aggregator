import io
import json
import os
import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path

from phase0.contract import QueryRequest
from phase1.catalog import utc_now
from phase1.generation import GenerationBuilder, _segment_artifact
from phase1.ids import canonical_json
from phase1.postings import BINARY_LEXICON_FORMAT, build_postings_v2
from phase1.store import Phase1Store


class LegacySegmentMigrationTests(unittest.TestCase):
    """A v2 segmented snapshot must be rebuilt before v3 publication."""

    def setUp(self) -> None:
        self.temp_dir = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_dir.name)
        self.store = Phase1Store(self.root)

    def tearDown(self) -> None:
        self.temp_dir.cleanup()

    def _install_v2_segmented_current(self) -> None:
        first = self.store.ingest(
            io.BytesIO(b"name,city\nFirst,Moscow\n"),
            "first.csv",
        )
        current_id = self.store.manager.current_id()
        self.assertIsNotNone(current_id)

        with self.store.manager.open() as reader:
            records = list(reader.iter_records())
            schemas = dict(reader.schemas)
            imports = list(reader.manifest["imports"])

        sequence_by_import = {
            str(item["import_id"]): int(item["sequence"])
            for item in imports
        }
        legacy_build_id = "legacy-v2-segment-build"
        builder = GenerationBuilder(
            self.root,
            generation_id=legacy_build_id,
            parent_generation_id=None,
            schemas=schemas,
            imports=imports,
            index_format="sqlite-sidecar-v2",
        )
        legacy_dir: Path | None = None
        segment_id = "legacy-v2-segment"
        try:
            for record in records:
                builder.add(record, sequence_by_import[record["import_id"]])
            legacy_dir, _ = builder.finish()
            segment_dir = self.root / "segments" / segment_id
            segment_dir.mkdir(parents=True, exist_ok=False)
            os.replace(legacy_dir / "payload.lcr", segment_dir / "payload.lcr")
            os.replace(legacy_dir / "index.sqlite3", segment_dir / "index.sqlite3")
            build_postings_v2(
                segment_dir / "index.sqlite3",
                segment_dir / "payload.lcr",
                segment_dir / "postings.bin",
                segment_dir / "postings.lexicon.bin",
                segment_id=segment_id,
                schemas=schemas,
            )
            shutil.rmtree(legacy_dir, ignore_errors=True)
            legacy_dir = None
        finally:
            if legacy_dir is not None:
                shutil.rmtree(legacy_dir, ignore_errors=True)

        segment_files = [
            _segment_artifact(self.root, segment_id, relative)
            for relative in (
                "payload.lcr",
                "index.sqlite3",
                "postings.bin",
                "postings.lexicon.bin",
            )
        ]
        proof = build_postings_v2(
            self.root / "segments" / segment_id / "index.sqlite3",
            self.root / "segments" / segment_id / "payload.lcr",
            self.root / "segments" / segment_id / "postings.bin",
            self.root / "segments" / segment_id / "postings.lexicon.bin",
            segment_id=segment_id,
            schemas=schemas,
        ).proof
        segment = {
            "segment_id": segment_id,
            "row_count": len(records),
            "files": segment_files,
            "postings_completeness": proof,
        }
        manifest = {
            "format": "lead-aggregator-generation-v2",
            "storage_format": "segments-v1",
            "status": "READY",
            "generation_id": "legacy-v2-serving",
            "parent_generation_id": current_id,
            "created_at": utc_now(),
            "row_count": len(records),
            "physical_row_count": len(records),
            "index_format": "sqlite-sidecar-v2",
            "payload_format": "lcr2-blocked-zlib",
            "postings_format": BINARY_LEXICON_FORMAT,
            "normalizer_version": "phase0-planner-v1",
            "schemas": {
                key: value.to_json() for key, value in sorted(schemas.items())
            },
            "imports": imports,
            "tombstones": [],
            "segments": [segment],
            "files": segment_files,
        }
        generation_dir = self.root / "generations" / "legacy-v2-serving"
        generation_dir.mkdir(parents=True, exist_ok=False)
        (generation_dir / "manifest.json").write_bytes(
            (canonical_json(manifest) + "\n").encode("utf-8")
        )
        self.store.manager.publish(
            generation_dir,
            manifest,
            visible_import_ids=[first.import_id],
            expected_parent_generation_id=current_id,
            writer_epoch=self.store.manager.owner_epoch,
        )

    def test_ingest_rebuilds_legacy_v2_segment_before_v3_publish(self) -> None:
        self._install_v2_segmented_current()
        self.store.close()
        self.store = Phase1Store(self.root, storage_format="segments-v2")

        second = self.store.ingest(
            io.BytesIO(b"name,city\nSecond,London\n"),
            "second.csv",
        )

        self.assertEqual(second.records_count, 1)
        manifest = json.loads(
            (
                self.root
                / "generations"
                / str(self.store.manager.current_id())
                / "manifest.json"
            ).read_text(encoding="utf-8")
        )
        self.assertEqual(manifest["index_format"], "compact-sidecar-v2")
        self.assertEqual(len(manifest["segments"]), 2)
        self.assertTrue(
            all(
                segment["semantic_completeness"]["status"] == "verified"
                for segment in manifest["segments"]
            )
        )
        self.assertTrue(
            all(
                segment.get("payload_format") == "lcrb-blocked-brotli"
                for segment in manifest["segments"]
            )
        )

        response = self.store.search(
            QueryRequest(query="London", limit=10)
        )
        self.assertTrue(response.complete)
        self.assertEqual(
            [item.import_id for item in response.results],
            [second.import_id],
        )


if __name__ == "__main__":
    unittest.main()
