from __future__ import annotations

import io
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from phase1.generation import build_segment
from phase1.ledger import measure
from phase1.store import Phase1Store


class StorageLedgerTests(unittest.TestCase):
    def test_component_categories_keep_logical_and_allocated_bytes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            files = {
                "CURRENT": b"current",
                "catalog/catalog.sqlite3": b"catalog",
                "locks/writer.lock": b"lock",
                "segments/segment-1/payload.lcr": b"payload",
                "segments/segment-1/index.sqlite3": b"sqlite",
                "segments/segment-1/postings.bin": b"postings",
                "segments/segment-1/postings.lexicon.bin": b"lexicon",
                "generations/gen-1/manifest.json": b"manifest",
                "backups/backup.zip": b"backup",
            }
            for relative, content in files.items():
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_bytes(content)

            snapshot = measure(root)

            self.assertEqual(
                set(snapshot.by_category),
                {
                    "manifest",
                    "catalog",
                    "locks",
                    "payload",
                    "sqlite",
                    "postings_body",
                    "lexicon",
                    "backup",
                },
            )
            self.assertEqual(
                snapshot.by_category["payload"],
                next(
                    item.allocated_bytes
                    for item in snapshot.files
                    if item.path.endswith("/payload.lcr")
                ),
            )
            self.assertGreater(snapshot.total_allocated_bytes, 0)
            self.assertEqual(
                sum(item.allocated_bytes for item in snapshot.files),
                snapshot.total_allocated_bytes,
            )

    def test_keyboard_interrupt_removes_unpublished_segment_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            store = Phase1Store(root)
            try:
                store.ingest(
                    io.BytesIO(b"name,city\nAlpha,Moscow\n"),
                    "seed.csv",
                )
                reader = store.manager.open()
                try:
                    record = next(reader.iter_records())
                    schemas = dict(reader.schemas)
                finally:
                    reader.close()

                before_generations = {
                    path.name for path in (root / "generations").iterdir()
                }
                before_segments = {
                    path.name for path in (root / "segments").iterdir()
                }
                with patch(
                    "phase1.generation.build_postings_v2",
                    side_effect=KeyboardInterrupt,
                ):
                    with self.assertRaises(KeyboardInterrupt):
                        build_segment(
                            root,
                            schemas=schemas,
                            records=[(record, 1)],
                        )

                generations = root / "generations"
                self.assertFalse(
                    any(
                        path.name.startswith("segment-build-")
                        or path.name.startswith(".tmp-")
                        for path in generations.iterdir()
                    )
                )
                self.assertEqual(
                    {path.name for path in generations.iterdir()},
                    before_generations,
                )
                self.assertEqual(
                    {path.name for path in (root / "segments").iterdir()},
                    before_segments,
                )
            finally:
                store.close()
