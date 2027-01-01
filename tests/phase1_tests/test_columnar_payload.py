from __future__ import annotations

import io
import json
import tempfile
import unittest
from pathlib import Path

from phase0.contract import QueryRequest, SearchMode
from phase1.lcr import LCRReader, LCRWriter
from phase1.store import Phase1Store


class ColumnarPayloadTests(unittest.TestCase):
    def test_columnar_brotli_round_trips_nested_values_and_random_access(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "payload.lcr"
            records = [
                {
                    "row": index,
                    "text": f"Lead {index % 3}",
                    "state": None if index % 2 else "",
                    "opaque": b"\x00\xff",
                    "nested": {"b": True, "a": [index, "Москва"]},
                }
                for index in range(700)
            ]
            with LCRWriter(
                path,
                compression="columnar-brotli",
                block_target=512,
            ) as writer:
                locators = [writer.append(record) for record in records]

            with LCRReader(path) as reader:
                self.assertEqual(
                    [record for _, _, record in reader.iter_records()],
                    records,
                )
                for index in range(0, len(records), 79):
                    _, record = reader.read_at(locators[index][0])
                    self.assertEqual(record, records[index])

    def test_segments_v2_uses_columnar_payload_without_changing_search(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            with Phase1Store(root, storage_format="segments-v2") as store:
                imported = store.ingest(
                    io.BytesIO(
                        (
                            "email,name,city\n"
                            "alex@example.test,Alex Person,Moscow\n"
                            "ivan@example.test,Иван Петров,Москва\n"
                        ).encode("utf-8")
                    ),
                    "people.csv",
                )
                pointer = json.loads((root / "CURRENT").read_text("utf-8"))
                manifest = json.loads(
                    (
                        root
                        / "generations"
                        / pointer["generation_id"]
                        / "manifest.json"
                    ).read_text("utf-8")
                )
                self.assertEqual(
                    manifest["payload_format"],
                    "lcrb-blocked-brotli",
                )
                response = store.search(
                    QueryRequest(
                        query="alex",
                        mode=SearchMode.TOKEN,
                        fields=("name",),
                    )
                )
                self.assertTrue(response.complete)
                self.assertEqual(response.total, 1)
                self.assertEqual(imported.rejected_count, 0)


if __name__ == "__main__":
    unittest.main()
