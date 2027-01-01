from __future__ import annotations

import io
import json
import tempfile
import unittest
from pathlib import Path

from phase0.contract import QueryRequest, SearchMode
from phase1.errors import IntegrityError
from phase1.lcr import LCRReader, LCRWriter
from phase1.store import Phase1Store


class BrotliPayloadTests(unittest.TestCase):
    def test_brotli_payload_supports_random_access_and_corruption_detection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "payload.lcr"
            records = [
                {"row": index, "value": f"value-{index}"}
                for index in range(300)
            ]
            with LCRWriter(path, compression="brotli", block_target=512) as writer:
                locators = [writer.append(record) for record in records]
            with LCRReader(path) as reader:
                self.assertEqual(
                    [record for _, _, record in reader.iter_records()],
                    records,
                )
                for index in range(0, len(locators), 37):
                    offset, _length = locators[index]
                    _, record = reader.read_at(offset)
                    self.assertEqual(record, records[index])

            corrupted = Path(temporary) / "corrupted.lcr"
            data = bytearray(path.read_bytes())
            data[len(data) // 2] ^= 0x01
            corrupted.write_bytes(data)
            with LCRReader(corrupted) as reader:
                with self.assertRaises(IntegrityError):
                    list(reader.iter_records())

    def test_segments_v2_uses_lossless_brotli_payload_and_searches_it(self) -> None:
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
                self.assertEqual(imported.records_count, 2)
                self.assertEqual(imported.rejected_count, 0)

                pointer = json.loads((root / "CURRENT").read_text("utf-8"))
                generation = root / "generations" / pointer["generation_id"]
                manifest = json.loads(
                    (generation / "manifest.json").read_text("utf-8")
                )
                segment = manifest["segments"][0]
                self.assertIn(
                    manifest["payload_format"],
                    {
                        "lcrb-blocked-brotli",
                        "lcrx-columnar-brotli",
                    },
                )
                payload = root / segment["files"][0]["path"]
                with LCRReader(payload) as reader:
                    rows = [record for _, _, record in reader.iter_records()]
                self.assertEqual(len(rows), 2)
                self.assertEqual(rows[0]["fields"]["name"]["raw"], "Alex Person")
                self.assertEqual(rows[1]["fields"]["city"]["raw"], "Москва")

                response = store.search(
                    QueryRequest(
                        query="alex",
                        mode=SearchMode.TOKEN,
                        fields=("name",),
                    )
                )
                self.assertTrue(response.complete)
                self.assertEqual(
                    [result.row_ordinal for result in response.results],
                    [0],
                )


if __name__ == "__main__":
    unittest.main()
