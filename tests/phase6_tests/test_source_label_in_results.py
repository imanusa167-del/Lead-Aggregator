from __future__ import annotations

import io
import tempfile
import unittest
from pathlib import Path

from phase0.contract import QueryRequest, SearchMode
from phase1.store import Phase1Store


class SourceLabelInResultsTests(unittest.TestCase):
    def test_search_results_carry_the_import_source_label(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            with Phase1Store(
                Path(temporary),
                storage_format="segments-v2",
            ) as store:
                store.ingest(
                    io.BytesIO(
                        (
                            "email,name,city\n"
                            "alex@example.test,Алекс,Москва\n"
                        ).encode("utf-8")
                    ),
                    "Миллионики (2).csv",
                )
                response = store.search(
                    QueryRequest(
                        query="алекс",
                        mode=SearchMode.TOKEN,
                        fields=("name",),
                    )
                )
                self.assertTrue(response.complete)
                self.assertEqual(len(response.results), 1)
                payload = response.results[0].to_json()
                self.assertEqual(payload["source_label"], "Миллионики (2).csv")


if __name__ == "__main__":
    unittest.main()
