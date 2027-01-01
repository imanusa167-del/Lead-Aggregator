from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from phase1.errors import IntegrityError
from phase1.lcr import LCRReader, LCRWriter


class LCROrderingIntegrityTests(unittest.TestCase):
    def test_swapped_block_table_entries_are_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "payload.lcr"
            records = [
                {"id": index, "value": "x" * 400}
                for index in range(80)
            ]
            with LCRWriter(path, block_target=64) as writer:
                for record in records:
                    writer.append(record)

            data = bytearray(path.read_bytes())
            table_length = int.from_bytes(data[-9:-5], "big")
            table_start = len(data) - 9 - table_length
            entry_size = 24
            first = data[table_start:table_start + entry_size]
            second = data[table_start + entry_size:table_start + 2 * entry_size]
            data[table_start:table_start + entry_size] = second
            data[table_start + entry_size:table_start + 2 * entry_size] = first
            path.write_bytes(data)

            with self.assertRaises(IntegrityError):
                LCRReader(path)
