from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from phase1.generation import _flush_file


class WindowsFlushRegressionTests(unittest.TestCase):
    def test_sealed_artifact_can_be_flushed_with_a_writable_handle(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "sealed.bin"
            path.write_bytes(b"sealed artifact")
            _flush_file(path)
            self.assertEqual(path.read_bytes(), b"sealed artifact")


if __name__ == "__main__":
    unittest.main()
