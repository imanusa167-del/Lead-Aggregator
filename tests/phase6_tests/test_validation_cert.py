"""Startup validation certificates.

Deep projection validation is a pure function of immutable generation
artifacts. Once it passed for a given manifest hash, re-running it on every
server start only multiplies startup time by total row count. A certificate
keyed by manifest hash + validator version lets startup skip the deep walk
while artifact sha256 checks still run every time (tamper stays fail-closed).
"""

from __future__ import annotations

import io
import json
import os
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import mock

from phase1 import generation
from phase1.errors import IntegrityError
from phase1.generation import validate_generation
from phase1.store import Phase1Store


def _csv_bytes(rows: int) -> bytes:
    lines = ["email,имя,город"]
    for i in range(rows):
        lines.append(f"user{i}@example.com,Имя {i},Город {i}")
    return ("\n".join(lines) + "\n").encode("utf-8")


class ValidationCertificateTests(unittest.TestCase):
    def _build_generation(self, tmp: str) -> tuple[Path, str]:
        root = Path(tmp) / "data"
        store = Phase1Store(root, storage_format="segments-v2")
        store.ingest(io.BytesIO(_csv_bytes(200)), "base.csv")
        generation_id = store.manager.current_id()
        store.close()
        assert generation_id is not None
        return root, generation_id

    def test_second_validation_uses_certificate_and_skips_deep_walk(self):
        with TemporaryDirectory() as tmp:
            root, generation_id = self._build_generation(tmp)
            generation_dir = root / "generations" / generation_id
            # Ingest already deep-validates and pre-warms the certificate;
            # remove it to exercise the cold path explicitly.
            cert_path = (
                root / "catalog" / "validation-certs" / f"{generation_id}.json"
            )
            cert_path.unlink(missing_ok=True)

            original = generation._validate_compact_projection
            calls: list[str] = []

            def spy(**kwargs):
                calls.append(kwargs["segment_name"])
                return original(**kwargs)

            generation._validate_compact_projection = spy
            try:
                validate_generation(generation_dir, storage_root=root)
            finally:
                generation._validate_compact_projection = original
            self.assertTrue(calls, "first validation must run the deep projection")

            self.assertTrue(
                cert_path.is_file(),
                "a validation certificate must be persisted after a deep pass",
            )

            def boom(**kwargs):
                raise AssertionError(
                    "deep projection ran despite a valid certificate"
                )

            generation._validate_compact_projection = boom
            try:
                manifest = validate_generation(generation_dir, storage_root=root)
            finally:
                generation._validate_compact_projection = original
            self.assertEqual(manifest["generation_id"], generation_id)

    def test_tampered_artifact_still_fails_with_valid_certificate(self):
        with TemporaryDirectory() as tmp:
            root, generation_id = self._build_generation(tmp)
            generation_dir = root / "generations" / generation_id
            validate_generation(generation_dir, storage_root=root)  # issues cert

            manifest = json.loads(
                (generation_dir / "manifest.json").read_text(encoding="utf-8")
            )
            target = root / manifest["files"][0]["path"]
            data = bytearray(target.read_bytes())
            data[len(data) // 2] ^= 0xFF
            target.write_bytes(bytes(data))

            with self.assertRaises(IntegrityError):
                validate_generation(generation_dir, storage_root=root)

    def test_trusted_compact_segment_skips_replay_but_still_checks_hashes(self):
        with TemporaryDirectory() as tmp:
            root, generation_id = self._build_generation(tmp)
            generation_dir = root / "generations" / generation_id
            cert_path = (
                root / "catalog" / "validation-certs" / f"{generation_id}.json"
            )
            cert_path.unlink(missing_ok=True)
            manifest = json.loads(
                (generation_dir / "manifest.json").read_text(encoding="utf-8")
            )
            segment_id = manifest["segments"][0]["segment_id"]

            original = generation._validate_compact_projection

            def boom(**kwargs):
                raise AssertionError("trusted segment was replayed")

            generation._validate_compact_projection = boom
            try:
                validate_generation(
                    generation_dir,
                    storage_root=root,
                    trusted_segment_ids={segment_id},
                )
            finally:
                generation._validate_compact_projection = original

            target = root / manifest["segments"][0]["files"][0]["path"]
            data = bytearray(target.read_bytes())
            data[len(data) // 2] ^= 0xFF
            target.write_bytes(bytes(data))
            with self.assertRaises(IntegrityError):
                validate_generation(
                    generation_dir,
                    storage_root=root,
                    trusted_segment_ids={segment_id},
                )

    def test_stale_validator_version_triggers_revalidation(self):
        with TemporaryDirectory() as tmp:
            root, generation_id = self._build_generation(tmp)
            generation_dir = root / "generations" / generation_id
            validate_generation(generation_dir, storage_root=root)

            cert_path = (
                root / "catalog" / "validation-certs" / f"{generation_id}.json"
            )
            cert = json.loads(cert_path.read_text(encoding="utf-8"))
            cert["validator"] = "generation-deep-v0-obsolete"
            cert_path.write_text(json.dumps(cert), encoding="utf-8")

            original = generation._validate_compact_projection
            calls: list[str] = []

            def spy(**kwargs):
                calls.append(kwargs["segment_name"])
                return original(**kwargs)

            generation._validate_compact_projection = spy
            try:
                validate_generation(generation_dir, storage_root=root)
            finally:
                generation._validate_compact_projection = original
            self.assertTrue(
                calls, "an obsolete validator version must force revalidation"
            )
            refreshed = json.loads(cert_path.read_text(encoding="utf-8"))
            self.assertNotEqual(refreshed["validator"], "generation-deep-v0-obsolete")

    def test_env_kill_switch_forces_deep_validation(self):
        with TemporaryDirectory() as tmp:
            root, generation_id = self._build_generation(tmp)
            generation_dir = root / "generations" / generation_id
            validate_generation(generation_dir, storage_root=root)

            original = generation._validate_compact_projection
            calls: list[str] = []

            def spy(**kwargs):
                calls.append(kwargs["segment_name"])
                return original(**kwargs)

            generation._validate_compact_projection = spy
            try:
                with mock.patch.dict(
                    os.environ, {"LEAD_AGGREGATOR_DEEP_VALIDATE": "1"}
                ):
                    validate_generation(generation_dir, storage_root=root)
            finally:
                generation._validate_compact_projection = original
            self.assertTrue(
                calls, "LEAD_AGGREGATOR_DEEP_VALIDATE=1 must bypass the certificate"
            )

    def test_certificate_numeric_types_are_strict(self):
        with TemporaryDirectory() as tmp:
            root, generation_id = self._build_generation(tmp)
            generation_dir = root / "generations" / generation_id
            validate_generation(generation_dir, storage_root=root)
            cert_path = (
                root / "catalog" / "validation-certs" / f"{generation_id}.json"
            )
            cert = json.loads(cert_path.read_text(encoding="utf-8"))
            cert["physical_row_count"] = float(cert["physical_row_count"])
            cert_path.write_text(json.dumps(cert), encoding="utf-8")

            original = generation._validate_compact_projection
            calls: list[str] = []

            def spy(**kwargs):
                calls.append(kwargs["segment_name"])
                return original(**kwargs)

            generation._validate_compact_projection = spy
            try:
                validate_generation(generation_dir, storage_root=root)
            finally:
                generation._validate_compact_projection = original
            self.assertTrue(calls)


if __name__ == "__main__":
    unittest.main()
