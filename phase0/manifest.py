from __future__ import annotations

import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any


class ManifestError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class ArtifactDigest:
    path: str
    byte_length: int
    sha256: str


@dataclass(frozen=True, slots=True)
class ManifestReport:
    manifest_sha256: str
    artifacts: tuple[ArtifactDigest, ...]

    def to_json(self) -> dict[str, Any]:
        return {
            "manifest_sha256": self.manifest_sha256,
            "artifacts": [
                {
                    "path": item.path,
                    "byte_length": item.byte_length,
                    "sha256": item.sha256,
                }
                for item in self.artifacts
            ],
        }


def _sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _safe_artifact_path(root: Path, relative: str) -> Path:
    raw_candidate = root / relative
    root_resolved = root.resolve()
    current = raw_candidate
    while current != root and current != current.parent:
        if current.is_symlink():
            raise ManifestError(f"symlink artifacts are not allowed: {relative}")
        current = current.parent
    candidate = raw_candidate.resolve()
    try:
        candidate.relative_to(root_resolved)
    except ValueError as exc:
        raise ManifestError(f"artifact escapes fixture root: {relative}") from exc
    return candidate


def validate_fixture_manifest(directory: str | Path) -> ManifestReport:
    root = Path(directory)
    manifest_path = root / "manifest.json"
    try:
        raw = manifest_path.read_bytes()
        value = json.loads(raw.decode("utf-8"))
    except FileNotFoundError as exc:
        raise ManifestError("manifest.json is missing") from exc
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ManifestError("manifest.json is not valid UTF-8 JSON") from exc

    if value.get("corpus_id") != "lead-aggregator-phase0-micro":
        raise ManifestError("unexpected corpus_id")
    if value.get("synthetic_only") is not True:
        raise ManifestError("fixture manifest must be synthetic_only=true")
    if not value.get("contract_version"):
        raise ManifestError("contract_version is required")

    artifacts: list[ArtifactDigest] = []
    for artifact in value.get("artifacts", ()):
        relative = str(artifact.get("path", ""))
        if not relative or relative == "manifest.json":
            raise ManifestError("manifest artifacts must name non-manifest files")
        path = _safe_artifact_path(root, relative)
        if not path.is_file():
            raise ManifestError(f"artifact is missing: {relative}")
        content = path.read_bytes()
        expected_length = int(artifact.get("byte_length", -1))
        expected_hash = str(artifact.get("sha256", ""))
        actual_hash = _sha256_bytes(content)
        if expected_length != len(content):
            raise ManifestError(f"artifact length mismatch: {relative}")
        if expected_hash != actual_hash:
            raise ManifestError(f"artifact checksum mismatch: {relative}")
        artifacts.append(ArtifactDigest(relative, len(content), actual_hash))

    declared_paths = {item.path for item in artifacts}
    required = {"corpus.json", "queries.json"}
    if not required.issubset(declared_paths):
        raise ManifestError("manifest must cover corpus.json and queries.json")

    return ManifestReport(_sha256_bytes(raw), tuple(artifacts))
