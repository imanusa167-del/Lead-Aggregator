from __future__ import annotations

import hashlib
import json
import re
import uuid
from typing import Any


_SAFE_LABEL = re.compile(r"[\x00-\x1f\x7f]")


def canonical_json(value: Any) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def sha256_bytes(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def sha256_json(value: Any) -> str:
    return sha256_bytes(canonical_json(value).encode("utf-8"))


def new_id(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex}"


def safe_display_label(value: str) -> str:
    """Keep labels printable without treating them as filesystem identity."""

    value = str(value).replace("\\", "/").split("/")[-1]
    value = _SAFE_LABEL.sub("", value).strip()
    return value[:512] or "unnamed-source"
