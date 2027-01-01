from __future__ import annotations

import base64
import hashlib
import hmac
import json
import secrets
import time
from pathlib import Path
from typing import Any

from .errors import Phase1Error
from .ids import canonical_json


def _b64_encode(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


def _b64_decode(value: str) -> bytes:
    decoded = base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))
    if _b64_encode(decoded) != value:
        raise ValueError("non-canonical base64")
    return decoded


class CursorCodec:
    def __init__(self, key_path: str | Path, *, ttl_seconds: int = 900):
        self.key_path = Path(key_path)
        self.key_path.parent.mkdir(parents=True, exist_ok=True)
        if self.key_path.exists():
            secret = self.key_path.read_bytes()
            if len(secret) < 32:
                raise Phase1Error("cursor_key_invalid", "cursor key is too short")
        else:
            secret = secrets.token_bytes(32)
            with self.key_path.open("xb") as handle:
                handle.write(secret)
                handle.flush()
            try:
                self.key_path.chmod(0o600)
            except OSError:
                pass
        self._secret = secret
        self.ttl_seconds = ttl_seconds

    def encode(
        self,
        *,
        generation_id: str,
        query_fingerprint: str,
        limit: int,
        last_key: tuple[int, int, str],
        expires_at: int | None = None,
    ) -> str:
        if expires_at is None:
            expires_at = int(time.time()) + self.ttl_seconds
        payload: dict[str, Any] = {
            "v": 1,
            "generation_id": generation_id,
            "query_fingerprint": query_fingerprint,
            "limit": int(limit),
            "last_key": [int(last_key[0]), int(last_key[1]), str(last_key[2])],
            "exp": int(expires_at),
        }
        body = canonical_json(payload).encode("utf-8")
        tag = hmac.new(self._secret, body, hashlib.sha256).digest()
        return f"{_b64_encode(body)}.{_b64_encode(tag)}"

    def decode(self, value: str) -> dict[str, Any]:
        try:
            body_part, tag_part = value.split(".", 1)
            body = _b64_decode(body_part)
            tag = _b64_decode(tag_part)
            expected = hmac.new(self._secret, body, hashlib.sha256).digest()
            if not hmac.compare_digest(tag, expected):
                raise ValueError("signature")
            payload = json.loads(body.decode("utf-8"))
            if not isinstance(payload, dict) or payload.get("v") != 1:
                raise ValueError("version")
            if not isinstance(payload.get("generation_id"), str):
                raise ValueError("generation")
            if not isinstance(payload.get("query_fingerprint"), str):
                raise ValueError("query")
            if not isinstance(payload.get("limit"), int):
                raise ValueError("limit")
            if not isinstance(payload.get("exp"), int) or payload["exp"] < int(time.time()):
                raise Phase1Error("cursor_expired", "cursor has expired")
            last_key = payload.get("last_key")
            if (
                not isinstance(last_key, list)
                or len(last_key) != 3
                or not isinstance(last_key[0], int)
                or not isinstance(last_key[1], int)
                or not isinstance(last_key[2], str)
            ):
                raise ValueError("sort key")
            return payload
        except Phase1Error:
            raise
        except Exception as exc:
            raise Phase1Error("invalid_cursor", "cursor is invalid") from exc
