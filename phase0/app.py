from __future__ import annotations

from typing import Any

from .contract import QueryRequest, SearchMode
from .oracle import ReferenceOracle


class Phase0Application:
    """Small adapter seam for health/readiness/search contract tests."""

    def __init__(self, oracle: ReferenceOracle | None = None):
        self.oracle = oracle

    def health(self) -> dict[str, Any]:
        return {"status": "ok", "phase": "phase0"}

    def readiness(self) -> tuple[dict[str, Any], int]:
        if self.oracle is None:
            return {
                "status": "search_unavailable",
                "availability": "search_unavailable",
                "complete": False,
                "error": {
                    "code": "search_unavailable",
                    "message": "No validated Phase 0 snapshot is loaded",
                },
            }, 503
        return {
            "status": "ready",
            "availability": "ready",
            "complete": True,
            "generation_id": self.oracle.current_generation,
        }, 200

    def search(self, payload: dict[str, Any]) -> tuple[dict[str, Any], int]:
        try:
            request = QueryRequest(
                query=str(payload.get("query", payload.get("q", ""))),
                mode=SearchMode(payload.get("mode", "auto")),
                fields=tuple(payload.get("fields", ())),
                limit=int(payload.get("limit", payload.get("per_page", 50))),
                cursor=payload.get("cursor"),
                generation_id=payload.get("generation_id"),
            )
        except (TypeError, ValueError) as exc:
            code = getattr(exc, "code", "invalid_request")
            return {
                "status": "invalid_request",
                "complete": False,
                "error": {"code": code, "message": str(exc)},
            }, 400
        if self.oracle is None:
            return {
                "status": "search_unavailable",
                "complete": False,
                "error": {
                    "code": "search_unavailable",
                    "message": "No validated Phase 0 snapshot is loaded",
                },
            }, 503
        response = self.oracle.search(request)
        status_code = 200 if response.complete else 400
        if response.error_code in {"search_unavailable", "generation_unavailable"}:
            status_code = 503
        return response.to_json(), status_code


def create_flask_app(oracle: ReferenceOracle | None = None):
    """Create an optional Flask adapter without changing the legacy app."""

    try:
        from flask import Flask, jsonify, request
    except ImportError as exc:  # pragma: no cover - depends on host extras
        raise RuntimeError("Flask is required only for the optional adapter") from exc

    service = Phase0Application(oracle)
    app = Flask(__name__)

    @app.get("/phase0/healthz")
    def health():
        return jsonify(service.health())

    @app.get("/phase0/readyz")
    def ready():
        payload, status = service.readiness()
        return jsonify(payload), status

    @app.get("/phase0/search")
    def search():
        payload = {
            "q": request.args.get("q", ""),
            "mode": request.args.get("mode", "auto"),
            "limit": request.args.get("limit", "50"),
            "cursor": request.args.get("cursor"),
            "fields": tuple(filter(None, request.args.get("fields", "").split(","))),
        }
        result, status = service.search(payload)
        return jsonify(result), status

    return app
