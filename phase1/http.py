from __future__ import annotations

import os
from pathlib import Path

from flask import Flask, jsonify, request

from phase0.contract import QueryRequest, SearchMode

from .errors import Phase1Error
from .store import Phase1Store
from .storage_location import StorageLocationManager, resolve_data_root

STATIC_DIR = Path(__file__).resolve().parent / "static"
BUILD_ID = "phase41-forge9-live-visibility-search"


def create_app(
    data_root: str | Path,
    *,
    background_startup: bool = False,
    data_root_source: str = "explicit",
    location_config_path: str | Path | None = None,
) -> Flask:
    # LCR3/LCR4 are candidate lanes, not serving truth. Keep them opt-in for
    # the interactive production app: writing and replaying both candidates
    # multiplies the cost of every large import without changing search.
    os.environ.setdefault("LEAD_AGGREGATOR_LCR3_SHADOW_WRITE", "0")
    os.environ.setdefault("LEAD_AGGREGATOR_LCR4_SHADOW_WRITE", "0")
    store = Phase1Store(
        data_root,
        storage_format=os.environ.get(
            "LEAD_AGGREGATOR_STORAGE_FORMAT",
            "segments-v2",
        ),
        defer_startup=background_startup,
    )
    app = Flask(__name__, static_folder=str(STATIC_DIR), static_url_path="/static")
    app.extensions["phase1_store"] = store
    location = StorageLocationManager(
        store,
        config_path=location_config_path,
        root_source=data_root_source,
    )
    app.extensions["storage_location"] = location
    app.config["MAX_CONTENT_LENGTH"] = int(
        os.environ.get(
            "PHASE1_MAX_UPLOAD_BYTES",
            str(48 * 1024 * 1024 * 1024),
        )
    )

    def local_control_error() -> tuple[object, int] | None:
        if request.remote_addr in {"127.0.0.1", "::1"}:
            return None
        if request.remote_addr is None and app.testing:
            return None
        return (
            jsonify(
                {
                    "status": "error",
                    "error": {
                        "code": "local_only",
                        "message": "управление расположением базы доступно только на компьютере сервера",
                    },
                }
            ),
            403,
        )

    @app.get("/")
    def index() -> object:
        return (
            (STATIC_DIR / "index.html").read_text(encoding="utf-8"),
            200,
            {"Content-Type": "text/html; charset=utf-8"},
        )

    @app.get("/leads-api/healthz")
    @app.get("/api/healthz")
    def health() -> object:
        value = store.health()
        value["build"] = BUILD_ID
        return jsonify(value)

    @app.get("/leads-api/readyz")
    @app.get("/api/readyz")
    def ready() -> object:
        value = store.readiness()
        value["build"] = BUILD_ID
        status = 200 if value.get("status") == "ready" else 503
        response = jsonify(value)
        if status != 200:
            response.headers["Cache-Control"] = "no-store"
            response.headers["Retry-After"] = "1"
        return response, status

    @app.get("/leads-api/search")
    @app.get("/api/search")
    def search() -> object:
        try:
            query = request.args.get("q", "")
            mode = SearchMode(request.args.get("mode", "auto"))
            raw_fields = request.args.get("fields", "")
            fields = tuple(item.strip() for item in raw_fields.split(",") if item.strip())
            limit = int(request.args.get("limit", request.args.get("per_page", "50")))
            response = store.search(
                QueryRequest(
                    query=query,
                    mode=mode,
                    fields=fields,
                    limit=limit,
                    cursor=request.args.get("cursor") or None,
                    generation_id=request.args.get("generation_id") or None,
                ),
                import_id=request.args.get("import_id") or None,
            )
            status = 200 if response.complete else 400
            if response.availability.value != "ready":
                status = 503
            return jsonify(response.to_json()), status
        except (Phase1Error, ValueError) as exc:
            return (
                jsonify(
                    {
                        "complete": False,
                        "error": {
                            "code": getattr(exc, "code", "invalid_request"),
                            "message": str(exc),
                        },
                    }
                ),
                400,
            )

    @app.post("/leads-api/upload")
    @app.post("/api/upload")
    def upload() -> object:
        if location.mutation_blocked:
            return (
                jsonify(
                    {
                        "success": False,
                        "error": {
                            "code": "restart_required",
                            "message": "перезапустите приложение после смены расположения базы",
                        },
                    }
                ),
                503,
            )
        uploaded = request.files.get("file")
        if uploaded is None or not uploaded.filename:
            return jsonify({"success": False, "error": "file is required"}), 400
        try:
            result = store.ingest(uploaded.stream, uploaded.filename)
            return jsonify(result.to_json()), 200
        except Phase1Error as exc:
            status = (
                507
                if exc.code == "quota_exceeded"
                else 503
                if exc.code in {
                    "index_not_ready",
                    "repair_required",
                    "restart_required",
                    "location_control_error",
                }
                else 400
            )
            return jsonify({"success": False, "error": {"code": exc.code, "message": exc.message}}), status

    @app.get("/leads-api/imports")
    @app.get("/api/imports")
    def list_imports() -> object:
        try:
            return jsonify({"imports": store.list_imports()})
        except Phase1Error as exc:
            return (
                jsonify(
                    {
                        "imports": None,
                        "complete": False,
                        "error": {"code": exc.code, "message": exc.message},
                    }
                ),
                503
                if exc.code in {
                    "index_not_ready",
                    "repair_required",
                    "restart_required",
                    "location_control_error",
                }
                else 400,
            )

    @app.delete("/leads-api/imports/<import_id>")
    @app.delete("/api/imports/<import_id>")
    def delete_import(import_id: str) -> object:
        if location.mutation_blocked:
            return (
                jsonify(
                    {
                        "success": False,
                        "error": {
                            "code": "restart_required",
                            "message": "перезапустите приложение после смены расположения базы",
                        },
                    }
                ),
                503,
            )
        try:
            result = store.delete_import(import_id)
            return jsonify(result.to_json()), 200
        except Phase1Error as exc:
            status = (
                503
                if exc.code in {"index_not_ready", "repair_required", "restart_required"}
                else 404
                if exc.code == "unknown_import"
                else 400
            )
            return (
                jsonify({"success": False, "error": {"code": exc.code, "message": exc.message}}),
                status,
            )

    @app.get("/leads-api/stats")
    @app.get("/api/stats")
    def stats() -> object:
        value = store.stats()
        status = 200 if value.get("status") not in {"starting", "repair_required"} else 503
        return jsonify(value), status

    @app.get("/leads-api/storage-location")
    @app.get("/api/storage-location")
    def storage_location_status() -> object:
        denied = local_control_error()
        if denied is not None:
            return denied
        return jsonify(location.status())

    @app.post("/leads-api/storage-location/pick")
    @app.post("/api/storage-location/pick")
    def storage_location_pick() -> object:
        denied = local_control_error()
        if denied is not None:
            return denied
        body = request.get_json(silent=True) or {}
        initial_path = body.get("initial_path")
        result = location.pick_target(
            initial_path=initial_path if isinstance(initial_path, str) else None,
        )
        return jsonify(result), 200 if result.get("status") != "error" else 503

    @app.post("/leads-api/storage-location/validate")
    @app.post("/api/storage-location/validate")
    def storage_location_validate() -> object:
        denied = local_control_error()
        if denied is not None:
            return denied
        body = request.get_json(silent=True) or {}
        target = body.get("destination_path") or body.get("path")
        if not isinstance(target, str):
            return (
                jsonify(
                    {
                        "status": "error",
                        "error": {
                            "code": "invalid_path",
                            "message": "укажите путь назначения",
                        },
                    }
                ),
                400,
            )
        result = location.validate_target(target)
        return jsonify(result), 200 if result.get("status") == "valid" else 400

    @app.post("/leads-api/storage-location/operations")
    @app.post("/api/storage-location/operations")
    def storage_location_start() -> object:
        denied = local_control_error()
        if denied is not None:
            return denied
        body = request.get_json(silent=True) or {}
        plan_id = body.get("plan_id")
        if not isinstance(plan_id, str):
            return (
                jsonify(
                    {
                        "status": "error",
                        "error": {
                            "code": "plan_required",
                            "message": "сначала проверьте папку назначения",
                        },
                    }
                ),
                400,
            )
        result = location.start_operation(plan_id)
        return jsonify(result), 202 if result.get("status") == "migrating" else 400

    @app.get("/leads-api/storage-location/operations/<operation_id>")
    @app.get("/api/storage-location/operations/<operation_id>")
    def storage_location_operation(operation_id: str) -> object:
        denied = local_control_error()
        if denied is not None:
            return denied
        result = location.operation_status(operation_id)
        return jsonify(result), 200 if result.get("status") != "error" else 404

    if background_startup:
        store.start_background()
    return app


def main() -> int:
    root, root_source = resolve_data_root()
    port = int(os.environ.get("PORT", "5000"))
    print(f"Lead Aggregator {BUILD_ID}", flush=True)
    print(f"Data root: {root}", flush=True)
    print(
        "HTTP starts immediately. Storage validation continues in the "
        "background; search unlocks only after it passes.",
        flush=True,
    )
    app = create_app(
        root,
        background_startup=True,
        data_root_source=root_source,
    )
    print(f"Serving on http://localhost:{port}", flush=True)
    app.run(
        host=os.environ.get("PHASE1_HOST", "127.0.0.1"),
        port=port,
        debug=False,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
