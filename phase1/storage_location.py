from __future__ import annotations

import json
import os
import shutil
import stat
import threading
import time
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from .backup import BackupError, StorageSnapshotResult, copy_storage_snapshot
from .errors import Phase1Error
from .ids import canonical_json
from .ledger import HARD_LIMIT_BYTES, measure


CONFIG_SCHEMA_VERSION = 1
CONFIG_ENV = "LEAD_AGGREGATOR_CONFIG_PATH"
ROOT_ENV = "LEAD_AGGREGATOR_DATA_ROOT"
MIGRATION_STAGING_PREFIX = ".lead-aggregator-migration-"


class StorageLocationError(Phase1Error):
    """A storage-location request failed a deterministic safety gate."""


@dataclass(frozen=True, slots=True)
class LocationPlan:
    plan_id: str
    classification: str
    action: str
    source_root: str
    target_root: str
    source_generation_id: str | None
    source_manifest_sha256: str | None
    row_count: int
    visible_imports: int
    allocated_bytes: int
    free_bytes: int
    target_generation_id: str | None
    target_manifest_sha256: str | None
    target_row_count: int
    target_visible_imports: int
    target_fence: dict[str, Any] | None
    expires_at: float
    parent_identity: tuple[int, int, str]

    def to_json(self) -> dict[str, Any]:
        return {
            "status": "valid",
            "plan_id": self.plan_id,
            "classification": self.classification,
            "action": self.action,
            "source": {
                "path": self.source_root,
                "generation_id": self.source_generation_id,
                "row_count": self.row_count,
                "visible_imports": self.visible_imports,
                "allocated_bytes": self.allocated_bytes,
            },
            "destination": {
                "path": self.target_root,
                "free_bytes": self.free_bytes,
                "generation_id": self.target_generation_id,
                "manifest_sha256": self.target_manifest_sha256,
                "row_count": self.target_row_count,
                "visible_imports": self.target_visible_imports,
            },
            "expires_at": self.expires_at,
            "warnings": [
                "После успешной проверки приложение потребует перезапуск.",
                "Исходная папка не удаляется автоматически.",
            ],
        }


def default_config_path() -> Path:
    configured = os.environ.get(CONFIG_ENV)
    if configured:
        return Path(configured).expanduser().resolve()
    if os.name == "nt":
        base = Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData/Local"))
        return (base / "LeadAggregator" / "config.json").resolve()
    base = Path(os.environ.get("XDG_CONFIG_HOME", Path.home() / ".config"))
    return (base / "lead-aggregator" / "config.json").resolve()


def _load_config(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise StorageLocationError(
            "location_config_invalid",
            "файл настройки расположения базы повреждён",
        ) from exc
    if not isinstance(value, dict) or value.get("schema_version") != CONFIG_SCHEMA_VERSION:
        raise StorageLocationError(
            "location_config_invalid",
            "неподдерживаемая версия настройки расположения базы",
        )
    active_root = value.get("active_root")
    if active_root is not None and not isinstance(active_root, str):
        raise StorageLocationError(
            "location_config_invalid",
            "активный путь базы имеет неверный формат",
        )
    return value


def _sync_directory(path: Path) -> None:
    if os.name == "nt":
        return
    flags = os.O_RDONLY
    if hasattr(os, "O_DIRECTORY"):
        flags |= os.O_DIRECTORY
    try:
        descriptor = os.open(path, flags)
    except OSError:
        return
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _atomic_json_write(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(f".{path.name}.{uuid.uuid4().hex}.tmp")
    try:
        raw = (canonical_json(value) + "\n").encode("utf-8")
        with temporary.open("wb") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
        _sync_directory(path.parent)
    except BaseException:
        temporary.unlink(missing_ok=True)
        raise


def resolve_data_root(
    explicit_root: str | Path | None = None,
    *,
    config_path: str | Path | None = None,
) -> tuple[Path, str]:
    """Resolve the process root with explicit precedence and a source label."""

    if explicit_root is not None:
        return Path(explicit_root).expanduser().resolve(), "explicit"
    environment_root = os.environ.get(ROOT_ENV)
    if environment_root:
        return Path(environment_root).expanduser().resolve(), "environment"
    config = _load_config(Path(config_path).expanduser().resolve() if config_path else default_config_path())
    configured_root = config.get("active_root")
    if configured_root:
        return Path(configured_root).expanduser().resolve(), "config"
    if os.name == "nt":
        base = Path(os.environ.get("LOCALAPPDATA", Path.home() / "AppData/Local"))
        return (base / "LeadAggregator" / "data").resolve(), "default"
    return (Path.home() / ".local" / "share" / "lead-aggregator").resolve(), "default"


def _lexical_root(value: str | Path) -> Path:
    raw = str(value)
    if not raw.strip() or "\x00" in raw:
        raise StorageLocationError("invalid_path", "путь назначения пустой или содержит недопустимый символ")
    return Path(os.path.abspath(os.path.expanduser(raw)))


def _canonical_root(value: str | Path) -> Path:
    return _lexical_root(value).resolve(strict=False)


def _same_path(left: str | Path, right: str | Path) -> bool:
    return os.path.normcase(os.path.abspath(os.path.expanduser(str(left)))) == (
        os.path.normcase(os.path.abspath(os.path.expanduser(str(right))))
    )


def _is_within(child: Path, parent: Path) -> bool:
    try:
        child.relative_to(parent)
        return True
    except ValueError:
        return False


def _contains_symlink(path: Path) -> bool:
    current = path
    while True:
        if _is_link(current):
            return True
        if current == current.parent:
            return False
        current = current.parent


def _is_link(path: Path) -> bool:
    try:
        info = path.lstat()
    except OSError:
        return False
    if stat.S_ISLNK(info.st_mode):
        return True
    reparse_flag = getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400)
    return bool(getattr(info, "st_file_attributes", 0) & reparse_flag)


def _directory_is_empty(path: Path) -> bool:
    return path.is_dir() and not any(path.iterdir())


def _path_writable(path: Path) -> bool:
    return path.is_dir() and os.access(path, os.W_OK)


def _path_identity(path: Path) -> tuple[int, int, str]:
    if not path.is_dir() or _is_link(path):
        raise StorageLocationError(
            "destination_changed",
            "родительская папка назначения недоступна или является ссылкой",
        )
    try:
        info = path.stat()
    except OSError as exc:
        raise StorageLocationError(
            "destination_changed",
            "не удалось проверить родительскую папку назначения",
        ) from exc
    return int(info.st_dev), int(info.st_ino), str(path.resolve())


def _current_manifest_hash(root: Path) -> str | None:
    pointer = root / "CURRENT"
    if not pointer.is_file():
        return None
    try:
        value = json.loads(pointer.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError):
        return None
    result = value.get("manifest_sha256") if isinstance(value, dict) else None
    return result if isinstance(result, str) else None


def _wide_buffer_pointer(ctypes_module: Any, wintypes_module: Any, buffer: Any) -> Any:
    """Adapt a writable wchar array to a Win32 ``LPWSTR`` parameter."""

    return ctypes_module.cast(buffer, wintypes_module.LPWSTR)


def _pick_windows_folder(initial_path: Path, title: str) -> str | None:
    """Open a Win32 folder dialog without creating a Tk interpreter.

    The Flask request may run on a worker thread. Tkinter/Tcl requires strict
    interpreter-thread ownership and was the source of ``Tcl_AsyncDelete``.
    The shell dialog is a native modal dialog and can safely be owned by the
    foreground browser/console window.
    """

    if os.name != "nt":
        raise StorageLocationError(
            "native_picker_unavailable",
            "окно выбора папки доступно только в Windows-сборке",
        )

    import ctypes
    from ctypes import wintypes

    user32 = ctypes.windll.user32
    kernel32 = ctypes.windll.kernel32
    shell32 = ctypes.windll.shell32
    ole32 = ctypes.windll.ole32
    user32.GetForegroundWindow.restype = wintypes.HWND
    user32.GetForegroundWindow.argtypes = []
    kernel32.GetConsoleWindow.restype = wintypes.HWND
    kernel32.GetConsoleWindow.argtypes = []
    user32.SendMessageW.argtypes = [
        wintypes.HWND,
        wintypes.UINT,
        wintypes.WPARAM,
        wintypes.LPARAM,
    ]
    user32.SendMessageW.restype = ctypes.c_ssize_t
    user32.ShowWindow.argtypes = [wintypes.HWND, ctypes.c_int]
    user32.SetWindowPos.argtypes = [
        wintypes.HWND,
        wintypes.HWND,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_int,
        ctypes.c_int,
        wintypes.UINT,
    ]
    user32.SetForegroundWindow.argtypes = [wintypes.HWND]
    BrowseCallback = ctypes.WINFUNCTYPE(
        ctypes.c_int,
        wintypes.HWND,
        wintypes.UINT,
        wintypes.LPARAM,
        wintypes.LPARAM,
    )

    BFFM_INITIALIZED = 1
    BFFM_SETSELECTIONW = 0x467
    BIF_RETURNONLYFSDIRS = 0x0001
    BIF_EDITBOX = 0x0010
    BIF_NEWDIALOGSTYLE = 0x0040
    HWND_TOPMOST = -1
    SWP_NOSIZE = 0x0001
    SWP_NOMOVE = 0x0002
    SWP_SHOWWINDOW = 0x0040

    class BrowseInfo(ctypes.Structure):
        _fields_ = [
            ("hwndOwner", wintypes.HWND),
            ("pidlRoot", ctypes.c_void_p),
            ("pszDisplayName", wintypes.LPWSTR),
            ("lpszTitle", wintypes.LPCWSTR),
            ("ulFlags", wintypes.UINT),
            ("lpfn", BrowseCallback),
            ("lParam", wintypes.LPARAM),
            ("iImage", ctypes.c_int),
        ]

    shell32.SHBrowseForFolderW.argtypes = [
        ctypes.POINTER(BrowseInfo),
    ]
    shell32.SHBrowseForFolderW.restype = ctypes.c_void_p
    shell32.SHGetPathFromIDListW.argtypes = [ctypes.c_void_p, wintypes.LPWSTR]
    shell32.SHGetPathFromIDListW.restype = wintypes.BOOL
    ole32.CoTaskMemFree.argtypes = [ctypes.c_void_p]
    ole32.CoTaskMemFree.restype = None
    ole32.CoInitializeEx.argtypes = [ctypes.c_void_p, wintypes.DWORD]
    ole32.CoInitializeEx.restype = ctypes.c_long
    ole32.CoUninitialize.argtypes = []
    ole32.CoUninitialize.restype = None

    initial_buffer = ctypes.create_unicode_buffer(str(initial_path))

    def callback(hwnd: int, message: int, _wparam: int, _lparam: int) -> int:
        if message == BFFM_INITIALIZED:
            user32.SendMessageW(
                hwnd,
                BFFM_SETSELECTIONW,
                1,
                ctypes.cast(initial_buffer, ctypes.c_void_p).value,
            )
            user32.ShowWindow(hwnd, 5)
            user32.SetWindowPos(
                hwnd,
                HWND_TOPMOST,
                0,
                0,
                0,
                0,
                SWP_NOSIZE | SWP_NOMOVE | SWP_SHOWWINDOW,
            )
            user32.SetForegroundWindow(hwnd)
        return 0

    callback_ref = BrowseCallback(callback)
    display_name = ctypes.create_unicode_buffer(260)
    owner = int(user32.GetForegroundWindow() or 0)
    if not owner:
        owner = int(kernel32.GetConsoleWindow() or 0)
    info = BrowseInfo(
        hwndOwner=owner,
        pidlRoot=None,
        pszDisplayName=_wide_buffer_pointer(ctypes, wintypes, display_name),
        lpszTitle=title,
        ulFlags=BIF_RETURNONLYFSDIRS | BIF_EDITBOX | BIF_NEWDIALOGSTYLE,
        lpfn=callback_ref,
        lParam=0,
        iImage=0,
    )
    try:
        com_result = int(ole32.CoInitializeEx(None, 0x2))
        if com_result not in {0, 1}:
            raise StorageLocationError(
                "native_picker_com_init_failed",
                f"Windows не инициализировала COM для окна выбора папки: HRESULT 0x{com_result & 0xffffffff:08X}",
            )
        try:
            pidl = shell32.SHBrowseForFolderW(ctypes.byref(info))
            if not pidl:
                return None
            try:
                selected_buffer = ctypes.create_unicode_buffer(32768)
                if not shell32.SHGetPathFromIDListW(
                    pidl,
                    _wide_buffer_pointer(ctypes, wintypes, selected_buffer),
                ):
                    raise StorageLocationError(
                        "native_picker_failed",
                        "Windows не вернула путь выбранной папки",
                    )
                return selected_buffer.value
            finally:
                ole32.CoTaskMemFree(pidl)
        finally:
            ole32.CoUninitialize()
    except (OSError, RuntimeError) as exc:
        raise StorageLocationError(
            "native_picker_failed",
            f"не удалось открыть Windows-диалог выбора папки: {exc}",
        ) from exc


class StorageLocationManager:
    """Deep control-plane module for selecting and migrating the data root.

    The active ``Phase1Store`` remains bound to one immutable root for its
    entire lifetime. A successful operation writes a complete, validated
    destination and commits an external configuration record; the process is
    then restarted by the launcher. Search and the storage formats are not
    live-swapped.
    """

    def __init__(
        self,
        store: Any,
        *,
        config_path: str | Path | None = None,
        root_source: str = "explicit",
        operation_ttl_seconds: float = 15 * 60,
        folder_picker: Callable[[Path, str], str | None] | None = None,
    ):
        self.store = store
        self.current_root = Path(store.data_root).resolve()
        self.config_path = (
            Path(config_path).expanduser().resolve()
            if config_path is not None
            else default_config_path()
        )
        self.root_source = root_source
        self.operation_ttl_seconds = float(operation_ttl_seconds)
        self._lock = threading.RLock()
        self._plans: dict[str, LocationPlan] = {}
        self._operation: dict[str, Any] | None = None
        self._thread: threading.Thread | None = None
        self._picker_lock = threading.Lock()
        self._folder_picker = folder_picker
        self._control_error: dict[str, str] | None = None
        self._configured_root = self.current_root
        if hasattr(self.store, "set_mutation_gate"):
            self.store.set_mutation_gate(self._assert_mutation_allowed)
        if (
            hasattr(self.store, "add_startup_callback")
            and self.store.readiness().get("status") == "starting"
        ):
            self.store.add_startup_callback(self._finalize_after_restart)
        else:
            self._finalize_after_restart()

    @property
    def mutation_blocked(self) -> bool:
        with self._lock:
            return bool(
                (
                    self._operation
                    and self._operation.get("status")
                    in {"migrating", "restart_required"}
                )
                or self._control_error is not None
            )

    def _assert_mutation_allowed(self) -> None:
        with self._lock:
            if self._operation and self._operation.get("status") in {
                "migrating",
                "restart_required",
            }:
                raise StorageLocationError(
                    "restart_required",
                    "перезапустите приложение после смены расположения базы",
                )
            if self._control_error is not None:
                raise StorageLocationError(
                    "location_control_error",
                    self._control_error["message"],
                )

    def _finalize_after_restart(self) -> None:
        try:
            config = _load_config(self.config_path)
            self._reconcile_source_fence(config)
            active_root = config.get("active_root")
            if isinstance(active_root, str):
                self._configured_root = _canonical_root(active_root)
            transaction = config.get("transaction")
            if (
                isinstance(transaction, dict)
                and transaction.get("state") == "restart_required"
            and not _same_path(self._configured_root, self.current_root)
            ):
                self._set_control_error(
                    "restart_required",
                    "эта папка больше не является активной после переноса; перезапустите приложение",
                )
                return
            if (
                isinstance(transaction, dict)
                and transaction.get("state") == "restart_required"
                and _same_path(self._configured_root, self.current_root)
            ):
                if not self._restart_target_matches(transaction):
                    self._set_control_error(
                        "location_verification_failed",
                        "после перезапуска папка базы не совпала с проверенной целью переноса",
                    )
                    return
                readiness = self.store.readiness()
                if readiness["status"] in {"ready", "search_unavailable"}:
                    updated = dict(config)
                    updated["transaction"] = {
                        **transaction,
                        "state": "complete",
                        "completed_at": time.time(),
                    }
                    _atomic_json_write(self.config_path, updated)
                    if not self._source_fence_has_error():
                        self._set_control_error(None, None)
        except Phase1Error as exc:
            self._set_control_error(exc.code, exc.message)
        except OSError as exc:
            self._set_control_error(
                "location_control_unavailable",
                f"не удалось завершить проверку расположения базы: {exc}",
            )
        except Exception as exc:
            self._set_control_error(
                "location_control_failed",
                f"не удалось завершить проверку расположения базы: {exc}",
            )

    def _set_control_error(
        self,
        code: str | None,
        message: str | None,
    ) -> None:
        with self._lock:
            self._control_error = (
                {"code": code, "message": message}
                if code is not None and message is not None
                else None
            )

    def _reconcile_source_fence(self, config: dict[str, Any]) -> None:
        fence_error = getattr(self.store.manager, "migration_fence_error", None)
        if fence_error is not None:
            self._set_control_error(
                "migration_fence_invalid",
                "файл защиты переноса повреждён; проверьте расположение базы",
            )
            return
        fence = getattr(self.store.manager, "migration_fence", None)
        if fence is None:
            return
        active_root = config.get("active_root")
        configured_root = (
            _canonical_root(active_root)
            if isinstance(active_root, str)
            else self.current_root
        )
        if not _same_path(configured_root, self.current_root):
            return
        transaction = config.get("transaction")
        if (
            isinstance(transaction, dict)
            and transaction.get("state") == "restart_required"
            and transaction.get("action") == "attach_existing"
            and _same_path(transaction.get("target_root", ""), self.current_root)
            and _same_path(transaction.get("source_root", ""), fence.get("target_root", ""))
            and _same_path(fence.get("source_root", ""), self.current_root)
        ):
            self.store.manager.clear_migration_fence()
            return
        matches_target = (
            isinstance(transaction, dict)
            and transaction.get("state") == "restart_required"
            and transaction.get("id") == fence.get("operation_id")
            and _same_path(transaction.get("target_root", ""), fence.get("target_root", ""))
            and _same_path(active_root or "", fence.get("target_root", ""))
        )
        if not matches_target:
            self._set_control_error(
                "migration_transaction_missing",
                "защита переноса не подтверждена текущей конфигурацией; запись заблокирована",
            )

    def _source_fence_has_error(self) -> bool:
        if getattr(self.store.manager, "migration_fence_error", None) is not None:
            return True
        try:
            return getattr(self.store.manager, "migration_fence", None) is not None
        except Phase1Error:
            return True

    def _restart_target_matches(self, transaction: dict[str, Any]) -> bool:
        if transaction.get("target_root") != str(self.current_root):
            return False
        action = transaction.get("action")
        if action == "migrate":
            expected_manifest = transaction.get("target_manifest_sha256")
            return (
                isinstance(expected_manifest, str)
                and _current_manifest_hash(self.current_root) == expected_manifest
            )
        if action == "attach_existing":
            expected_manifest = transaction.get("target_manifest_sha256")
            expected_generation = transaction.get("target_generation_id")
            readiness = self.store.readiness()
            return (
                readiness["status"] == "ready"
                and isinstance(expected_manifest, str)
                and _current_manifest_hash(self.current_root) == expected_manifest
                and (
                    expected_generation is None
                    or readiness.get("generation_id") == expected_generation
                )
            )
        if action == "direct_select":
            readiness = self.store.readiness()
            if readiness["status"] != "search_unavailable":
                return False
            try:
                stats = self.store.stats()
            except Phase1Error:
                return False
            return (
                stats.get("current_generation") is None
                and int(stats.get("imports", 0)) == 0
                and int(stats.get("visible_imports", 0)) == 0
            )
        return False

    def _summary(self) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        readiness = self.store.readiness()
        if readiness["status"] in {"starting", "repair_required"}:
            return readiness, None
        try:
            stats = self.store.stats()
        except Phase1Error:
            stats = None
        return readiness, stats

    def status(self) -> dict[str, Any]:
        readiness, stats = self._summary()
        with self._lock:
            operation = dict(self._operation) if self._operation else None
            configured_root = self._configured_root
            control_error = dict(self._control_error) if self._control_error else None
        if operation is not None:
            status = str(operation["status"])
        elif readiness is None:
            status = "starting"
        else:
            status = str(readiness["status"])
        data = None
        if stats is not None:
            data = {
                "empty": stats.get("current_generation") is None
                and int(stats.get("imports", 0)) == 0,
                "row_count": int(readiness.get("row_count") or 0),
                "visible_imports": int(stats.get("visible_imports", 0)),
                "generation_id": readiness.get("generation_id"),
            }
        return {
            "schema_version": CONFIG_SCHEMA_VERSION,
            "status": status,
            "readiness_error": (
                dict(readiness.get("error") or {})
                if readiness is not None and readiness.get("error")
                else None
            ),
            "active": {
                "path": str(self.current_root),
                "source": self.root_source,
                "exists": self.current_root.exists(),
                "directory": self.current_root.is_dir(),
                "writable": _path_writable(self.current_root),
            },
            "configured": {
                "path": str(configured_root),
                "source": "config" if configured_root != self.current_root else self.root_source,
            },
            "data": data,
            "operation": operation,
            "control_error": control_error,
            "restart_required": status == "restart_required",
            "config_path": str(self.config_path),
            "capabilities": {
                "path_text_entry": True,
                "browser_directory_picker": "advisory_only",
                "native_path_picker": os.name == "nt",
            },
        }

    def _error(self, code: str, message: str) -> dict[str, Any]:
        return {"status": "error", "error": {"code": code, "message": message}}

    def pick_target(self, initial_path: str | Path | None = None) -> dict[str, Any]:
        """Open the server's native folder picker and return its path.

        The browser cannot expose an arbitrary absolute path on the machine
        running Flask. This adapter deliberately opens the native dialog in
        the local server process. On non-Windows systems, the text-path flow
        remains available.
        """

        if not self._picker_lock.acquire(blocking=False):
            return self._error(
                "native_picker_busy",
                "окно выбора папки уже открыто",
            )
        try:
            initial = self.current_root
            if initial_path:
                try:
                    candidate = _canonical_root(initial_path)
                    if candidate.is_dir() and not _is_link(candidate):
                        initial = candidate
                except StorageLocationError:
                    pass

            dialog_title = "Выберите папку для хранения базы данных"
            try:
                if self._folder_picker is not None:
                    selected = self._folder_picker(initial, dialog_title)
                else:
                    selected = _pick_windows_folder(initial, dialog_title)
                if not selected:
                    return {"status": "cancelled"}
                return {
                    "status": "selected",
                    "path": str(_canonical_root(selected)),
                }
            except StorageLocationError as exc:
                return self._error(exc.code, exc.message)
            except Exception as exc:
                return self._error(
                    "native_picker_failed",
                    f"не удалось открыть окно выбора папки: {exc}",
                )
        finally:
            self._picker_lock.release()

    def _inspect_existing_target(
        self,
        target: Path,
    ) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
        """Read-only admission check for an existing Lead Aggregator root."""

        required = (
            target / "CURRENT",
            target / "catalog" / "catalog.sqlite3",
            target / "catalog" / "cursor.key",
        )
        if not all(path.is_file() for path in required):
            return None, self._error(
                "destination_not_empty",
                "папка назначения не пуста и не является проверенной базой Lead Aggregator",
            )
        from .store import Phase1Store

        target_store = None
        try:
            target_store = Phase1Store(
                target,
                storage_format=self.store.storage_format,
            )
            readiness = target_store.readiness()
            if readiness["status"] != "ready":
                detail = readiness.get("error") or {}
                return None, self._error(
                    "existing_database_not_ready",
                    str(
                        detail.get(
                            "message",
                            "выбранная база не прошла проверку целостности",
                        )
                    ),
                )
            fence_error = getattr(target_store.manager, "migration_fence_error", None)
            if fence_error is not None:
                return None, self._error(
                    "existing_database_fence_invalid",
                    "в выбранной базе повреждён файл защиты переноса",
                )
            target_fence = getattr(target_store.manager, "migration_fence", None)
            if target_fence is not None:
                if target_fence.get("state") != "cutover":
                    return None, self._error(
                        "existing_database_migration_incomplete",
                        "выбранная база содержит незавершённый перенос",
                    )
                if not _same_path(
                    target_fence.get("target_root", ""),
                    self.current_root,
                ):
                    return None, self._error(
                        "existing_database_fenced",
                        "выбранная база связана с другим незавершённым расположением",
                    )
            manifest_sha256 = _current_manifest_hash(target)
            generation_id = readiness.get("generation_id")
            if not isinstance(manifest_sha256, str) or not isinstance(generation_id, str):
                return None, self._error(
                    "existing_database_invalid",
                    "у выбранной базы отсутствует проверенный CURRENT",
                )
            stats = target_store.stats()
            return {
                "generation_id": generation_id,
                "manifest_sha256": manifest_sha256,
                "row_count": int(readiness.get("row_count") or 0),
                "visible_imports": int(stats.get("visible_imports", 0)),
                "fence": dict(target_fence) if target_fence is not None else None,
            }, None
        except Phase1Error as exc:
            return None, self._error(
                "existing_database_invalid",
                exc.message,
            )
        except OSError as exc:
            return None, self._error(
                "existing_database_unavailable",
                f"не удалось прочитать выбранную базу: {exc}",
            )
        finally:
            if target_store is not None:
                target_store.close()

    def validate_target(self, target_root: str | Path) -> dict[str, Any]:
        with self._lock:
            if self._operation and self._operation.get("status") in {
                "migrating",
                "restart_required",
            }:
                return self._error(
                    "operation_in_progress",
                    "сначала завершите текущую операцию и перезапустите приложение",
                )
        if self.root_source in {"explicit", "environment"}:
            return self._error(
                "configuration_locked",
                "расположение зафиксировано параметром запуска или окружением",
            )
        readiness, stats = self._summary()
        if readiness is None or readiness["status"] == "starting":
            return self._error("source_not_ready", "хранилище ещё проверяется")
        if readiness["status"] == "repair_required":
            source_error = readiness.get("error") or {}
            detail = source_error.get("message") or "исходное хранилище требует восстановления"
            code = source_error.get("code")
            if code:
                detail = f"{code}: {detail}"
            return self._error("source_not_ready", detail)
        with self._lock:
            control_error = dict(self._control_error) if self._control_error else None
        if control_error is not None and control_error["code"] in {
            "migration_fence_invalid",
            "migration_transaction_missing",
            "restart_required",
        }:
            return self._error(
                "location_control_error",
                f"{control_error['code']}: {control_error['message']}",
            )

        try:
            lexical_target = _lexical_root(target_root)
        except StorageLocationError as exc:
            return self._error(exc.code, exc.message)
        if _contains_symlink(lexical_target):
            return self._error(
                "path_is_symlink",
                "путь назначения содержит символическую ссылку или junction",
            )
        target = lexical_target.resolve(strict=False)
        source = self.current_root
        if target == source:
            return self._error("same_root", "папка назначения совпадает с текущей")
        if _is_within(target, source) or _is_within(source, target):
            return self._error(
                "path_overlap",
                "исходная и новая папки не должны быть вложены друг в друга",
            )
        source_empty = bool(
            stats is not None
            and data_empty(stats, readiness)
        )
        target_details: dict[str, Any] = {}
        if target.exists():
            if not target.is_dir():
                return self._error("path_is_file", "путь назначения указывает на файл")
            if not _directory_is_empty(target):
                if not source_empty:
                    return self._error("destination_not_empty", "папка назначения не пуста")
                existing, error = self._inspect_existing_target(target)
                if error is not None:
                    return error
                assert existing is not None
                target_details = existing
        parent = target.parent
        if not parent.is_dir():
            return self._error("destination_parent_missing", "родительская папка назначения отсутствует")
        if not _path_writable(parent):
            return self._error("destination_not_writable", "нет прав на запись в папку назначения")
        try:
            free_bytes = int(shutil.disk_usage(parent).free)
        except OSError as exc:
            return self._error("destination_unavailable", str(exc))

        action = (
            "attach_existing"
            if target_details
            else "direct_select"
            if source_empty
            else "migrate"
        )
        classification = (
            "existing"
            if target_details
            else "empty"
            if source_empty
            else "populated"
        )
        allocated = 0
        if not source_empty:
            try:
                allocated = measure(source).total_allocated_bytes
            except OSError as exc:
                return self._error("source_unavailable", str(exc))
        required = max(4096, allocated + 64 * 1024 * 1024 if not source_empty else 4096)
        if free_bytes < required:
            return self._error(
                "insufficient_space",
                "на диске назначения недостаточно свободного места для безопасного переноса",
            )
        plan = LocationPlan(
            plan_id=f"locplan-{uuid.uuid4().hex}",
            classification=classification,
            action=action,
            source_root=str(source),
            target_root=str(target),
            source_generation_id=readiness.get("generation_id"),
            source_manifest_sha256=_current_manifest_hash(source),
            row_count=int(readiness.get("row_count") or 0),
            visible_imports=int((stats or {}).get("visible_imports", 0)),
            allocated_bytes=allocated,
            free_bytes=free_bytes,
            target_generation_id=target_details.get("generation_id"),
            target_manifest_sha256=target_details.get("manifest_sha256"),
            target_row_count=int(target_details.get("row_count", 0)),
            target_visible_imports=int(target_details.get("visible_imports", 0)),
            target_fence=target_details.get("fence"),
            expires_at=time.time() + self.operation_ttl_seconds,
            parent_identity=_path_identity(parent),
        )
        with self._lock:
            self._plans[plan.plan_id] = plan
        return plan.to_json()

    def start_operation(self, plan_id: str) -> dict[str, Any]:
        with self._lock:
            plan = self._plans.get(plan_id)
            if plan is None or plan.expires_at < time.time():
                return self._error("plan_expired", "план проверки истёк, проверьте папку ещё раз")
            if self._operation and self._operation.get("status") in {
                "migrating",
                "restart_required",
            }:
                return {
                    "status": str(self._operation["status"]),
                    "operation": dict(self._operation),
                    "restart_required": self._operation["status"] == "restart_required",
                }
            operation_id = f"locop-{uuid.uuid4().hex}"
            self._operation = {
                "id": operation_id,
                "kind": plan.action,
                "status": "migrating",
                "phase": "preflight",
                "percent": 0,
                "message": "Проверяю папку назначения",
                "source_root": plan.source_root,
                "destination_root": plan.target_root,
                "verification": None,
                "error": None,
                "restart_required": False,
            }
            self._thread = threading.Thread(
                target=self._run_operation,
                args=(operation_id, plan),
                name="lead-aggregator-storage-location",
                daemon=True,
            )
            self._thread.start()
            return {
                "status": "migrating",
                "operation": dict(self._operation),
                "restart_required": False,
            }

    def operation_status(self, operation_id: str) -> dict[str, Any]:
        with self._lock:
            if self._operation is None or self._operation.get("id") != operation_id:
                return self._error("operation_not_found", "операция переноса не найдена")
            return {
                "status": self._operation["status"],
                "operation": dict(self._operation),
                "restart_required": bool(self._operation.get("restart_required")),
            }

    def _set_operation(self, **updates: Any) -> None:
        with self._lock:
            if self._operation is not None:
                self._operation.update(updates)

    def _commit_config(
        self,
        *,
        operation_id: str,
        target: Path,
        action: str,
        source_manifest_sha256: str | None,
        target_manifest_sha256: str | None,
        target_generation_id: str | None,
    ) -> None:
        current = _load_config(self.config_path)
        _atomic_json_write(
            self.config_path,
            {
                **current,
                "schema_version": CONFIG_SCHEMA_VERSION,
                "active_root": str(target),
                "previous_root": str(self.current_root),
                "updated_at": time.time(),
                "transaction": {
                    "id": operation_id,
                    "state": "restart_required",
                    "action": action,
                    "source_root": str(self.current_root),
                    "target_root": str(target),
                    "source_manifest_sha256": source_manifest_sha256,
                    "target_manifest_sha256": target_manifest_sha256,
                    "target_generation_id": target_generation_id,
                },
            },
        )
        self._configured_root = target
        self._set_control_error(None, None)

    def _install_target(self, stage: Path, target: Path) -> bool:
        created_target = False
        if target.exists():
            if _is_link(target):
                raise StorageLocationError(
                    "destination_changed",
                    "папка назначения стала ссылкой во время операции",
                )
            if not _directory_is_empty(target):
                raise StorageLocationError(
                    "destination_changed",
                    "папка назначения изменилась во время операции",
                )
            target.rmdir()
        else:
            created_target = True
        os.replace(stage, target)
        _sync_directory(target.parent)
        return created_target

    @staticmethod
    def _revalidate_parent(target: Path, plan: LocationPlan) -> None:
        if _path_identity(target.parent) != plan.parent_identity:
            raise StorageLocationError(
                "destination_changed",
                "родительская папка назначения изменилась во время операции",
            )

    def _revalidate_existing_target(
        self,
        target: Path,
        plan: LocationPlan,
    ) -> None:
        details, error = self._inspect_existing_target(target)
        if error is not None:
            raise StorageLocationError(
                str(error["error"]["code"]),
                str(error["error"]["message"]),
            )
        assert details is not None
        if (
            details["manifest_sha256"] != plan.target_manifest_sha256
            or details["generation_id"] != plan.target_generation_id
            or details["row_count"] != plan.target_row_count
            or details["visible_imports"] != plan.target_visible_imports
            or details.get("fence") != plan.target_fence
        ):
            raise StorageLocationError(
                "destination_changed",
                "выбранная база изменилась после проверки; проверьте папку ещё раз",
            )

    def _prepare_empty_target(self, target: Path) -> bool:
        created_target = False
        try:
            if target.exists():
                if _is_link(target):
                    raise StorageLocationError(
                        "destination_changed",
                        "папка назначения стала ссылкой во время операции",
                    )
                if not _directory_is_empty(target):
                    raise StorageLocationError(
                        "destination_changed",
                        "папка назначения изменилась во время операции",
                    )
            else:
                if os.name != "nt" and hasattr(os, "O_NOFOLLOW"):
                    descriptor = os.open(
                        target.parent,
                        os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                    )
                    try:
                        os.mkdir(target.name, mode=0o700, dir_fd=descriptor)
                    finally:
                        os.close(descriptor)
                else:
                    target.mkdir(parents=True, exist_ok=False)
                created_target = True
            if _is_link(target):
                raise StorageLocationError(
                    "destination_changed",
                    "папка назначения стала ссылкой во время операции",
                )
            from .store import Phase1Store

            empty_store = Phase1Store(target, storage_format=self.store.storage_format)
            try:
                readiness = empty_store.readiness()
                if readiness["status"] != "search_unavailable":
                    raise StorageLocationError(
                        "destination_validation_failed",
                        "новая папка не является пустым хранилищем",
                    )
            finally:
                empty_store.close()
            return created_target
        except BaseException:
            if created_target:
                shutil.rmtree(target, ignore_errors=True)
            raise

    def _run_operation(self, operation_id: str, plan: LocationPlan) -> None:
        target = Path(plan.target_root)
        stage: Path | None = None
        installed = False
        created_target = False
        config_committed = False
        migration_fence = None
        try:
            self._set_operation(phase="quiescing", percent=10, message="Блокирую изменения на время проверки")
            with self.store.migration_barrier(
                operation_id=operation_id,
                target_root=target,
            ) as migration_fence:
                self._revalidate_parent(target, plan)
                if plan.action == "direct_select":
                    self._set_operation(phase="initializing", percent=35, message="Создаю пустое хранилище")
                    created_target = self._prepare_empty_target(target)
                    target_manifest_sha256 = None
                    target_generation_id = None
                    self._set_operation(phase="verified", percent=75, message="Пустое хранилище проверено")
                elif plan.action == "attach_existing":
                    self._set_operation(
                        phase="verifying_existing",
                        percent=55,
                        message="Повторно проверяю существующую базу",
                    )
                    self._revalidate_existing_target(target, plan)
                    target_manifest_sha256 = plan.target_manifest_sha256
                    target_generation_id = plan.target_generation_id
                    self._set_operation(
                        phase="verified",
                        percent=75,
                        message="Существующая база проверена",
                    )
                else:
                    stage = target.parent / f"{MIGRATION_STAGING_PREFIX}{operation_id}"
                    self._set_operation(phase="copying", percent=20, message="Копирую проверенное хранилище")
                    snapshot = copy_storage_snapshot(
                        self.current_root,
                        stage,
                        source_store=self.store,
                        max_bytes=HARD_LIMIT_BYTES,
                        writer_locked=True,
                    )
                    self._set_operation(phase="verified", percent=70, message="Проверяю новую папку")
                    self._validate_target_store(stage, plan, snapshot)
                    target_manifest_sha256 = snapshot.current_manifest_sha256
                    target_generation_id = plan.source_generation_id
                    self._remove_runtime_artifacts(stage)
                    self._revalidate_parent(target, plan)
                    created_target = self._install_target(stage, target)
                    installed = True
                    stage = None
                self._set_operation(phase="committing", percent=90, message="Сохраняю новое расположение")
                if migration_fence is None:
                    raise StorageLocationError(
                        "migration_fence_missing",
                        "не удалось установить защиту исходной папки на время переноса",
                    )
                migration_fence.mark_cutover(target_manifest_sha256)
                try:
                    self._commit_config(
                        operation_id=operation_id,
                        target=target,
                        action=plan.action,
                        source_manifest_sha256=plan.source_manifest_sha256,
                        target_manifest_sha256=target_manifest_sha256,
                        target_generation_id=target_generation_id,
                    )
                except BaseException:
                    migration_fence.preserve()
                    raise
                migration_fence.preserve()
                config_committed = True
            self._set_operation(
                status="restart_required",
                phase="restart_required",
                percent=100,
                message=(
                    "Существующая база подключена. Перезапустите приложение."
                    if plan.action == "attach_existing"
                    else "Новая папка готова. Перезапустите приложение."
                ),
                verification={
                    "source_generation_id": plan.source_generation_id,
                    "target_path": str(target),
                    "source_preserved": self.current_root.exists(),
                },
                restart_required=True,
            )
        except (BackupError, StorageLocationError, Phase1Error, OSError) as exc:
            if stage is not None:
                shutil.rmtree(stage, ignore_errors=True)
            if (
                not config_committed
                and installed
                and target.exists()
                and not (
                    migration_fence is not None
                    and migration_fence.should_preserve
                )
            ):
                shutil.rmtree(target, ignore_errors=True)
            if (
                not config_committed
                and plan.action == "direct_select"
                and created_target
                and target.exists()
            ):
                shutil.rmtree(target, ignore_errors=True)
            self._set_operation(
                status="failed",
                phase="failed",
                percent=0,
                message="Перенос не выполнен; исходная папка сохранена.",
                error={
                    "code": getattr(exc, "code", "storage_location_failed"),
                    "message": getattr(exc, "message", str(exc)),
                },
                restart_required=False,
            )
        except BaseException as exc:
            if stage is not None:
                shutil.rmtree(stage, ignore_errors=True)
            self._set_operation(
                status="failed",
                phase="failed",
                percent=0,
                message="Перенос остановлен; исходная папка сохранена.",
                error={"code": "storage_location_failed", "message": str(exc)},
                restart_required=False,
            )

    def _validate_target_store(
        self,
        stage: Path,
        plan: LocationPlan,
        snapshot: StorageSnapshotResult,
    ) -> None:
        from .store import Phase1Store

        target_store = Phase1Store(stage, storage_format=self.store.storage_format)
        try:
            verification = target_store.verify()
            if verification["generation_id"] != plan.source_generation_id:
                raise StorageLocationError(
                    "migration_verification_failed",
                    "текущее поколение не совпало после переноса",
                )
            if verification["row_count"] != plan.row_count:
                raise StorageLocationError(
                    "migration_verification_failed",
                    "количество записей не совпало после переноса",
                )
            target_imports = [
                str(item["import_id"])
                for item in target_store.list_imports()
                if item["visible"]
            ]
            source_imports = [
                str(item["import_id"])
                for item in self.store.list_imports()
                if item["visible"]
            ]
            if target_imports != source_imports:
                raise StorageLocationError(
                    "migration_verification_failed",
                    "список активных баз не совпал после переноса",
                )
            if snapshot.current_manifest_sha256 != _current_manifest_hash(stage):
                raise StorageLocationError(
                    "migration_verification_failed",
                    "хеш CURRENT не совпал после переноса",
                )
        finally:
            target_store.close()

    @staticmethod
    def _remove_runtime_artifacts(root: Path) -> None:
        for name in ("locks", "leases", "staging", "scratch"):
            shutil.rmtree(root / name, ignore_errors=True)


def data_empty(stats: dict[str, Any], readiness: dict[str, Any]) -> bool:
    return (
        int(stats.get("visible_imports", 0)) == 0
        and int(readiness.get("row_count") or 0) == 0
    )


__all__ = [
    "CONFIG_ENV",
    "CONFIG_SCHEMA_VERSION",
    "ROOT_ENV",
    "LocationPlan",
    "StorageLocationError",
    "StorageLocationManager",
    "default_config_path",
    "resolve_data_root",
]
