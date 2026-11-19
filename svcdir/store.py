"""Consistent, versioned service-discovery directory backed by SQLite.

Design summary
-------------
* The directory is never edited in place.  Every accepted change creates a new
  immutable *version* that contains the complete directory, and publishing a
  version is a single ``UPDATE meta ... current_version`` statement.
* A reader pins one version inside one SQLite read transaction (WAL snapshot
  isolation), so it can never observe a mixture of the directory before and
  after a restore.  Old versions and their rows are never deleted.
* A named backup pins the current version id at a single commit point, so it is
  always a complete directory even while writes keep arriving.
* A restore is: mark a lease -> validate the backup -> atomically create a new
  version copied from the backup and switch ``current_version``.  The switch is
  one transaction: after a crash/restart the directory is either the original
  version or the complete restored version, never a partial one.
* While a restore holds a live lease, writes are rejected with
  ``RestoreInProgress``.  An expired lease (crashed restorer) is reclaimed, and
  a restorer that lost its lease aborts instead of overwriting newer state.
"""

from __future__ import annotations

import contextlib
import errno
import fcntl
import hashlib
import hmac
import json
import os
import re
import secrets
import sqlite3
import tempfile
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.parse import quote

from .errors import (
    BackupNameTaken,
    BackupValidationError,
    ConflictError,
    DatabaseBusy,
    DatabaseError,
    DirectoryError,
    InputError,
    NotFoundError,
    RestoreInProgress,
    StorageUnavailable,
)

SCHEMA_VERSION = 1
BACKUP_FORMAT = "svcdir-backup-v1"
MAX_SERVICES = 5000
MAX_ADDRESS_LENGTH = 512
MAX_BACKUP_NAME_LENGTH = 64
MAX_NOTE_LENGTH = 200

# Identity bookkeeping on the data volume.
#
# ``MARKER_FORMAT`` is the marker file schema; the marker (not the database)
# survives a moved-away database and lets the store tell three situations
# apart without ever creating a replacement file:
#   * a genuinely fresh volume (no marker, no database) -> build a new one;
#   * a volume whose database was removed (marker, no database) -> 503;
#   * a foreign database dropped at the path (instance id mismatch) -> 503.
MARKER_FORMAT = "svcdir-marker-v1"
MARKER_STATE_INITIALIZING = "initializing"
MARKER_STATE_READY = "ready"
INSTANCE_ID_RE = re.compile(r"[0-9a-f]{32}\Z")

SERVICE_NAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}\Z")
DIGEST_RE = re.compile(r"[0-9a-f]{64}\Z")

_RESTORE_KEYS = (
    "restore_state",
    "restore_backup",
    "restore_owner",
    "restore_started_at",
    "restore_lease_until",
)


# ---------------------------------------------------------------------------
# Input validation


def _text(raw: Any, field: str) -> str:
    if not isinstance(raw, str):
        raise InputError(f"{field}必须是字符串")
    return raw.strip()


def validate_service_name(raw: Any) -> str:
    name = _text(raw, "服务名")
    if not SERVICE_NAME_RE.fullmatch(name):
        raise InputError(
            "服务名不合法：需以字母或数字开头，仅可包含字母、数字、'_'、'.'、':'、'-'，"
            "长度 1-128"
        )
    return name


def validate_address(raw: Any) -> str:
    address = _text(raw, "目标地址")
    if not address:
        raise InputError("目标地址不能为空")
    if len(address) > MAX_ADDRESS_LENGTH:
        raise InputError(f"目标地址过长（最多 {MAX_ADDRESS_LENGTH} 个字符）")
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in address):
        raise InputError("目标地址不能包含空白或控制字符")
    return address


def validate_backup_name(raw: Any) -> str:
    name = _text(raw, "备份名称")
    if not name:
        raise InputError("备份名称不能为空")
    if len(name) > MAX_BACKUP_NAME_LENGTH:
        raise InputError(f"备份名称过长（最多 {MAX_BACKUP_NAME_LENGTH} 个字符）")
    if "/" in name or "\\" in name or name in (".", ".."):
        raise InputError("备份名称不能包含路径分隔符")
    if any(ch.isspace() or ord(ch) < 32 or ord(ch) == 127 for ch in name):
        raise InputError("备份名称不能包含空白或控制字符")
    return name


def _clean_note(raw: Any) -> str:
    if not isinstance(raw, str):
        return ""
    return raw.strip()[:MAX_NOTE_LENGTH]


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def _compute_digest(backup_name: str, version_id: int, entries: tuple[tuple[str, str], ...]) -> str:
    payload = json.dumps(
        {
            "format": BACKUP_FORMAT,
            "backup": backup_name,
            "version": version_id,
            "entries": [{"service": s, "address": a} for s, a in entries],
        },
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def _translate_db_error(exc: sqlite3.Error) -> DirectoryError:
    message = str(exc).lower()
    if "locked" in message or "busy" in message:
        return DatabaseBusy()
    # Read-only connection probing a database whose file is gone, a foreign
    # file that is not SQLite, or an I/O failure on the volume.
    if isinstance(exc, sqlite3.OperationalError):
        if "unable to open" in message or "no such file" in message:
            return StorageUnavailable(
                "database_missing",
                "目录数据库文件缺失：数据卷上找不到本实例的 SQLite 库，"
                "服务不会自动补建空库，请把原数据库文件放回原位后刷新页面",
            )
        if "disk i/o" in message or "i/o error" in message:
            return StorageUnavailable(
                "database_io_error",
                "目录数据库所在数据卷发生 I/O 错误，暂时无法访问",
            )
    if isinstance(exc, sqlite3.DatabaseError) and (
        "file is not a database" in message or "file is encrypted" in message
    ):
        return StorageUnavailable(
            "database_unreadable",
            "目录数据库文件无法识别（不是有效的 SQLite 数据库或已损坏），"
            "服务拒绝写入该文件，请检查数据卷上的文件是否被替换",
        )
    return DatabaseError()


@dataclass(frozen=True)
class BackupValidation:
    name: str
    version_id: int
    entry_count: int
    digest: str
    created_at: str


class _PinnedView:
    """Read-only accessor bound to one already-started read transaction."""

    def __init__(self, conn: sqlite3.Connection, store: "DirectoryStore") -> None:
        self._conn = conn
        self._store = store
        self.version = store._current_version(conn)
        self.restore = store._restore_summary(conn)

    @property
    def restore_in_progress(self) -> bool:
        return self.restore.get("state") == "restoring"

    def resolve(self, name: str | None = None) -> dict:
        service = validate_service_name(name) if name is not None else None
        if service is None:
            rows = self._store._entries(self._conn, self.version)
            return {
                "version": self.version,
                "count": len(rows),
                "services": dict(rows),
                "restore_in_progress": self.restore_in_progress,
                "restore": self.restore,
            }
        row = self._conn.execute(
            "SELECT address FROM entries WHERE version_id=? AND service=?",
            (self.version, service),
        ).fetchone()
        if row is None:
            raise NotFoundError(f"未知服务: {service}")
        return {
            "version": self.version,
            "name": service,
            "address": str(row["address"]),
            "restore_in_progress": self.restore_in_progress,
            "restore": self.restore,
        }


# ---------------------------------------------------------------------------
# Store


class DirectoryStore:
    def __init__(
        self,
        db_path: str | Path,
        *,
        timeout: float = 15.0,
        restore_lease_seconds: float = 30.0,
        probe_interval: float = 1.0,
        hooks: dict[str, Callable[[dict], None]] | None = None,
    ) -> None:
        self.db_path = str(db_path)
        self._timeout = max(1.0, float(timeout))
        self._lease_seconds = max(0.1, float(restore_lease_seconds))
        # How long a successful identity probe (and, for the same brief window,
        # a failed one) is cached before re-checking the volume.
        self._probe_interval = max(0.0, float(probe_interval))
        self._hooks = dict(hooks or {})
        self._init_lock = threading.RLock()
        self._health: dict[str, str] | None = None
        self._health_ts = 0.0
        self._last_failure: StorageUnavailable | None = None
        self._last_failure_ts = 0.0

    # -- identity marker --------------------------------------------------

    def _marker_path(self) -> str:
        return self.db_path + ".marker.json"

    def _database_sidecars(self) -> list[str]:
        return [self.db_path, self.db_path + "-wal", self.db_path + "-shm"]

    def _write_marker(self, state: str, instance_id: str) -> None:
        """Atomically publish volume identity next to the database."""
        payload = {
            "format": MARKER_FORMAT,
            "state": state,
            "instance_id": instance_id,
            "schema_version": SCHEMA_VERSION,
            "database": os.path.basename(self.db_path),
            "updated_at": _utc_now_iso(),
        }
        marker = Path(self._marker_path())
        marker.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=marker.name + ".", suffix=".tmp", dir=str(marker.parent)
        )
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                json.dump(payload, fh, ensure_ascii=False, sort_keys=True)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_name, marker)
            # Durably persist the rename so a crash cannot leave the volume
            # without the identity it just built a database for.
            with contextlib.suppress(OSError):
                dir_fd = os.open(str(marker.parent), os.O_RDONLY)
                try:
                    os.fsync(dir_fd)
                finally:
                    os.close(dir_fd)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp_name)
            raise

    def _read_marker(self) -> dict | None:
        try:
            with open(self._marker_path(), encoding="utf-8") as fh:
                data = json.load(fh)
        except FileNotFoundError:
            return None
        except (OSError, json.JSONDecodeError) as exc:
            raise StorageUnavailable(
                "marker_unreadable",
                "实例身份标记文件无法读取或已损坏：为避免误用数据卷上的数据库，"
                "服务已停用目录操作，请检查数据卷",
                details=[f"标记文件: {self._marker_path()}", str(exc)],
            )
        if not isinstance(data, dict) or data.get("format") != MARKER_FORMAT:
            raise StorageUnavailable(
                "marker_unreadable",
                "实例身份标记文件格式无法识别：为避免误用数据卷上的数据库，服务已停用目录操作",
                details=[f"标记文件: {self._marker_path()}"],
            )
        return data

    def _purge_database_files(self) -> None:
        """Remove leftovers of an interrupted fresh build on our own volume."""
        for name in self._database_sidecars():
            with contextlib.suppress(FileNotFoundError):
                os.unlink(name)

    # -- connections ------------------------------------------------------

    def _uri(self, mode: str) -> str:
        # file: URI with an absolute, percent-encoded path so non-ASCII and
        # special characters stay unambiguous.
        return "file:" + quote(os.path.abspath(self.db_path), safe="/") + f"?mode={mode}"

    def _connect(self, *, writable: bool, create: bool = False) -> sqlite3.Connection:
        # Read-only probes and ordinary writes never carry a create flag: if
        # the database file has been moved away, opening fails instead of
        # silently materializing an empty database.  ``rwc`` is used only by
        # the explicit fresh-build path.
        if create:
            mode = "rwc"
        else:
            mode = "rw" if writable else "ro"
        try:
            conn = sqlite3.connect(
                self._uri(mode), timeout=self._timeout, isolation_level=None, uri=True
            )
        except sqlite3.Error as exc:
            raise _translate_db_error(exc) from exc
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout={int(self._timeout * 1000)}")
        conn.execute("PRAGMA foreign_keys=ON")
        if writable:
            conn.execute("PRAGMA synchronous=FULL")
        else:
            conn.execute("PRAGMA query_only=ON")
        return conn

    def _probe_database_identity(self) -> tuple[str | None, str | None]:
        """Read (instance_id, schema_version) through a read-only connection."""
        conn = self._connect(writable=False)
        try:
            has_meta = conn.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='meta'"
            ).fetchone()
            if has_meta is None:
                return None, None
            return (
                self._meta_get(conn, "instance_id"),
                self._meta_get(conn, "schema_version"),
            )
        finally:
            conn.close()

    @contextlib.contextmanager
    def _txn(self, write: bool):
        conn = self._connect(writable=write)
        try:
            try:
                conn.execute("BEGIN IMMEDIATE" if write else "BEGIN")
            except sqlite3.Error as exc:
                raise _translate_db_error(exc) from exc
            try:
                yield conn
            except BaseException as exc:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                if isinstance(exc, sqlite3.Error):
                    raise _translate_db_error(exc) from exc
                raise
            else:
                try:
                    conn.execute("COMMIT")
                except sqlite3.Error as exc:
                    with contextlib.suppress(sqlite3.Error):
                        conn.execute("ROLLBACK")
                    raise _translate_db_error(exc) from exc
        finally:
            conn.close()

    # -- health probing ---------------------------------------------------

    def _degrade(self, exc: StorageUnavailable) -> StorageUnavailable:
        self._health = None
        self._last_failure = exc
        self._last_failure_ts = time.monotonic()
        return exc

    def _require_storage(self) -> None:
        """Gate every request on the database still being *this* instance's.

        The probe is read-only and therefore can never create a replacement
        file.  Results are cached for a short interval; failures are retried
        at the same cadence, so restoring the original database file heals
        the service on the next request without a restart.
        """
        now = time.monotonic()
        with self._init_lock:
            if self._health is not None and now - self._health_ts < self._probe_interval:
                return
            if (
                self._health is None
                and self._last_failure is not None
                and now - self._last_failure_ts < self._probe_interval
            ):
                raise self._last_failure
            try:
                self._probe_locked()
            except StorageUnavailable as exc:
                raise self._degrade(exc)

    def _probe_locked(self) -> None:
        marker = self._read_marker()  # raises StorageUnavailable if corrupt
        if marker is None:
            # No identity on this volume yet: either a genuinely fresh volume
            # or initialization that died before publishing its marker.  Both
            # are safe to (re)build because no ready instance ever lived here.
            #
            # The probe itself stays read-only: when the mount point does not
            # even exist, fail closed instead of creating directories/files.
            parent = Path(self.db_path).parent
            if str(parent) not in ("", ".") and not parent.is_dir():
                raise StorageUnavailable(
                    "database_missing",
                    "数据卷挂载点不存在：服务不会自动创建数据目录或空数据库，"
                    "请确认数据卷已正确挂载后重试",
                )
            self.initialize()
            if self._health is None:
                # initialize() degraded rather than built: surface the reason.
                assert self._last_failure is not None
                raise self._last_failure
            return

        state = marker.get("state")
        instance_id = marker.get("instance_id")
        if not (
            isinstance(instance_id, str)
            and INSTANCE_ID_RE.fullmatch(instance_id)
            and state in (MARKER_STATE_READY, MARKER_STATE_INITIALIZING)
        ):
            raise StorageUnavailable(
                "marker_unreadable",
                "实例身份标记内容不完整：为避免误用数据卷上的数据库，服务已停用目录操作",
                details=[f"标记文件: {self._marker_path()}"],
            )

        if not os.path.exists(self.db_path):
            if state == MARKER_STATE_INITIALIZING:
                # Interrupted build, database file gone: retry on same volume.
                self.initialize()
                if self._health is None:
                    assert self._last_failure is not None
                    raise self._last_failure
                return
            raise StorageUnavailable(
                "database_missing",
                "目录数据库文件缺失：数据卷上找不到本实例的 SQLite 库，"
                "服务不会自动补建空库，请把原数据库文件放回原位后刷新页面",
            )

        try:
            db_instance, schema_row = self._probe_database_identity()
        except sqlite3.Error as exc:
            raise _translate_db_error(exc) from exc

        if state == MARKER_STATE_INITIALIZING:
            if db_instance == instance_id and schema_row == str(SCHEMA_VERSION):
                # The build actually completed; only the ready marker was lost.
                self._write_marker(MARKER_STATE_READY, instance_id)
            else:
                # Half-built foreign/partial file on our own marker: rebuild.
                self.initialize()
                if self._health is None:
                    assert self._last_failure is not None
                    raise self._last_failure
                return
        else:
            if db_instance is None:
                raise StorageUnavailable(
                    "database_unreadable",
                    "该路径上的文件不包含 svcdir 目录数据（缺少实例身份信息），"
                    "服务拒绝把它当作目录库读取或写入",
                )
            if db_instance != instance_id:
                raise StorageUnavailable(
                    "database_identity_mismatch",
                    "数据卷上的数据库属于另一个 svcdir 实例（身份标识不匹配）："
                    "服务拒绝读取或写入该库，请换回本实例的原数据库文件后刷新页面",
                )
            if schema_row != str(SCHEMA_VERSION):
                raise StorageUnavailable(
                    "schema_incompatible",
                    f"数据库 schema 版本不兼容：本服务期望 {SCHEMA_VERSION}，"
                    f"数据库实际为 {schema_row}，请使用匹配版本的镜像",
                )
        self._health = {"instance_id": instance_id, "state": MARKER_STATE_READY}
        self._health_ts = time.monotonic()
        self._last_failure = None

    # -- initialization ---------------------------------------------------

    def initialize(self) -> None:
        """Make the volume ready, or degrade while keeping the web app up.

        Operational storage faults are recorded rather than raised, so the
        process still starts: ``/healthz`` and the directory API answer 503
        with a precise reason while the HTML home page remains reachable.
        """
        with self._init_lock:
            try:
                self._initialize_locked()
            except StorageUnavailable as exc:
                self._degrade(exc)
                return
        with contextlib.suppress(StorageUnavailable):
            self.recover_stale_restore()

    def _mark_ready(self, instance_id: str) -> None:
        self._health = {"instance_id": instance_id, "state": MARKER_STATE_READY}
        self._health_ts = time.monotonic()
        self._last_failure = None

    def _initialize_locked(self) -> None:
        marker = self._read_marker()
        if marker is not None and marker.get("state") == MARKER_STATE_READY:
            self._verify_ready_marker_locked(marker)
            return

        path = Path(self.db_path)
        if path.parent and str(path.parent) not in ("", "."):
            path.parent.mkdir(parents=True, exist_ok=True)

        if marker is None:
            if os.path.exists(self.db_path):
                # A database without our marker: either a volume written by a
                # pre-marker release (upgrade: adopt and preserve data) or a
                # non-svcdir file (reject).
                self._adopt_legacy_or_reject_locked()
                return
            instance_id = secrets.token_hex(16)
        else:
            if marker.get("state") != MARKER_STATE_INITIALIZING or not INSTANCE_ID_RE.fullmatch(
                str(marker.get("instance_id", ""))
            ):
                raise StorageUnavailable(
                    "marker_unreadable",
                    "实例身份标记内容不完整或状态无法识别，为避免误用数据卷上的数据库，"
                    "服务已停用目录操作",
                    details=[f"标记文件: {self._marker_path()}"],
                )
            # Initialization was interrupted.  The marker is ours, so every
            # leftover database file is a partial build that must be retried
            # on the same volume.
            instance_id = str(marker["instance_id"])
            if os.path.exists(self.db_path):
                try:
                    db_instance, schema_row = self._probe_database_identity()
                except (StorageUnavailable, sqlite3.Error):
                    # Garbage/half-built file from the interrupted attempt:
                    # purge and rebuild on this same volume.
                    db_instance, schema_row = None, None
                if db_instance == instance_id and schema_row == str(SCHEMA_VERSION):
                    self._write_marker(MARKER_STATE_READY, instance_id)
                    self._mark_ready(instance_id)
                    return
            self._purge_database_files()

        self._build_fresh_locked(instance_id)

    def _verify_ready_marker_locked(self, marker: dict) -> None:
        instance_id = str(marker["instance_id"])
        if not os.path.exists(self.db_path):
            raise StorageUnavailable(
                "database_missing",
                "目录数据库文件缺失：数据卷上找不到本实例的 SQLite 库，"
                "服务不会自动补建空库，请把原数据库文件放回原位后刷新页面",
            )
        try:
            db_instance, schema_row = self._probe_database_identity()
        except sqlite3.Error as exc:
            raise _translate_db_error(exc) from exc
        if db_instance is None:
            raise StorageUnavailable(
                "database_unreadable",
                "目录数据库文件无法识别（不是有效的 svcdir SQLite 库或已损坏），"
                "服务拒绝把它当作目录库读取或写入",
            )
        if db_instance != instance_id:
            raise StorageUnavailable(
                "database_identity_mismatch",
                "数据卷上的数据库属于另一个 svcdir 实例（身份标识不匹配）："
                "服务拒绝读取或写入该库，请换回本实例的原数据库文件后刷新页面",
            )
        if schema_row != str(SCHEMA_VERSION):
            raise StorageUnavailable(
                "schema_incompatible",
                f"数据库 schema 版本不兼容：本服务期望 {SCHEMA_VERSION}，"
                f"数据库实际为 {schema_row}，请使用匹配版本的镜像",
            )
        self._mark_ready(instance_id)

    def _adopt_legacy_or_reject_locked(self) -> None:
        try:
            db_instance, schema_row = self._probe_database_identity()
        except sqlite3.Error as exc:
            raise _translate_db_error(exc) from exc
        if db_instance is None and schema_row is None:
            raise StorageUnavailable(
                "database_unreadable",
                "该路径上的文件不包含 svcdir 目录数据，服务拒绝把它当作目录库使用，"
                "也不会在该位置补建空库",
            )
        if schema_row != str(SCHEMA_VERSION):
            raise StorageUnavailable(
                "schema_incompatible",
                f"数据库 schema 版本不兼容：本服务期望 {SCHEMA_VERSION}，"
                f"数据库实际为 {schema_row}，请使用匹配版本的镜像",
            )
        # Upgrade path: a database created by an older release has no marker.
        # Preserve every row; only publish identity bookkeeping.
        if db_instance is not None and INSTANCE_ID_RE.fullmatch(db_instance):
            instance_id = db_instance
        else:
            instance_id = secrets.token_hex(16)
            with self._txn(write=True) as conn:
                self._meta_set(conn, "instance_id", instance_id)
        self._write_marker(MARKER_STATE_READY, instance_id)
        self._mark_ready(instance_id)

    def _build_fresh_locked(self, instance_id: str) -> None:
        # The initializing marker is the durable "initialization in progress"
        # record: a crash leaves it behind and the next start retries on the
        # same volume instead of guessing.
        self._write_marker(MARKER_STATE_INITIALIZING, instance_id)
        # The single place in the codebase allowed to create a database file.
        conn = self._connect(writable=True, create=True)
        try:
            try:
                conn.execute("PRAGMA journal_mode=WAL")
                conn.execute("BEGIN IMMEDIATE")
                self._create_schema(conn, instance_id)
                conn.execute("COMMIT")
            except BaseException as exc:
                with contextlib.suppress(sqlite3.Error):
                    conn.execute("ROLLBACK")
                if isinstance(exc, sqlite3.Error):
                    raise _translate_db_error(exc) from exc
                raise
        finally:
            conn.close()
        # Read-only self-check before declaring the volume ready.
        try:
            db_instance, schema_row = self._probe_database_identity()
        except sqlite3.Error as exc:
            raise _translate_db_error(exc) from exc
        if db_instance != instance_id or schema_row != str(SCHEMA_VERSION):
            raise StorageUnavailable(
                "database_unreadable",
                "新建目录数据库自检失败（身份或 schema 不匹配），已保留初始化标记，"
                "下次启动将在同一数据卷重试",
            )
        self._write_marker(MARKER_STATE_READY, instance_id)
        self._mark_ready(instance_id)

    def _create_schema(self, conn: sqlite3.Connection, instance_id: str) -> None:
        conn.execute(
            "CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)"
        )
        conn.execute(
            """
            CREATE TABLE versions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                kind TEXT NOT NULL,
                note TEXT NOT NULL DEFAULT ''
            )
            """
        )
        conn.execute(
            """
            CREATE TABLE entries (
                version_id INTEGER NOT NULL REFERENCES versions(id) ON DELETE RESTRICT,
                service TEXT NOT NULL,
                address TEXT NOT NULL,
                PRIMARY KEY (version_id, service)
            )
            """
        )
        conn.execute(
            "CREATE INDEX idx_entries_service ON entries(service)"
        )
        conn.execute(
            """
            CREATE TABLE backups (
                name TEXT PRIMARY KEY,
                version_id INTEGER NOT NULL REFERENCES versions(id) ON DELETE RESTRICT,
                created_at TEXT NOT NULL,
                digest TEXT NOT NULL,
                entry_count INTEGER NOT NULL
            )
            """
        )
        now = _utc_now_iso()
        cur = conn.execute(
            "INSERT INTO versions(created_at, kind, note) VALUES (?, 'initial', '初始空目录')",
            (now,),
        )
        initial_version = int(cur.lastrowid)
        self._meta_set(conn, "schema_version", str(SCHEMA_VERSION))
        self._meta_set(conn, "instance_id", instance_id)
        self._meta_set(conn, "current_version", str(initial_version))
        self._meta_set(conn, "restore_state", "idle")

    # -- meta helpers -----------------------------------------------------

    @staticmethod
    def _meta_get(conn: sqlite3.Connection, key: str, default: str | None = None) -> str | None:
        row = conn.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return default if row is None else str(row["value"])

    @staticmethod
    def _meta_set(conn: sqlite3.Connection, key: str, value: str) -> None:
        conn.execute(
            "INSERT INTO meta(key, value) VALUES(?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, value),
        )

    @staticmethod
    def _meta_del(conn: sqlite3.Connection, key: str) -> None:
        conn.execute("DELETE FROM meta WHERE key=?", (key,))

    def _current_version(self, conn: sqlite3.Connection) -> int:
        raw = self._meta_get(conn, "current_version")
        try:
            return int(raw)
        except (TypeError, ValueError):
            raise ConflictError("目录状态损坏：current_version 无效", code="corrupt_state")

    def _set_current(self, conn: sqlite3.Connection, version_id: int) -> None:
        self._meta_set(conn, "current_version", str(version_id))

    def _restore_state(self, conn: sqlite3.Connection) -> str:
        return self._meta_get(conn, "restore_state", "idle") or "idle"

    def _lease_expired(self, conn: sqlite3.Connection) -> bool:
        raw = self._meta_get(conn, "restore_lease_until")
        if raw is None:
            return True
        try:
            return float(raw) <= time.time()
        except ValueError:
            return True

    def _lock_path(self) -> str:
        return self.db_path + ".restore.lock"

    def _restorer_alive(self) -> bool | None:
        """Whether the restore lock is held, or ``None`` if unknowable.

        The OS drops the lock when the holding process dies, so a restarted
        container can reclaim an abandoned restore immediately instead of
        waiting out the lease.  ``None`` means this filesystem does not support
        probing (e.g. some network filesystems); callers then fall back to the
        lease.
        """
        try:
            fd = os.open(self._lock_path(), os.O_CREAT | os.O_RDWR, 0o600)
        except OSError:
            return None
        try:
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                if exc.errno in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
                    return True
                return None
            fcntl.flock(fd, fcntl.LOCK_UN)
            return False
        finally:
            os.close(fd)

    def _restore_is_stale(self, conn: sqlite3.Connection) -> bool:
        alive = self._restorer_alive()
        if alive is False:
            return True
        if alive is True:
            # A live lock holder always wins over an expired lease: a paused
            # process must not lose its restore to a sibling.
            return False
        return self._lease_expired(conn)

    def _acquire_restore_lock(self, attempts: int = 5) -> int | None:
        """Hold an exclusive OS lock for this restore; None if unsupported."""
        for attempt in range(attempts):
            try:
                fd = os.open(self._lock_path(), os.O_CREAT | os.O_RDWR, 0o600)
            except OSError:
                return None
            try:
                fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
            except OSError as exc:
                os.close(fd)
                if exc.errno in (errno.EAGAIN, errno.EACCES, errno.EWOULDBLOCK):
                    # A concurrent liveness probe holds the lock for a
                    # microsecond; retry briefly before declaring a conflict.
                    time.sleep(0.01 * (attempt + 1))
                    continue
                return None
            return fd
        raise RestoreInProgress()

    @staticmethod
    def _release_restore_lock(fd: int | None) -> None:
        if fd is None:
            return
        with contextlib.suppress(OSError):
            fcntl.flock(fd, fcntl.LOCK_UN)
        with contextlib.suppress(OSError):
            os.close(fd)

    def _clear_restore(self, conn: sqlite3.Connection) -> None:
        for key in _RESTORE_KEYS:
            self._meta_del(conn, key)
        self._meta_set(conn, "restore_state", "idle")

    def _restore_summary(self, conn: sqlite3.Connection) -> dict:
        state = self._restore_state(conn)
        if state != "restoring":
            return {"state": "idle"}
        if self._restore_is_stale(conn):
            # Do not mutate inside a read transaction: just report it as
            # effectively idle.  The next writer/wake-up reclaims the lease.
            return {"state": "idle", "stale_lease": True}
        return {
            "state": "restoring",
            "backup": self._meta_get(conn, "restore_backup"),
            "started_at": self._meta_get(conn, "restore_started_at"),
            "lease_expires_at": self._meta_get(conn, "restore_lease_until"),
        }

    def _require_writable(self, conn: sqlite3.Connection) -> None:
        state = self._restore_state(conn)
        if state == "restoring":
            # A live restore holds the OS lock.  Clearing a dead restorer's
            # marker here is safe: holding the write transaction implies the
            # restorer's switch transaction either aborted or already committed
            # and cleared the marker.
            alive = self._restorer_alive()
            if alive is True or (alive is None and not self._lease_expired(conn)):
                raise RestoreInProgress()
            self._clear_restore(conn)
        elif state != "idle":
            raise ConflictError(f"目录处于未知状态: {state}", code="corrupt_state")

    # -- version helpers --------------------------------------------------

    def _create_version(
        self, conn: sqlite3.Connection, source_version: int, kind: str, note: str
    ) -> int:
        cur = conn.execute(
            "INSERT INTO versions(created_at, kind, note) VALUES (?, ?, ?)",
            (_utc_now_iso(), kind, note),
        )
        new_version = int(cur.lastrowid)
        conn.execute(
            "INSERT INTO entries(version_id, service, address) "
            "SELECT ?, service, address FROM entries WHERE version_id=?",
            (new_version, source_version),
        )
        return new_version

    def _entries(self, conn: sqlite3.Connection, version_id: int) -> tuple[tuple[str, str], ...]:
        rows = conn.execute(
            "SELECT service, address FROM entries WHERE version_id=? ORDER BY service",
            (version_id,),
        ).fetchall()
        return tuple((str(r["service"]), str(r["address"])) for r in rows)

    def _fire(self, name: str, payload: dict) -> None:
        hook = self._hooks.get(name)
        if hook is not None:
            hook(payload)

    # -- public reads -----------------------------------------------------

    def resolve(self, name: str | None = None) -> dict:
        self._require_storage()
        with self.read_view() as view:
            return view.resolve(name)

    def list_backups(self) -> list[dict]:
        self._require_storage()
        with self._txn(write=False) as conn:
            rows = conn.execute(
                "SELECT name, version_id, created_at, digest, entry_count "
                "FROM backups ORDER BY created_at DESC, name"
            ).fetchall()
        return [
            {
                "name": str(r["name"]),
                "version": int(r["version_id"]),
                "created_at": str(r["created_at"]),
                "digest": str(r["digest"]),
                "entry_count": int(r["entry_count"]),
            }
            for r in rows
        ]

    def snapshot(self) -> dict:
        """Coherent view used by the HTML page and ``/api/state``."""
        self._require_storage()
        with self._txn(write=False) as conn:
            version = self._current_version(conn)
            rows = self._entries(conn, version)
            restore = self._restore_summary(conn)
            backups = [
                {
                    "name": str(r["name"]),
                    "version": int(r["version_id"]),
                    "created_at": str(r["created_at"]),
                    "digest": str(r["digest"]),
                    "entry_count": int(r["entry_count"]),
                }
                for r in conn.execute(
                    "SELECT name, version_id, created_at, digest, entry_count "
                    "FROM backups ORDER BY created_at DESC, name"
                ).fetchall()
            ]
        return {
            "version": version,
            "count": len(rows),
            "services": [
                {"service": s, "address": a} for s, a in rows
            ],
            "restore": restore,
            "backups": backups,
        }

    def ping(self) -> None:
        self._require_storage()
        with self._txn(write=False) as conn:
            conn.execute("SELECT 1")

    @contextlib.contextmanager
    def read_view(self):
        """Pin one version for the lifetime of the context.

        A query request that started before a restore committed keeps seeing
        exactly one complete version, even if it re-reads rows after the switch.
        """
        self._require_storage()
        with self._txn(write=False) as conn:
            yield _PinnedView(conn, self)

    # -- writes -----------------------------------------------------------

    def upsert(self, service: Any, address: Any, note: Any = "") -> dict:
        svc = validate_service_name(service)
        addr = validate_address(address)
        clean_note = _clean_note(note)
        self._require_storage()
        with self._txn(write=True) as conn:
            self._require_writable(conn)
            previous = self._current_version(conn)
            exists = conn.execute(
                "SELECT 1 FROM entries WHERE version_id=? AND service=?",
                (previous, svc),
            ).fetchone()
            if not exists and conn.execute(
                "SELECT COUNT(*) AS n FROM entries WHERE version_id=?", (previous,)
            ).fetchone()["n"] >= MAX_SERVICES:
                raise InputError(f"服务数量超出上限 {MAX_SERVICES}")
            new_version = self._create_version(
                conn, previous, "update", clean_note or f"设置 {svc}"
            )
            conn.execute(
                "INSERT INTO entries(version_id, service, address) VALUES (?, ?, ?) "
                "ON CONFLICT(version_id, service) DO UPDATE SET address=excluded.address",
                (new_version, svc, addr),
            )
            self._set_current(conn, new_version)
        return {
            "version": new_version,
            "previous_version": previous,
            "service": svc,
            "address": addr,
        }

    def delete(self, service: Any) -> dict:
        svc = validate_service_name(service)
        self._require_storage()
        with self._txn(write=True) as conn:
            self._require_writable(conn)
            previous = self._current_version(conn)
            new_version = self._create_version(
                conn, previous, "update", f"删除 {svc}"
            )
            cur = conn.execute(
                "DELETE FROM entries WHERE version_id=? AND service=?",
                (new_version, svc),
            )
            if cur.rowcount == 0:
                raise NotFoundError(f"未知服务: {svc}")
            self._set_current(conn, new_version)
        return {
            "version": new_version,
            "previous_version": previous,
            "service": svc,
            "deleted": True,
        }

    def create_backup(self, name: Any) -> dict:
        backup_name = validate_backup_name(name)
        self._require_storage()
        with self._txn(write=True) as conn:
            if conn.execute("SELECT 1 FROM backups WHERE name=?", (backup_name,)).fetchone():
                raise BackupNameTaken(f"备份名称已存在: {backup_name}")
            version = self._current_version(conn)
            entries = self._entries(conn, version)
            if len(entries) > MAX_SERVICES:
                raise InputError(f"服务数量超出上限 {MAX_SERVICES}")
            digest = _compute_digest(backup_name, version, entries)
            created_at = _utc_now_iso()
            conn.execute(
                "INSERT INTO backups(name, version_id, created_at, digest, entry_count) "
                "VALUES (?, ?, ?, ?, ?)",
                (backup_name, version, created_at, digest, len(entries)),
            )
        self._fire("after_backup_created", {"name": backup_name, "version": version})
        return {
            "name": backup_name,
            "version": version,
            "created_at": created_at,
            "digest": digest,
            "entry_count": len(entries),
        }

    # -- backup validation ------------------------------------------------

    def validate_backup(self, name: Any) -> dict:
        backup_name = validate_backup_name(name)
        self._require_storage()
        with self._txn(write=False) as conn:
            result = self._validate_backup(conn, backup_name)
        return {
            "name": result.name,
            "version": result.version_id,
            "entry_count": result.entry_count,
            "digest": result.digest,
            "created_at": result.created_at,
            "valid": True,
        }

    def _validate_backup(self, conn: sqlite3.Connection, backup_name: str) -> BackupValidation:
        row = conn.execute(
            "SELECT name, version_id, created_at, digest, entry_count "
            "FROM backups WHERE name=?",
            (backup_name,),
        ).fetchone()
        if row is None:
            raise NotFoundError(f"备份不存在: {backup_name}")
        version_id = int(row["version_id"])
        problems: list[str] = []
        if conn.execute("SELECT 1 FROM versions WHERE id=?", (version_id,)).fetchone() is None:
            raise BackupValidationError(
                f"备份 {backup_name} 校验失败",
                details=["备份指向的目录版本不存在"],
            )
        entries = self._entries(conn, version_id)
        recorded_count = int(row["entry_count"])
        if len(entries) > MAX_SERVICES:
            problems.append(f"条目数量 {len(entries)} 超过上限 {MAX_SERVICES}")
        if len(entries) != recorded_count:
            problems.append(
                f"条目数量不一致：备份记录 {recorded_count}，实际 {len(entries)}"
            )
        if len({s for s, _ in entries}) != len(entries):
            problems.append("存在重复的服务名")
        seen: set[str] = set()
        for service, address in entries:
            if service in seen:
                continue
            seen.add(service)
            try:
                validate_service_name(service)
            except DirectoryError as exc:
                problems.append(f"服务名 {service!r} 无效：{exc.message}")
            try:
                validate_address(address)
            except DirectoryError as exc:
                problems.append(f"服务 {service!r} 的地址无效：{exc.message}")
            if len(problems) >= 8:
                break
        stored_digest = str(row["digest"])
        if not DIGEST_RE.fullmatch(stored_digest):
            problems.append("备份摘要格式无效")
        else:
            recomputed = _compute_digest(backup_name, version_id, entries)
            if not hmac.compare_digest(stored_digest, recomputed):
                problems.append("内容摘要不匹配（备份可能被篡改或损坏）")
        if problems:
            raise BackupValidationError(
                f"备份 {backup_name} 校验失败，未修改当前目录",
                details=problems[:8],
            )
        return BackupValidation(
            name=str(row["name"]),
            version_id=version_id,
            entry_count=len(entries),
            digest=stored_digest,
            created_at=str(row["created_at"]),
        )

    # -- restore ----------------------------------------------------------

    def recover_stale_restore(self) -> bool:
        """Clear an abandoned restore marker whose owner is gone."""
        self._require_storage()
        with self._txn(write=True) as conn:
            if self._restore_state(conn) == "restoring" and self._restore_is_stale(conn):
                self._clear_restore(conn)
                return True
        return False

    def _start_lease_keeper(self, owner: str, stop_event: threading.Event) -> threading.Thread:
        interval = max(0.1, self._lease_seconds / 3.0)

        def renew() -> None:
            while not stop_event.wait(interval):
                try:
                    with self._txn(write=True) as conn:
                        if (
                            self._restore_state(conn) != "restoring"
                            or self._meta_get(conn, "restore_owner") != owner
                        ):
                            return
                        self._meta_set(
                            conn,
                            "restore_lease_until",
                            f"{time.time() + self._lease_seconds:.6f}",
                        )
                except Exception:  # lease renewal is best-effort; switch rechecks
                    continue

        thread = threading.Thread(
            target=renew, name="svcdir-restore-lease", daemon=True
        )
        thread.start()
        return thread

    def restore_backup(self, name: Any) -> dict:
        backup_name = validate_backup_name(name)
        self._require_storage()
        owner = secrets.token_hex(16)
        now = time.time()
        stop_event = threading.Event()
        keeper: threading.Thread | None = None
        lock_fd = self._acquire_restore_lock()
        try:
            # Phase 1: publish the restore intent.  Acquiring the write lock
            # here means every already-accepted write has committed
            # ("settled") first; writes arriving afterwards see a live lease
            # and are rejected.
            with self._txn(write=True) as conn:
                # Holding the exclusive lock proves no other process is
                # restoring, so any marker we find is abandoned regardless of
                # how much lease time it still claims.
                if self._restore_state(conn) == "restoring" and (
                    lock_fd is not None or self._restore_is_stale(conn)
                ):
                    self._clear_restore(conn)
                if self._restore_state(conn) != "idle":
                    raise RestoreInProgress()
                if conn.execute("SELECT 1 FROM backups WHERE name=?", (backup_name,)).fetchone() is None:
                    raise NotFoundError(f"备份不存在: {backup_name}")
                self._meta_set(conn, "restore_state", "restoring")
                self._meta_set(conn, "restore_backup", backup_name)
                self._meta_set(conn, "restore_owner", owner)
                self._meta_set(conn, "restore_started_at", _utc_now_iso())
                self._meta_set(
                    conn, "restore_lease_until", f"{now + self._lease_seconds:.6f}"
                )
        except BaseException:
            self._release_restore_lock(lock_fd)
            raise

        try:
            self._fire("after_restore_marked", {"name": backup_name, "owner": owner})
            keeper = self._start_lease_keeper(owner, stop_event)

            # Phase 2: validate the backup before touching the live directory.
            with self._txn(write=False) as conn:
                validated = self._validate_backup(conn, backup_name)

            self._fire(
                "before_restore_switch",
                {"name": backup_name, "version": validated.version_id},
            )

            # Phase 3: one atomic commit creates the complete new version and
            # flips current_version.  A crash leaves the original version.
            with self._txn(write=True) as conn:
                if (
                    self._restore_state(conn) != "restoring"
                    or self._meta_get(conn, "restore_owner") != owner
                ):
                    raise ConflictError(
                        "恢复租约已失效，已中止切换，当前目录未修改",
                        code="restore_lease_lost",
                    )
                validated = self._validate_backup(conn, backup_name)
                previous = self._current_version(conn)
                new_version = self._create_version(
                    conn, validated.version_id, "restore", f"恢复备份 {backup_name}"
                )
                self._set_current(conn, new_version)
                self._clear_restore(conn)

            result = {
                "backup": backup_name,
                "from_version": previous,
                "new_version": new_version,
                "restored_version": validated.version_id,
                "entry_count": validated.entry_count,
                "digest": validated.digest,
            }
            self._fire("after_restore_commit", result)
            return result
        except BaseException:
            # Best-effort cleanup for ordinary failures.  A real process death
            # skips this; the expired lease is reclaimed on restart.
            try:
                with self._txn(write=True) as conn:
                    if (
                        self._restore_state(conn) == "restoring"
                        and self._meta_get(conn, "restore_owner") == owner
                    ):
                        self._clear_restore(conn)
            except Exception:
                pass
            raise
        finally:
            stop_event.set()
            if keeper is not None:
                keeper.join(timeout=2.0)
            self._release_restore_lock(lock_fd)
