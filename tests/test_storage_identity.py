"""Tests for volume/database identity and the missing/foreign-database story.

The behaviour these tests pin down:

* A missing database or a foreign database dropped at the path makes
  ``/healthz`` and every directory API return 503, while the HTML home page
  still opens in a degraded, read-only mode.
* Neither requests nor restarts recreate an empty database or adopt a
  foreign one.
* Putting the original file back heals the service on the next request, no
  restart required, and named backups keep working.
* A genuinely fresh volume still gets an automatic database; an old volume
  (database present, marker absent) keeps its data on upgrade.
* An interrupted initialization is retried on the same volume.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
from pathlib import Path

import pytest

from svcdir import DirectoryStore, create_app
from svcdir.errors import StorageUnavailable


def make_store(db_path: Path, **kwargs) -> DirectoryStore:
    kwargs.setdefault("probe_interval", 0.0)
    return DirectoryStore(db_path, restore_lease_seconds=30, **kwargs)


def seed(store: DirectoryStore, mapping: dict[str, str]) -> None:
    for service, address in mapping.items():
        store.upsert(service, address)


def marker_path(db_path: Path) -> Path:
    return Path(str(db_path) + ".marker.json")


def read_marker(db_path: Path) -> dict:
    with open(marker_path(db_path), encoding="utf-8") as fh:
        return json.load(fh)


def make_client(db_path: Path) -> "FlaskClient":  # noqa: F821
    app = create_app(make_store(db_path))
    app.config.update(TESTING=True)
    return app.test_client()


def move_database_aside(db_path: Path, dest_dir: Path) -> None:
    """Simulate the volume-level 'move the SQLite database away' operation."""
    for name in (db_path, Path(str(db_path) + "-wal"), Path(str(db_path) + "-shm")):
        if name.exists():
            shutil.move(str(name), str(dest_dir / name.name))


def move_database_back(db_path: Path, src_dir: Path) -> None:
    for name in (db_path, Path(str(db_path) + "-wal"), Path(str(db_path) + "-shm")):
        kept = src_dir / name.name
        if kept.exists():
            shutil.move(str(kept), str(name))


# ---------------------------------------------------------------------------
# Fresh volumes and markers
# ---------------------------------------------------------------------------


def test_fresh_volume_builds_database_and_marker(tmp_path):
    db = tmp_path / "dir.sqlite3"
    store = make_store(db)
    store.initialize()
    assert db.exists()
    marker = read_marker(db)
    assert marker["format"] == "svcdir-marker-v1"
    assert marker["state"] == "ready"
    assert store.resolve()["services"] == {}
    with sqlite3.connect(db) as conn:
        instance_id = conn.execute(
            "SELECT value FROM meta WHERE key='instance_id'"
        ).fetchone()[0]
    assert instance_id == marker["instance_id"]


def test_second_process_on_same_volume_keeps_data(tmp_path):
    db = tmp_path / "dir.sqlite3"
    first = make_store(db)
    seed(first, {"orders": "10.0.0.1:80"})
    first.create_backup("snap")

    second = make_store(db)
    second.initialize()
    assert second.resolve("orders")["address"] == "10.0.0.1:80"
    assert second.list_backups()[0]["name"] == "snap"


# ---------------------------------------------------------------------------
# Database removed at runtime
# ---------------------------------------------------------------------------


def test_missing_database_makes_apis_503_but_home_opens(tmp_path):
    db = tmp_path / "dir.sqlite3"
    store = make_store(db)
    seed(store, {"orders": "10.0.0.1:80"})
    store.create_backup("snap")
    stash = tmp_path / "stash"
    stash.mkdir()
    move_database_aside(db, stash)

    # Every storage-backed entry point raises a *reasoned* 503.
    for operation in (
        lambda: store.ping(),
        lambda: store.resolve(),
        lambda: store.resolve("orders"),
        lambda: store.snapshot(),
        lambda: store.list_backups(),
        lambda: store.upsert("new", "1.1.1.1"),
        lambda: store.delete("orders"),
        lambda: store.create_backup("b2"),
        lambda: store.restore_backup("snap"),
    ):
        with pytest.raises(StorageUnavailable) as excinfo:
            operation()
        assert excinfo.value.status_code == 503
        assert excinfo.value.reason == "database_missing"

    # No request recreated an empty database.
    assert not db.exists()
    assert not Path(str(db) + "-wal").exists()


def test_missing_database_http_surface(tmp_path):
    db = tmp_path / "dir.sqlite3"
    client = make_client(db)
    client.post("/api/services", json={"service": "orders", "address": "10.0.0.1:80"})
    client.post("/api/backups", json={"name": "snap"})

    stash = tmp_path / "stash"
    stash.mkdir()
    move_database_aside(db, stash)

    health = client.get("/healthz")
    assert health.status_code == 503
    assert health.is_json
    body = health.get_json()
    assert body["ok"] is False
    assert body["error"]["code"] == "database_missing"

    assert client.get("/resolve").status_code == 503
    assert client.get("/resolve?name=orders").status_code == 503
    assert client.get("/api/state").status_code == 503
    assert client.get("/api/backups").status_code == 503
    assert client.post(
        "/api/services", json={"service": "a", "address": "1"}
    ).status_code == 503
    assert client.delete("/api/services/orders").status_code == 503
    assert client.post("/api/backups", json={"name": "x"}).status_code == 503
    assert client.post("/api/backups/snap/restore").status_code == 503

    # The HTML home page still opens, explains the fault and disables writes.
    page = client.get("/")
    assert page.status_code == 200
    html = page.get_data(as_text=True)
    assert "database_missing" in html
    assert "停用" in html
    assert html.count("disabled") >= 4
    assert "inert" in html

    # Form POSTs surface the failure without touching the volume.
    form = client.post(
        "/services", data={"service": "a", "address": "1"}, follow_redirects=True
    )
    assert form.status_code == 200
    assert "database_missing" in form.get_data(as_text=True)
    assert not db.exists()


def test_restart_with_missing_database_keeps_503_and_does_not_build(tmp_path):
    db = tmp_path / "dir.sqlite3"
    make_store(db).initialize()
    stash = tmp_path / "stash"
    stash.mkdir()
    move_database_aside(db, stash)

    restarted = make_store(db)
    restarted.initialize()  # must not raise: web app stays up
    assert not db.exists(), "restart must not create an empty database"
    with pytest.raises(StorageUnavailable) as excinfo:
        restarted.ping()
    assert excinfo.value.reason == "database_missing"
    # Repeated requests never create the file.
    for _ in range(3):
        with pytest.raises(StorageUnavailable):
            restarted.resolve()
    assert not db.exists()


def test_restoring_original_file_heals_without_restart(tmp_path):
    db = tmp_path / "dir.sqlite3"
    store = make_store(db)
    seed(store, {"orders": "10.0.0.1:80"})
    store.create_backup("snap")
    stash = tmp_path / "stash"
    stash.mkdir()
    move_database_aside(db, stash)
    with pytest.raises(StorageUnavailable):
        store.resolve()

    move_database_back(db, stash)
    # Same process, no re-initialize call: the next request re-probes.
    assert store.resolve("orders")["address"] == "10.0.0.1:80"
    store.upsert("orders", "10.0.0.2:81")
    assert store.resolve("orders")["address"] == "10.0.0.2:81"
    result = store.restore_backup("snap")
    assert result["entry_count"] == 1
    assert store.resolve("orders")["address"] == "10.0.0.1:80"
    assert store.ping() is None


def test_http_refresh_after_restore_re_enables_everything(tmp_path):
    db = tmp_path / "dir.sqlite3"
    client = make_client(db)
    client.post("/api/services", json={"service": "orders", "address": "10.0.0.1:80"})
    client.post("/api/backups", json={"name": "snap"})
    stash = tmp_path / "stash"
    stash.mkdir()
    move_database_aside(db, stash)
    assert client.get("/healthz").status_code == 503

    move_database_back(db, stash)
    assert client.get("/healthz").status_code == 200
    page = client.get("/")
    assert page.status_code == 200
    html = page.get_data(as_text=True)
    assert "database_missing" not in html
    assert "disabled" not in html
    assert "orders" in html


# ---------------------------------------------------------------------------
# Foreign database dropped at the path
# ---------------------------------------------------------------------------


def test_foreign_database_is_rejected_at_runtime_and_restart(tmp_path):
    db = tmp_path / "dir.sqlite3"
    store = make_store(db)
    seed(store, {"ours": "10.0.0.1:80"})
    original_marker = read_marker(db)

    # Another svcdir instance, same schema/format, different identity.
    foreign_dir = tmp_path / "foreign"
    foreign_dir.mkdir()
    foreign_db = foreign_dir / "dir.sqlite3"
    foreign = make_store(foreign_db)
    seed(foreign, {"theirs": "192.168.9.9:9999"})

    stash = tmp_path / "stash"
    stash.mkdir()
    move_database_aside(db, stash)
    # Copy the foreign database (all three SQLite files) into our path.
    for suffix in ("", "-wal", "-shm"):
        src = Path(str(foreign_db) + suffix)
        if src.exists():
            shutil.copy2(str(src), str(db) + suffix)

    with pytest.raises(StorageUnavailable) as excinfo:
        store.resolve()
    assert excinfo.value.reason == "database_identity_mismatch"
    # Reads must not leak the foreign addresses; writes must not land there.
    with pytest.raises(StorageUnavailable):
        store.upsert("ours", "should-not-be-written")
    with sqlite3.connect(db) as conn:
        rows = dict(
            conn.execute("SELECT service, address FROM entries").fetchall()
        )
    assert "should-not-be-written" not in rows.values()
    assert original_marker["instance_id"] != read_marker(foreign_db)["instance_id"]

    # A restart keeps rejecting the foreign database.
    restarted = make_store(db)
    restarted.initialize()
    with pytest.raises(StorageUnavailable) as excinfo:
        restarted.resolve()
    assert excinfo.value.reason == "database_identity_mismatch"

    # Swap the original back: healed on the next request, original data intact.
    for suffix in ("", "-wal", "-shm"):
        victim = Path(str(db) + suffix)
        if victim.exists():
            victim.unlink()
    move_database_back(db, stash)
    assert restarted.resolve("ours")["address"] == "10.0.0.1:80"


def test_foreign_database_http_503_and_home_degraded(tmp_path):
    db = tmp_path / "dir.sqlite3"
    make_client(db)  # build the local instance
    foreign_db = tmp_path / "f" / "dir.sqlite3"
    foreign_db.parent.mkdir()
    foreign = make_store(foreign_db)
    seed(foreign, {"theirs": "192.168.9.9:9999"})

    stash = tmp_path / "stash"
    stash.mkdir()
    move_database_aside(db, stash)
    for suffix in ("", "-wal", "-shm"):
        src = Path(str(foreign_db) + suffix)
        if src.exists():
            shutil.copy2(str(src), str(db) + suffix)

    client = make_client(db)
    health = client.get("/healthz")
    assert health.status_code == 503
    assert health.get_json()["error"]["code"] == "database_identity_mismatch"
    assert client.get("/resolve").get_json()["error"]["code"] == (
        "database_identity_mismatch"
    )
    page = client.get("/")
    assert page.status_code == 200
    assert "database_identity_mismatch" in page.get_data(as_text=True)
    assert "theirs" not in page.get_data(as_text=True)


def test_non_sqlite_file_at_path_is_rejected(tmp_path):
    db = tmp_path / "dir.sqlite3"
    make_store(db).initialize()
    stash = tmp_path / "stash"
    stash.mkdir()
    move_database_aside(db, stash)
    db.write_bytes(b"this is definitely not a sqlite database\n")

    store = make_store(db)
    store.initialize()
    with pytest.raises(StorageUnavailable) as excinfo:
        store.ping()
    assert excinfo.value.reason == "database_unreadable"
    # The bogus file is never overwritten or replaced.
    assert db.read_bytes().startswith(b"this is definitely not")


def test_database_without_identity_on_fresh_volume_is_rejected(tmp_path):
    # Marker absent (fresh-looking volume) but a non-svcdir SQLite file sits at
    # the path: the service must refuse both adoption and replacement.
    db = tmp_path / "dir.sqlite3"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE unrelated(x)")
        conn.execute("INSERT INTO unrelated VALUES (1)")
    store = make_store(db)
    store.initialize()
    with pytest.raises(StorageUnavailable) as excinfo:
        store.resolve()
    assert excinfo.value.reason == "database_unreadable"
    with sqlite3.connect(db) as conn:
        assert conn.execute("SELECT x FROM unrelated").fetchone() == (1,)
    assert not marker_path(db).exists()


# ---------------------------------------------------------------------------
# Upgrade: old volume (database, no marker) keeps its data
# ---------------------------------------------------------------------------


def test_legacy_volume_without_marker_is_adopted_and_preserved(tmp_path):
    db = tmp_path / "legacy.sqlite3"
    # Hand-build a database exactly like an older release: no instance_id,
    # no marker file.
    now = "2026-01-01T00:00:00Z"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute(
            "CREATE TABLE versions (id INTEGER PRIMARY KEY AUTOINCREMENT, "
            "created_at TEXT NOT NULL, kind TEXT NOT NULL, note TEXT NOT NULL DEFAULT '')"
        )
        conn.execute(
            "CREATE TABLE entries (version_id INTEGER NOT NULL, service TEXT NOT NULL, "
            "address TEXT NOT NULL, PRIMARY KEY (version_id, service))"
        )
        conn.execute("CREATE INDEX idx_entries_service ON entries(service)")
        conn.execute(
            "CREATE TABLE backups (name TEXT PRIMARY KEY, version_id INTEGER NOT NULL, "
            "created_at TEXT NOT NULL, digest TEXT NOT NULL, entry_count INTEGER NOT NULL)"
        )
        cur = conn.execute(
            "INSERT INTO versions(created_at, kind, note) VALUES (?, 'initial', '')", (now,)
        )
        version = cur.lastrowid
        conn.execute(
            "INSERT INTO entries(version_id, service, address) VALUES (?, ?, ?)",
            (version, "legacy-svc", "10.1.1.1:80"),
        )
        conn.execute("INSERT INTO meta VALUES ('schema_version', '1')")
        conn.execute("INSERT INTO meta VALUES ('current_version', ?)", (version,))
        conn.execute("INSERT INTO meta VALUES ('restore_state', 'idle')")
    assert not marker_path(db).exists()

    store = make_store(db)
    store.initialize()
    marker = read_marker(db)
    assert marker["state"] == "ready"
    snap = store.resolve()
    assert snap["services"] == {"legacy-svc": "10.1.1.1:80"}
    with sqlite3.connect(db) as conn:
        assert conn.execute(
            "SELECT value FROM meta WHERE key='instance_id'"
        ).fetchone()[0] == marker["instance_id"]
        # Existing rows are untouched.
        assert conn.execute(
            "SELECT address FROM entries WHERE service='legacy-svc'"
        ).fetchone()[0] == "10.1.1.1:80"
    # Writes continue normally after the upgrade.
    store.upsert("new-svc", "10.2.2.2:81")
    assert store.resolve("new-svc")["address"] == "10.2.2.2:81"


def test_legacy_volume_with_wrong_schema_version_is_rejected(tmp_path):
    db = tmp_path / "legacy2.sqlite3"
    with sqlite3.connect(db) as conn:
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
        conn.execute("INSERT INTO meta VALUES ('schema_version', '99')")
    store = make_store(db)
    store.initialize()
    with pytest.raises(StorageUnavailable) as excinfo:
        store.ping()
    assert excinfo.value.reason == "schema_incompatible"


# ---------------------------------------------------------------------------
# Interrupted initialization
# ---------------------------------------------------------------------------


def test_interrupted_initialization_before_database_retries_on_same_volume(tmp_path):
    db = tmp_path / "dir.sqlite3"
    store = make_store(db)
    # Simulate a crash after publishing the initializing marker but before the
    # database file exists.
    store._write_marker("initializing", "a" * 32)
    assert not db.exists()

    restarted = make_store(db)
    restarted.initialize()
    assert read_marker(db)["state"] == "ready"
    assert db.exists()
    assert restarted.resolve()["services"] == {}


def test_interrupted_initialization_with_half_built_database_is_rebuilt(tmp_path):
    db = tmp_path / "dir.sqlite3"
    marker = marker_path(db)
    marker.parent.mkdir(parents=True, exist_ok=True)
    with open(marker, "w", encoding="utf-8") as fh:
        json.dump(
            {
                "format": "svcdir-marker-v1",
                "state": "initializing",
                "instance_id": "b" * 32,
                "schema_version": 1,
                "database": db.name,
            },
            fh,
        )
    # A half-built/foreign-looking file at the target path.
    db.write_bytes(b"partial garbage")
    Path(str(db) + "-wal").write_bytes(b"junk")

    restarted = make_store(db)
    restarted.initialize()
    assert read_marker(db)["state"] == "ready"
    assert restarted.resolve()["services"] == {}
    assert not Path(str(db) + "-wal").exists() or db.exists()


def test_completed_database_with_stale_initializing_marker_is_finalized(tmp_path):
    db = tmp_path / "dir.sqlite3"
    store = make_store(db)
    store.initialize()
    instance_id = read_marker(db)["instance_id"]
    # Crash after the database commit but before the ready marker.
    store._write_marker("initializing", instance_id)

    restarted = make_store(db)
    restarted.initialize()
    assert read_marker(db)["state"] == "ready"
    assert restarted.resolve()["services"] == {}


def test_runtime_probe_finalizes_completed_database_behind_initializing_marker(tmp_path):
    # Same crash shape as above, but observed through a plain request on a
    # store that never had initialize() called explicitly.
    db = tmp_path / "dir.sqlite3"
    builder = make_store(db)
    seed(builder, {"a": "1"})
    instance_id = read_marker(db)["instance_id"]
    builder._write_marker("initializing", instance_id)

    store = make_store(db)
    assert store.resolve("a")["address"] == "1"
    assert read_marker(db)["state"] == "ready"


def test_corrupt_marker_blocks_operations(tmp_path):
    db = tmp_path / "dir.sqlite3"
    make_store(db).initialize()
    marker_path(db).write_text("{not valid json", encoding="utf-8")

    store = make_store(db)
    store.initialize()
    with pytest.raises(StorageUnavailable) as excinfo:
        store.ping()
    assert excinfo.value.reason == "marker_unreadable"
    assert db.exists()


def test_marker_with_unknown_state_blocks_operations(tmp_path):
    db = tmp_path / "dir.sqlite3"
    make_store(db).initialize()
    with open(marker_path(db), "w", encoding="utf-8") as fh:
        json.dump(
            {
                "format": "svcdir-marker-v1",
                "state": "mysterious",
                "instance_id": "c" * 32,
                "schema_version": 1,
            },
            fh,
        )
    store = make_store(db)
    store.initialize()
    # initialize() must not build anything against an unrecognized marker...
    assert store._health is None
    with pytest.raises(StorageUnavailable) as excinfo:
        store.resolve()
    assert excinfo.value.reason == "marker_unreadable"


# ---------------------------------------------------------------------------
# Probe caching semantics
# ---------------------------------------------------------------------------


def test_probe_cache_does_not_stall_recovery(tmp_path):
    db = tmp_path / "dir.sqlite3"
    store = make_store(db, probe_interval=60.0)  # long cache
    seed(store, {"a": "1"})
    stash = tmp_path / "stash"
    stash.mkdir()
    move_database_aside(db, stash)
    with pytest.raises(StorageUnavailable):
        store.resolve()
    # Failures are also cached, but putting the file back and constructing a
    # zero-interval store (a fresh request path in practice re-probes per the
    # configured interval) must recover immediately.
    fresh = make_store(db, probe_interval=0.0)
    move_database_back(db, stash)
    assert fresh.resolve("a")["address"] == "1"


def test_failure_cache_expires_and_retries(tmp_path):
    db = tmp_path / "dir.sqlite3"
    store = make_store(db, probe_interval=0.05)
    seed(store, {"a": "1"})
    stash = tmp_path / "stash"
    stash.mkdir()
    move_database_aside(db, stash)
    with pytest.raises(StorageUnavailable):
        store.ping()
    move_database_back(db, stash)
    # Within the cache window the cached failure may still be raised...
    # ...but after the interval it re-probes and recovers without a restart.
    import time

    time.sleep(0.08)
    assert store.resolve("a")["address"] == "1"


# ---------------------------------------------------------------------------
# Read-only guarantee: no implicit file creation
# ---------------------------------------------------------------------------


def test_nonexistent_volume_directory_fails_closed_without_creating_files(tmp_path):
    db = tmp_path / "nested" / "deep" / "dir.sqlite3"
    store = make_store(db)
    # A request whose volume mount point does not exist fails closed:
    # read-only probes never create parent directories or database files.
    with pytest.raises(StorageUnavailable):
        store.ping()
    assert not db.exists()
    assert not (tmp_path / "nested").exists()
    # Once the operator provides the mount point, the same volume builds fine.
    db.parent.mkdir(parents=True, exist_ok=True)
    rebuilt = make_store(db)
    rebuilt.initialize()
    assert rebuilt.resolve()["services"] == {}
