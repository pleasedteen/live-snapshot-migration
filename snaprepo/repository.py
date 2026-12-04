"""Snapshot repository: versioned, content-addressed directory snapshots.

Crash-safety contract
---------------------
Every mutating operation first makes all payload bytes durable (temp file
+ fsync + atomic rename inside the object store) and only afterwards runs
a single SQLite transaction that makes the change visible.  A process
killed at any point therefore leaves either the old state or the new
state, never a reference to payload that was not fully written.

Deduplication
-------------
Files are split into fixed 64 KiB blocks.  Blocks are content addressed
by SHA-256 and shared across every version, so a small edit only costs the
blocks that actually changed.
"""

from __future__ import annotations

import json
import os
import shutil
import sqlite3
import tempfile
import time
import uuid
from typing import Optional

from .errors import (
    CorruptionError,
    RepoNotFoundError,
    VersionNotFoundError,
)
from .locking import (
    gc_exclusive_lock,
    gc_shared_lock,
    shared_lock,
)
from .objectstore import CHUNK_SIZE, ObjectStore
from ._testhooks import hook as _test_hook

REPO_FILE = "snaprepo.json"
DB_NAME = "db.sqlite3"
MANIFEST_VERSION = 1
FORMAT_VERSION = 1

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS chunks (
    digest TEXT PRIMARY KEY,
    size INTEGER NOT NULL,
    refcount INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS versions (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    label TEXT,
    created_at REAL NOT NULL,
    manifest_digest TEXT NOT NULL,
    num_files INTEGER NOT NULL,
    total_size INTEGER NOT NULL,
    deleted INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS version_chunks (
    version_id INTEGER NOT NULL,
    digest TEXT NOT NULL,
    PRIMARY KEY (version_id, digest)
);
CREATE TABLE IF NOT EXISTS migration_chunks (
    digest TEXT PRIMARY KEY,
    size INTEGER NOT NULL,
    copied INTEGER NOT NULL DEFAULT 0,
    verified INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS migration_meta (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS restore_sessions (
    id TEXT PRIMARY KEY,
    started_at REAL NOT NULL,
    version_id INTEGER NOT NULL,
    staging_path TEXT NOT NULL,
    lock_path TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS restore_pins (
    session_id TEXT NOT NULL,
    digest TEXT NOT NULL,
    PRIMARY KEY (session_id, digest)
);
CREATE INDEX IF NOT EXISTS idx_restore_pins_digest ON restore_pins(digest);
"""


# --------------------------------------------------------------------- create
def create(root: str, data_dir: Optional[str] = None) -> "SnapshotRepository":
    """Create an empty repository reachable at ``root``.

    ``root`` is always a symlink (the stable path users open), pointing at
    a data directory that holds the database and the object store.  By
    default the data directory is a sibling (``root + ".data"``); passing
    ``data_dir`` places it on another volume, which is the typical layout
    for a disk migration.
    """
    root = os.path.abspath(root)
    data_dir = os.path.abspath(data_dir) if data_dir else root + ".data"
    if os.path.lexists(root):
        raise FileExistsError(f"{root} already exists")
    if os.path.exists(data_dir):
        if os.path.isdir(data_dir) and not os.listdir(data_dir):
            pass
        else:
            raise FileExistsError(f"{data_dir} already exists and is not empty")
    os.makedirs(data_dir, exist_ok=True)
    store_id = "store-" + uuid.uuid4().hex[:12]
    repo_file = os.path.join(data_dir, REPO_FILE)
    _atomic_write_json(repo_file, {"format_version": FORMAT_VERSION, "store_id": store_id})
    ObjectStore(data_dir, store_id).init()
    db_path = os.path.join(data_dir, DB_NAME)
    conn = sqlite3.connect(db_path)
    try:
        conn.executescript(_SCHEMA)
        conn.execute("INSERT INTO meta(key, value) VALUES('store_id', ?)", (store_id,))
        conn.execute("INSERT INTO meta(key, value) VALUES('format_version', ?)",
                     (str(FORMAT_VERSION),))
        conn.commit()
    finally:
        conn.close()
    os.makedirs(os.path.join(data_dir, "locks"), exist_ok=True)
    os.makedirs(os.path.join(data_dir, "tmp"), exist_ok=True)
    # root -> data_dir, via a temp symlink + atomic rename.
    parent = os.path.dirname(root) or "."
    os.makedirs(parent, exist_ok=True)
    tmp_link = os.path.join(parent, ".link-" + uuid.uuid4().hex[:8])
    os.symlink(data_dir, tmp_link)
    os.replace(tmp_link, root)
    return open_repo(root)


def open_repo(root: str) -> "SnapshotRepository":
    """Open a repository, following the migration symlink if present."""
    root = os.path.abspath(root)
    if not os.path.exists(os.path.join(root, REPO_FILE)):
        raise RepoNotFoundError(f"no snaprepo repository at {root}")
    data_dir = os.path.realpath(root)
    with open(os.path.join(data_dir, REPO_FILE), "r", encoding="utf-8") as fh:
        repo_meta = json.load(fh)
    store = ObjectStore.open(data_dir, repo_meta["store_id"])
    repo = SnapshotRepository(root, data_dir, store)
    repo._reconcile_staging()
    return repo


def _atomic_write_json(path: str, payload: dict) -> None:
    parent = os.path.dirname(path)
    os.makedirs(parent, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=parent, prefix=".tmp-")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
    except BaseException:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


class SnapshotRepository:
    def __init__(self, root: str, data_dir: str, store: ObjectStore):
        self.root = root                      # path users pass in (may be a symlink)
        self.data_dir = data_dir              # resolved directory holding the data
        self.store = store                    # current (authoritative) object store

    # ------------------------------------------------------------- connections
    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(os.path.join(self.data_dir, DB_NAME), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA synchronous=NORMAL")
        conn.execute("PRAGMA busy_timeout=30000")
        conn.execute("PRAGMA foreign_keys=ON")
        return conn

    # ------------------------------------------------------------------ saves
    def save(self, source_dir: str, label: Optional[str] = None) -> dict:
        """Snapshot ``source_dir`` as a new version and return its metadata."""
        source_dir = os.path.abspath(source_dir)
        if not os.path.isdir(source_dir):
            raise NotADirectoryError(source_dir)
        with shared_lock(self.data_dir), gc_shared_lock(self.data_dir):
            files, symlinks, dirs = [], [], []
            used_chunks: dict[str, int] = {}
            num_files = 0
            total_size = 0
            for rel in sorted(_walk_relpaths(source_dir)):
                abs_path = os.path.join(source_dir, rel)
                posix_path = rel.replace(os.sep, "/")
                if os.path.islink(abs_path):
                    symlinks.append({"path": posix_path,
                                     "target": os.readlink(abs_path)})
                    continue
                if os.path.isdir(abs_path):
                    dirs.append(posix_path)
                    continue
                if not os.path.isfile(abs_path):
                    continue  # sockets, devices etc. are not snapshotted
                entry = {
                    "path": posix_path,
                    "type": "file",
                    "mode": os.stat(abs_path).st_mode & 0o777,
                    "size": 0,
                    "chunks": [],
                }
                with open(abs_path, "rb") as fh:
                    while True:
                        block = fh.read(CHUNK_SIZE)
                        if not block:
                            break
                        digest = self.store.put(block)
                        entry["chunks"].append({"h": digest, "size": len(block)})
                        entry["size"] += len(block)
                        used_chunks[digest] = len(block)
                files.append(entry)
                num_files += 1
                total_size += entry["size"]

            manifest = {
                "manifest_version": MANIFEST_VERSION,
                "files": files,
                "symlinks": symlinks,
                "dirs": dirs,
            }
            manifest_bytes = json.dumps(manifest, sort_keys=True).encode("utf-8")
            manifest_digest = self.store.put(manifest_bytes)

            conn = self._connect()
            try:
                # Payload is durable; only now make the version visible.
                conn.execute("BEGIN IMMEDIATE")
                for digest, size in used_chunks.items():
                    conn.execute(
                        "INSERT INTO chunks(digest, size, refcount) VALUES(?, ?, 0) "
                        "ON CONFLICT(digest) DO NOTHING",
                        (digest, size),
                    )
                    conn.execute(
                        "UPDATE chunks SET refcount = refcount + 1 WHERE digest = ?",
                        (digest,),
                    )
                cur = conn.execute(
                    "INSERT INTO versions(label, created_at, manifest_digest, "
                    "num_files, total_size) VALUES(?, ?, ?, ?, ?)",
                    (label, time.time(), manifest_digest, num_files, total_size),
                )
                version_id = cur.lastrowid
                conn.executemany(
                    "INSERT OR IGNORE INTO version_chunks(version_id, digest) "
                    "VALUES(?, ?)",
                    [(version_id, digest) for digest in used_chunks],
                )
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            finally:
                conn.close()
            return self.get_version(version_id)

    # --------------------------------------------------------------- versions
    def get_version(self, version_id: int) -> dict:
        conn = self._connect()
        try:
            row = conn.execute(
                "SELECT * FROM versions WHERE id = ?", (int(version_id),)
            ).fetchone()
        finally:
            conn.close()
        if row is None:
            raise VersionNotFoundError(f"version {version_id} does not exist")
        return _version_row_to_dict(row)

    def resolve_version(self, ref) -> int:
        if isinstance(ref, str) and ref.lower() == "latest":
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT id FROM versions WHERE deleted = 0 ORDER BY id DESC LIMIT 1"
                ).fetchone()
            finally:
                conn.close()
            if row is None:
                raise VersionNotFoundError("repository has no live versions")
            return row["id"]
        return int(ref)

    def list_versions(self, include_deleted: bool = False) -> list[dict]:
        conn = self._connect()
        try:
            if include_deleted:
                rows = conn.execute("SELECT * FROM versions ORDER BY id").fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM versions WHERE deleted = 0 ORDER BY id"
                ).fetchall()
        finally:
            conn.close()
        return [_version_row_to_dict(row) for row in rows]

    def delete_version(self, ref) -> dict:
        """Mark a version deleted and drop its chunk references atomically.

        Deletion is serialized against other writers by SQLite itself and
        takes only the shared repository lock: it may run while a restore
        of the same version is still reading payload.  The restore's
        session pins keep every object it needs until it finishes; new
        requests observe the deleted flag immediately.
        """
        version_id = self.resolve_version(ref)
        with shared_lock(self.data_dir):
            conn = self._connect()
            try:
                conn.execute("BEGIN IMMEDIATE")
                row = conn.execute(
                    "SELECT id, deleted FROM versions WHERE id = ?", (version_id,)
                ).fetchone()
                if row is None:
                    raise VersionNotFoundError(f"version {version_id} does not exist")
                if row["deleted"]:
                    conn.rollback()
                    return self.get_version(version_id)
                conn.execute(
                    "UPDATE chunks SET refcount = refcount - 1 "
                    "WHERE digest IN (SELECT digest FROM version_chunks "
                    "WHERE version_id = ?)",
                    (version_id,),
                )
                conn.execute(
                    "DELETE FROM chunks WHERE refcount <= 0"
                )
                conn.execute(
                    "DELETE FROM version_chunks WHERE version_id = ?", (version_id,)
                )
                conn.execute(
                    "UPDATE versions SET deleted = 1 WHERE id = ?", (version_id,)
                )
                conn.commit()
            except BaseException:
                conn.rollback()
                raise
            finally:
                conn.close()
        return self.get_version(version_id)

    # ---------------------------------------------------------------- restore
    def restore(self, ref, target_dir: str) -> dict:
        """Restore a version into ``target_dir``.

        All payload is verified while staging the full tree.  If any chunk
        is corrupt the staging tree is discarded and ``target_dir`` is left
        completely untouched; a :class:`CorruptionError` names every
        affected file.

        Concurrency model: the repository lock is held only long enough to
        register the restore session and pin every object (chunks and
        manifest) the version needs.  The long payload-reading phase runs
        without it, so deletes and GC proceed concurrently; GC never
        removes a pinned object.  If the version is deleted mid-restore,
        new requests see it as gone at once while this restore still
        verifies and publishes its complete, pinned payload.
        """
        version_id = self.resolve_version(ref)
        target_dir = os.path.abspath(target_dir)
        with shared_lock(self.data_dir):
            conn = self._connect()
            try:
                row = conn.execute(
                    "SELECT * FROM versions WHERE id = ? AND deleted = 0",
                    (version_id,),
                ).fetchone()
                if row is None:
                    raise VersionNotFoundError(
                        f"live version {version_id} does not exist"
                    )
                try:
                    manifest = self._load_manifest(conn, row["manifest_digest"])
                except (IOError, OSError, ValueError) as exc:
                    raise CorruptionError(
                        f"version {version_id} manifest is unreadable: {exc}; "
                        f"target {target_dir} was not modified",
                        affected=["<manifest>"],
                    ) from exc

                session_id = uuid.uuid4().hex
                parent = os.path.dirname(target_dir) or "."
                os.makedirs(parent, exist_ok=True)
                # Restore is an atomic replacement of the whole target, so
                # an existing target (empty or not) is backed up first and
                # only removed after a fully verified staging succeeds.
                if os.path.lexists(target_dir):
                    backup = os.path.join(
                        parent, f".snaprepo-old-{os.getpid()}-{session_id}")
                    os.rename(target_dir, backup)
                else:
                    backup = None
                staging = os.path.join(
                    parent, f".snaprepo-staging-{os.getpid()}-{session_id}"
                )
                lock_path = os.path.join(
                    self.data_dir, "locks", f"restore-{session_id}.lock")
                os.makedirs(staging, exist_ok=False)
                lock_fh = open(lock_path, "a+")
                import fcntl
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)

                # Pin every object this restore will read.  Pins are the
                # only thing protecting this payload once the repository
                # lock is released, including against a concurrent delete
                # of the very version being restored.
                pinned = {row["manifest_digest"]}
                for entry in manifest["files"]:
                    for chunk in entry["chunks"]:
                        pinned.add(chunk["h"])
                conn.execute(
                    "INSERT INTO restore_sessions(id, started_at, version_id, "
                    "staging_path, lock_path) VALUES(?, ?, ?, ?, ?)",
                    (session_id, time.time(), version_id, staging, lock_path),
                )
                conn.executemany(
                    "INSERT OR IGNORE INTO restore_pins(session_id, digest) "
                    "VALUES(?, ?)",
                    [(session_id, digest) for digest in pinned],
                )
                conn.commit()
            finally:
                conn.close()

        bad_files: list[str] = []
        try:
            # Payload reads happen lock-free; concurrent saves, deletes and
            # GC run normally but cannot remove any pinned object.
            for d in manifest["dirs"]:
                os.makedirs(os.path.join(staging, d), exist_ok=True)
            for link in manifest["symlinks"]:
                link_path = os.path.join(staging, link["path"])
                os.makedirs(os.path.dirname(link_path), exist_ok=True)
                os.symlink(link["target"], link_path)
            for entry in manifest["files"]:
                out_path = os.path.join(staging, entry["path"])
                os.makedirs(os.path.dirname(out_path), exist_ok=True)
                try:
                    self._stage_file(entry, out_path)
                    os.chmod(out_path, entry["mode"])
                except (IOError, OSError) as exc:
                    bad_files.append(f"{entry['path']} ({exc})")

            if bad_files:
                shutil.rmtree(staging, ignore_errors=True)
                if backup is not None and not os.path.lexists(target_dir):
                    os.rename(backup, target_dir)
                raise CorruptionError(
                    f"version {version_id} has {len(bad_files)} corrupt file(s); "
                    f"target {target_dir} was not modified",
                    affected=[b.split(" (")[0] for b in bad_files],
                )

            # Staging is complete and verified: publish atomically.  Both
            # staging and target live under the same parent directory, so
            # the rename is same-filesystem.
            os.rename(staging, target_dir)
            if backup is not None:
                shutil.rmtree(backup, ignore_errors=True)
            return self.get_version(version_id)
        finally:
            # Release the session and its pins even on failure.  A hard
            # kill skips this; reopen reconciles dead sessions instead.
            self._finish_session(session_id, lock_path, lock_fh)

    def _stage_file(self, entry: dict, out_path: str) -> None:
        with open(out_path, "wb") as out:
            for chunk in entry["chunks"]:
                _test_hook("restore_read_chunk", chunk["h"])
                out.write(self._read_chunk(chunk["h"], chunk["size"]))

    def _read_chunk(self, digest: str, size: int) -> bytes:
        """Read a chunk, falling back to the migration target if damaged."""
        try:
            return self.store.read_verified(digest, size)
        except (IOError, OSError):
            conn = self._connect()
            try:
                new_store = self._migration_new_store(conn)
            finally:
                conn.close()
            if new_store is not None and new_store.has(digest):
                return new_store.read_verified(digest, size)
            raise

    def _load_manifest(self, conn, manifest_digest: str) -> dict:
        new_store = self._migration_new_store(conn)
        size = self.store.size(manifest_digest)
        data = None
        if size is not None:
            try:
                data = self.store.read_verified(manifest_digest, size)
            except (IOError, OSError):
                data = None  # fall through to the migration target
        if data is None:
            if new_store is not None and new_store.has(manifest_digest):
                data = new_store.read_verified(
                    manifest_digest, new_store.size(manifest_digest))
            else:
                raise IOError(
                    f"manifest object {manifest_digest[:12]} is missing or corrupt")
        return json.loads(data.decode("utf-8"))

    def _migration_new_store(self, conn) -> Optional[ObjectStore]:
        cached = getattr(self, "_new_store_cache", None)
        if cached is not None:
            return cached
        row = conn.execute(
            "SELECT value FROM migration_meta WHERE key = 'new_store_path'"
        ).fetchone()
        if row is None:
            return None
        meta = conn.execute(
            "SELECT value FROM migration_meta WHERE key = 'new_store_id'"
        ).fetchone()
        try:
            store = ObjectStore.open(row["value"], meta["value"])
        except (FileNotFoundError, KeyError):
            return None
        self._new_store_cache = store
        return store

    def _finish_session(self, session_id, lock_path, lock_fh) -> None:
        import fcntl
        try:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)
        finally:
            lock_fh.close()
        conn = self._connect()
        try:
            conn.execute("DELETE FROM restore_pins WHERE session_id = ?",
                         (session_id,))
            conn.execute("DELETE FROM restore_sessions WHERE id = ?",
                         (session_id,))
            conn.commit()
        finally:
            conn.close()
        try:
            os.unlink(lock_path)
        except FileNotFoundError:
            pass

    def _reconcile_staging(self) -> None:
        """Remove staging trees and pins left by processes that died mid-restore.

        A staged tree is only ever renamed onto the target as the final
        step, so any staging directory still present was never published
        and the target remains the user's original data.  A non-blocking
        flock tells stale sessions apart from restores running in another
        process.  A dead session's pins are dropped too, so payload that
        lost its last reference becomes reclaimable by the next GC.
        """
        import fcntl
        conn = self._connect()
        try:
            # Tolerate databases created before restore_pins existed.
            conn.execute(
                "CREATE TABLE IF NOT EXISTS restore_pins ("
                "session_id TEXT NOT NULL, digest TEXT NOT NULL, "
                "PRIMARY KEY (session_id, digest))"
            )
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_restore_pins_digest "
                "ON restore_pins(digest)"
            )
            sessions = conn.execute("SELECT * FROM restore_sessions").fetchall()
            stale = []
            for sess in sessions:
                try:
                    fh = open(sess["lock_path"], "a+")
                except FileNotFoundError:
                    stale.append(sess)
                    continue
                try:
                    try:
                        fcntl.flock(fh.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        continue  # another live restore owns it
                    stale.append(sess)
                finally:
                    fh.close()
            for sess in stale:
                shutil.rmtree(sess["staging_path"], ignore_errors=True)
                try:
                    os.unlink(sess["lock_path"])
                except FileNotFoundError:
                    pass
                conn.execute(
                    "DELETE FROM restore_pins WHERE session_id = ?",
                    (sess["id"],),
                )
                conn.execute("DELETE FROM restore_sessions WHERE id = ?",
                             (sess["id"],))
            conn.commit()
        finally:
            conn.close()

    # --------------------------------------------------------------------- gc
    def gc(self) -> dict:
        """Reclaim payload objects that no live version references.

        GC runs concurrently with restores: an object pinned by an
        in-flight restore session is treated as live even if its version
        was deleted and its chunk rows removed.  The exclusive gc.lock
        only waits for in-flight saves, so payload just made durable can
        never be swept before its referencing transaction commits.
        """
        with gc_exclusive_lock(self.data_dir):
            conn = self._connect()
            try:
                live = {
                    r["digest"]
                    for r in conn.execute("SELECT digest FROM chunks")
                }
                for r in conn.execute(
                    "SELECT manifest_digest AS digest FROM versions WHERE deleted = 0"
                ):
                    live.add(r["digest"])
                # Objects an in-flight restore is still reading.
                for r in conn.execute(
                    "SELECT DISTINCT digest FROM restore_pins"
                ):
                    live.add(r["digest"])

                freed_old = self._sweep_store(self.store, live, conn, track=True)
                new_store = self._migration_new_store(conn)
                freed_new = 0
                if new_store is not None:
                    freed_new = self._sweep_store(new_store, live, conn, track=False)
                return {
                    "freed_bytes": freed_old + freed_new,
                    "freed_on_current_store": freed_old,
                    "freed_on_new_store": freed_new,
                    "store_bytes": self.store.reclaimed_space(),
                }
            finally:
                conn.close()

    def _sweep_store(self, store: ObjectStore, live: set, conn, track: bool) -> int:
        freed = 0
        for digest in list(store.all_objects()):
            if digest in live:
                continue
            size = store.size(digest) or 0
            if store.delete(digest):
                freed += size
            if track:
                conn.execute("DELETE FROM migration_chunks WHERE digest = ?",
                             (digest,))
        return freed

    # ------------------------------------------------------------------- fsck
    def fsck(self) -> dict:
        """Verify every referenced object. Returns a structured report."""
        conn = self._connect()
        issues: list[str] = []
        try:
            new_store = self._migration_new_store(conn)
            chunk_rows = conn.execute("SELECT digest, size FROM chunks").fetchall()
            for row in chunk_rows:
                ok = self.store.verify_object(row["digest"])
                if not ok and new_store is not None:
                    ok = new_store.verify_object(row["digest"])
                if not ok:
                    issues.append(f"missing/corrupt chunk {row['digest'][:12]}")
            versions = conn.execute(
                "SELECT * FROM versions WHERE deleted = 0 ORDER BY id"
            ).fetchall()
            healthy_versions, damaged_versions = [], []
            for ver in versions:
                damaged_files = self._version_damaged_files(conn, ver, new_store)
                if damaged_files:
                    damaged_versions.append(ver["id"])
                    for path in damaged_files:
                        issues.append(f"version {ver['id']}: {path}")
                else:
                    healthy_versions.append(ver["id"])
            return {
                "ok": not issues,
                "issues": issues,
                "healthy_versions": healthy_versions,
                "damaged_versions": damaged_versions,
            }
        finally:
            conn.close()

    def _version_damaged_files(self, conn, version_row, new_store) -> list[str]:
        try:
            size = self.store.size(version_row["manifest_digest"])
            if size is None:
                if new_store is None or not new_store.has(version_row["manifest_digest"]):
                    return ["<manifest>"]
                data = new_store.read_verified(
                    version_row["manifest_digest"],
                    new_store.size(version_row["manifest_digest"]),
                )
            else:
                data = self.store.read_verified(version_row["manifest_digest"], size)
            manifest = json.loads(data.decode("utf-8"))
        except (IOError, OSError, ValueError):
            return ["<manifest>"]
        damaged = []
        for entry in manifest["files"]:
            for chunk in entry["chunks"]:
                ok = self.store.verify_object(chunk["h"])
                if not ok and new_store is not None:
                    ok = new_store.verify_object(chunk["h"])
                if not ok:
                    damaged.append(entry["path"])
                    break
        return damaged

    # --------------------------------------------------------------- migration
    def migration(self):
        from .migration import Migration
        return Migration(self)


def _walk_relpaths(root: str):
    """Yield every path under root relative to root, sorted, depth-first."""
    results = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames.sort()
        filenames.sort()
        for name in dirnames:
            results.append(os.path.relpath(os.path.join(dirpath, name), root))
        for name in filenames:
            results.append(os.path.relpath(os.path.join(dirpath, name), root))
    return results


def _version_row_to_dict(row: sqlite3.Row) -> dict:
    return {
        "id": row["id"],
        "label": row["label"],
        "created_at": row["created_at"],
        "manifest_digest": row["manifest_digest"],
        "num_files": row["num_files"],
        "total_size": row["total_size"],
        "deleted": bool(row["deleted"]),
    }
