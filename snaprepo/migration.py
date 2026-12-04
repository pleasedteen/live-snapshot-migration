"""Disk migration: relocate a live repository onto a new volume.

Workflow
--------
1. ``begin(new_data_dir)`` initializes an empty object store on the new
   volume and records the migration in the *old* authoritative database.
2. ``sync_once()`` / ``run()`` incrementally copy and verify payload
   objects.  Already-verified objects are reused after a restart (no
   re-copy, no full re-read -- only existence/size is checked).  Saves,
   restores, deletes and GC keep working throughout, with writes landing
   on the authoritative store (the one the stable symlink currently
   points at) and later waves picking up new objects.
3. ``switch()`` performs one final catch-up, enforces the health gate
   (every retained version must have a readable copy somewhere), copies
   the SQLite database and atomically repoints the root symlink at the
   new data directory.  No payload is read or written during switch.

A process killed at any point leaves the migration row on disk; opening
the repository again and calling ``sync_once``/``switch`` simply resumes.
A process that holds an old handle, or is queued on the old lock when the
switch happens, re-resolves the stable symlink and transparently rebinds
onto the new authoritative directory, so no operation is ever committed
to an abandoned disk and a late switch never overwrites confirmed
post-cut-over changes.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
import uuid

from .errors import MigrationBlockedError, MigrationNotRunningError
from .locking import repo_operation_lock
from .objectstore import ObjectStore
from .repository import REPO_FILE, _atomic_write_json


class Migration:
    def __init__(self, repo):
        self.repo = repo

    # ------------------------------------------------------------------- begin
    def begin(self, new_data_dir: str) -> dict:
        new_data_dir = os.path.abspath(new_data_dir)
        with repo_operation_lock(self.repo, exclusive=True):
            conn = self.repo._connect()
            try:
                existing = conn.execute(
                    "SELECT value FROM migration_meta WHERE key = 'new_data_dir'"
                ).fetchone()
                if existing is not None:
                    new_data_dir = existing["value"]
                else:
                    if os.path.exists(new_data_dir) and os.listdir(new_data_dir):
                        raise FileExistsError(
                            f"{new_data_dir} exists and is not empty"
                        )
                    os.makedirs(new_data_dir, exist_ok=True)
                    new_store_id = "store-" + uuid.uuid4().hex[:12]
                    ObjectStore(new_data_dir, new_store_id).init()
                    # Repository metadata for the post-cut-over data dir.
                    _atomic_write_json(
                        os.path.join(new_data_dir, REPO_FILE),
                        {"format_version": 1, "store_id": new_store_id},
                    )
                    os.makedirs(os.path.join(new_data_dir, "locks"), exist_ok=True)
                    conn.executemany(
                        "INSERT INTO migration_meta(key, value) VALUES(?, ?)",
                        [
                            ("state", "copying"),
                            ("new_data_dir", new_data_dir),
                            ("new_store_id", new_store_id),
                            ("new_store_path", new_data_dir),
                            ("started_at", str(time.time())),
                        ],
                    )
                    conn.commit()
            finally:
                conn.close()
        return self.status()

    # -------------------------------------------------------------------- sync
    def sync_once(self) -> dict:
        """Run one copy wave. Safe to call repeatedly, including after a kill."""
        with repo_operation_lock(self.repo, exclusive=False):
            return self._sync_locked()

    def _sync_locked(self) -> dict:
        conn = self.repo._connect()
        try:
            meta = self._meta(conn)
            if not meta:
                raise MigrationNotRunningError("no migration in progress")
            new_store = ObjectStore.open(meta["new_data_dir"], meta["new_store_id"])

            # Register every object the current store must contain.
            conn.execute(
                "INSERT OR IGNORE INTO migration_chunks(digest, size, copied, verified) "
                "SELECT digest, size, 0, 0 FROM chunks"
            )
            conn.commit()

            copied, reused, failed, bytes_copied = 0, 0, 0, 0
            pending = conn.execute(
                "SELECT digest, size, copied FROM migration_chunks"
            ).fetchall()
            for row in pending:
                digest, size = row["digest"], row["size"]
                if row["copied"]:
                    # Already verified in an earlier wave / before a restart.
                    # Trust it only while the object still exists on the new
                    # disk with the expected length; otherwise re-copy it.
                    if new_store.has(digest) and new_store.size(digest) == size:
                        reused += 1
                        continue
                    conn.execute(
                        "UPDATE migration_chunks SET copied = 0, verified = 0 "
                        "WHERE digest = ?",
                        (digest,),
                    )
                # Restart fast path: an object verified earlier and still
                # present with the right length on the new disk is trusted.
                if new_store.has(digest) and new_store.size(digest) == size:
                    conn.execute(
                        "UPDATE migration_chunks SET copied = 1, verified = 1 "
                        "WHERE digest = ?",
                        (digest,),
                    )
                    reused += 1
                    continue
                if not self.repo.store.verify_object(digest):
                    failed += 1
                    continue
                path = _object_file(self.repo.store.root, digest)
                with open(path, "rb") as src:
                    new_store.put_stream(src)
                if not new_store.verify_object(digest):
                    failed += 1
                    continue
                conn.execute(
                    "UPDATE migration_chunks SET copied = 1, verified = 1, "
                    "size = ? WHERE digest = ?",
                    (size, digest),
                )
                copied += 1
                bytes_copied += size

            # Manifests are objects too but are not tracked in ``chunks``.
            manifest_copied, manifest_failed = self._copy_manifests(conn, new_store)
            conn.commit()
            return {
                "copied": copied,
                "reused_verified": reused,
                "failed": failed + manifest_failed,
                "bytes_copied": bytes_copied,
                "manifests_copied": manifest_copied,
            }
        finally:
            conn.close()

    def _copy_manifests(self, conn, new_store: ObjectStore) -> tuple[int, int]:
        copied = failed = 0
        rows = conn.execute(
            "SELECT DISTINCT manifest_digest FROM versions WHERE deleted = 0"
        ).fetchall()
        for row in rows:
            digest = row["manifest_digest"]
            if new_store.has(digest):
                continue
            if not self.repo.store.verify_object(digest):
                failed += 1
                continue
            with open(_object_file(self.repo.store.root, digest), "rb") as src:
                new_store.put_stream(src)
            if new_store.verify_object(digest):
                copied += 1
            else:
                failed += 1
        return copied, failed

    def run(self, idle_rounds: int = 2, max_rounds: int = 1000) -> dict:
        """Run copy waves until nothing new is found for ``idle_rounds`` rounds."""
        totals = {"copied": 0, "reused_verified": 0, "failed": 0,
                  "bytes_copied": 0, "manifests_copied": 0, "rounds": 0}
        idle = 0
        while idle < idle_rounds and totals["rounds"] < max_rounds:
            wave = self.sync_once()
            totals["rounds"] += 1
            for key in ("copied", "reused_verified", "failed",
                        "bytes_copied", "manifests_copied"):
                totals[key] += wave[key]
            idle = idle + 1 if wave["copied"] == 0 and wave["manifests_copied"] == 0 else 0
        return totals

    # ------------------------------------------------------------------ status
    def status(self) -> dict:
        self.repo.rebind_if_taken_over()
        conn = self.repo._connect()
        try:
            meta = self._meta(conn)
            if not meta:
                return {"running": False}
            total = conn.execute(
                "SELECT COUNT(*) AS n FROM migration_chunks"
            ).fetchone()["n"]
            copied = conn.execute(
                "SELECT COUNT(*) AS n FROM migration_chunks WHERE copied = 1"
            ).fetchone()["n"]
            affected = self._affected_versions(conn)
            return {
                "running": True,
                "state": meta.get("state", "copying"),
                "old_data_dir": self.repo.data_dir,
                "new_data_dir": meta["new_data_dir"],
                "objects_total": total + conn.execute(
                    "SELECT COUNT(DISTINCT manifest_digest) AS n "
                    "FROM versions WHERE deleted = 0"
                ).fetchone()["n"],
                "objects_copied": copied,
                "affected_versions": affected,
            }
        finally:
            conn.close()

    def _affected_versions(self, conn) -> list[int]:
        """Retained versions with no fully readable copy on either disk."""
        new_store = None
        meta = self._meta(conn)
        if meta:
            try:
                new_store = ObjectStore.open(meta["new_data_dir"], meta["new_store_id"])
            except FileNotFoundError:
                new_store = None
        damaged = []
        for ver in conn.execute(
            "SELECT * FROM versions WHERE deleted = 0 ORDER BY id"
        ).fetchall():
            if self.repo._version_damaged_files(conn, ver, new_store):
                damaged.append(ver["id"])
        return damaged

    # ------------------------------------------------------------------ switch
    def switch(self, before_final_sync=None, before_symlink_swap=None,
               after_symlink_swap=None) -> dict:
        """Cut over to the new volume with zero payload read/write.

        The optional callbacks are hooks used by the crash-restart and
        handover tests to kill the process at precisely defined moments.

        Contention safety: the lock is taken through the stable symlink.
        A switch that arrives after another process already completed the
        cut-over re-resolves the symlink while acquiring the lock, rebinds
        onto the new authoritative directory and exits immediately, so the
        late switch never overwrites changes confirmed on the new disk.
        """
        with repo_operation_lock(self.repo, exclusive=True):
            conn = self.repo._connect()
            try:
                meta = self._meta(conn)
                if not meta:
                    raise MigrationNotRunningError("no migration in progress")
                if meta.get("state") == "switched":
                    # Either a previous attempt finished (possibly on the
                    # old disk before the symlink swap) or this call lost a
                    # switch race and was rebound onto the new disk.  Make
                    # sure the stable path actually points at the new
                    # directory, then report without touching any payload.
                    self._ensure_symlink_at(meta["new_data_dir"])
                    return {
                        "already_switched": True,
                        "new_data_dir": meta["new_data_dir"],
                    }
                new_data_dir = meta["new_data_dir"]
                new_store_id = meta["new_store_id"]
            finally:
                conn.close()

            # Final catch-up while no other operation can start (exclusive).
            if before_final_sync is not None:
                before_final_sync()
            wave = self._sync_locked()

            conn = self.repo._connect()
            try:
                new_store = ObjectStore.open(new_data_dir, new_store_id)
                affected = []
                for ver in conn.execute(
                    "SELECT * FROM versions WHERE deleted = 0 ORDER BY id"
                ).fetchall():
                    if self.repo._version_damaged_files(conn, ver, new_store):
                        affected.append(ver["id"])
                if affected:
                    raise MigrationBlockedError(
                        "cannot switch: retained versions have no healthy copy; "
                        "repair or delete them and retry",
                        affected_versions=affected,
                    )
            finally:
                conn.close()

            # Move the database.  No payload bytes move here: objects were
            # copied and verified during sync waves.
            old_db = os.path.join(self.repo.data_dir, "db.sqlite3")
            new_db = os.path.join(new_data_dir, "db.sqlite3")
            for suffix in ("", "-wal", "-shm"):
                p = new_db + suffix
                if os.path.exists(p):
                    os.unlink(p)
            src = sqlite3.connect(old_db)
            try:
                dst = sqlite3.connect(new_db)
                try:
                    src.backup(dst)
                    dst.commit()
                finally:
                    dst.close()
            finally:
                src.close()
            # The copied DB must itself remember that the cut-over happened,
            # so a crash after this point resumes as "switched".
            dst = sqlite3.connect(new_db)
            try:
                dst.execute(
                    "INSERT INTO migration_meta(key, value) VALUES('state', 'switched') "
                    "ON CONFLICT(key) DO UPDATE SET value = excluded.value"
                )
                dst.commit()
                dst.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            finally:
                dst.close()

            # Rewrite repo metadata for the new data directory.
            with open(os.path.join(new_data_dir, REPO_FILE), "r",
                      encoding="utf-8") as fh:
                repo_meta = json.load(fh)
            repo_meta["store_id"] = new_store_id
            _atomic_write_json(os.path.join(new_data_dir, REPO_FILE), repo_meta)

            if before_symlink_swap is not None:
                before_symlink_swap()

            # Atomic repoint of the stable path.
            tmp_link = os.path.join(
                os.path.dirname(self.repo.root) or ".",
                ".link-" + uuid.uuid4().hex[:8],
            )
            os.symlink(new_data_dir, tmp_link)
            os.replace(tmp_link, self.repo.root)

            # Update the live object in place; callers may also just reopen.
            self.repo.data_dir = new_data_dir
            self.repo.store = ObjectStore.open(new_data_dir, new_store_id)

            if after_symlink_swap is not None:
                after_symlink_swap()

            return {
                "switched": True,
                "new_data_dir": new_data_dir,
                "final_wave": wave,
                "payload_bytes_moved_during_switch": 0,
            }

    def _ensure_symlink_at(self, new_data_dir: str) -> None:
        """Repoint the stable symlink at ``new_data_dir`` if it does not yet.

        A previous attempt may have marked the new-disk database as
        ``switched`` and then died before the atomic symlink swap.  This
        finishes that last, payload-free step without re-copying anything.
        """
        target = os.path.realpath(new_data_dir)
        if os.path.realpath(self.repo.root) == target:
            return
        tmp_link = os.path.join(
            os.path.dirname(self.repo.root) or ".",
            ".link-" + uuid.uuid4().hex[:8],
        )
        os.symlink(new_data_dir, tmp_link)
        os.replace(tmp_link, self.repo.root)
        if os.path.realpath(self.repo.data_dir) != target:
            self.repo.data_dir = target
            with open(os.path.join(target, REPO_FILE), "r",
                      encoding="utf-8") as fh:
                repo_meta = json.load(fh)
            self.repo.store = ObjectStore.open(target, repo_meta["store_id"])

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _meta(conn) -> dict:
        rows = conn.execute("SELECT key, value FROM migration_meta").fetchall()
        return {r["key"]: r["value"] for r in rows} if rows else {}


def _object_file(store_root: str, digest_hex: str) -> str:
    return os.path.join(store_root, "objects", digest_hex[:2], digest_hex[2:])
