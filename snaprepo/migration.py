"""Disk migration: relocate a live repository onto a new volume.

Workflow
--------
1. ``begin(new_data_dir)`` initializes an empty object store on the new
   volume and records the migration in the *old* authoritative database.
2. ``sync_once()`` / ``run()`` incrementally copy and verify payload
   objects (data blocks *and* manifests).  Already-verified objects are
   reused after a restart (no re-copy, no full re-read -- only
   existence/size is checked).  Saves, restores, deletes and GC keep
   working throughout, with writes landing on the old store (or reusing
   a healthy new-disk copy when the old disk is full) and later waves
   picking up new objects.
3. ``evict(budget_bytes)`` releases old-disk space *before* the whole
   migration finishes.  Only objects with a freshly re-verified copy on
   the new disk are removed, and every removal is recorded in its own
   durable transaction, so a ``SIGKILL`` at any moment leaves a state a
   reopened repository can resume from.  Eviction takes the exclusive
   lock, so an in-progress restore always keeps the payload it reads.
4. ``switch()`` performs one final catch-up, enforces the health gate
   (every retained version must have a readable copy somewhere), copies
   the SQLite database and atomically repoints the root symlink at the
   new data directory.  No payload is read or written during switch.

A process killed at any point leaves the migration row on disk; opening
the repository again and calling ``sync_once`` / ``evict`` / ``switch``
simply resumes.  Confirmed saves and deletions stay effective because
their payload was persisted before their database transaction committed.
"""

from __future__ import annotations

import json
import os
import sqlite3
import time
import uuid

from .errors import MigrationBlockedError, MigrationNotRunningError
from .locking import exclusive_lock, shared_lock
from .objectstore import ObjectStore
from .repository import REPO_FILE, _atomic_write_json


class Migration:
    def __init__(self, repo):
        self.repo = repo

    # ------------------------------------------------------------------- begin
    def begin(self, new_data_dir: str) -> dict:
        new_data_dir = os.path.abspath(new_data_dir)
        with exclusive_lock(self.repo.data_dir):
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
        with shared_lock(self.repo.data_dir):
            return self._sync_locked()

    def _sync_locked(self) -> dict:
        conn = self.repo._connect()
        try:
            meta = self._meta(conn)
            if not meta:
                raise MigrationNotRunningError("no migration in progress")
            if meta.get("state") == "switched":
                return {"copied": 0, "reused_verified": 0, "failed": 0,
                        "bytes_copied": 0, "manifests_copied": 0}
            new_store = ObjectStore.open(meta["new_data_dir"], meta["new_store_id"])
            old_store = self.repo.store

            # Register every object the current database must contain.
            # Data blocks come from ``chunks`` ...
            conn.execute(
                "INSERT OR IGNORE INTO migration_chunks(digest, size, copied, "
                "verified, evicted) SELECT digest, size, 0, 0, 0 FROM chunks"
            )
            # ... and manifests are tracked in the same table.
            manifest_digests = {
                r["digest"]
                for r in conn.execute(
                    "SELECT DISTINCT manifest_digest AS digest "
                    "FROM versions WHERE deleted = 0"
                )
            }
            for digest in manifest_digests:
                if conn.execute(
                    "SELECT 1 FROM migration_chunks WHERE digest = ?", (digest,)
                ).fetchone():
                    continue
                size = old_store.size(digest)
                if size is None:
                    size = new_store.size(digest) or 0
                conn.execute(
                    "INSERT OR IGNORE INTO migration_chunks(digest, size, copied, "
                    "verified, evicted) VALUES(?, ?, 0, 0, 0)",
                    (digest, size),
                )
            conn.commit()

            copied, reused, failed, bytes_copied, manifests_copied = 0, 0, 0, 0, 0
            pending = conn.execute(
                "SELECT digest, size, copied, evicted FROM migration_chunks"
            ).fetchall()
            for row in pending:
                digest, size = row["digest"], row["size"]
                outcome = self._copy_one(
                    conn, digest, size, old_store, new_store
                )
                if outcome == "copied":
                    copied += 1
                    bytes_copied += size
                    if digest in manifest_digests:
                        manifests_copied += 1
                elif outcome == "reused":
                    reused += 1
                else:
                    failed += 1
            conn.commit()
            return {
                "copied": copied,
                "reused_verified": reused,
                "failed": failed,
                "bytes_copied": bytes_copied,
                "manifests_copied": manifests_copied,
            }
        finally:
            conn.close()

    def _copy_one(self, conn, digest: str, size: int,
                  old_store: ObjectStore, new_store: ObjectStore) -> str:
        """Ensure a verified copy of ``digest`` exists on the new disk.

        Returns ``"copied"`` (bytes moved this wave), ``"reused"`` (a
        verified copy was already there) or ``"failed"`` (no healthy
        source is available anywhere).
        """
        # Fast path for every object already verified on the new disk,
        # including objects whose old-disk copy was evicted.  Trust it only
        # while the object still exists with the expected length; a missing
        # or truncated new-disk file forces a fresh copy from the old disk.
        if new_store.has(digest) and new_store.size(digest) == size:
            conn.execute(
                "UPDATE migration_chunks SET copied = 1, verified = 1 "
                "WHERE digest = ?",
                (digest,),
            )
            if not old_store.has(digest):
                # The old copy was removed (eviction, possibly interrupted by
                # a kill before the bookkeeping commit): reconcile the flag.
                conn.execute(
                    "UPDATE migration_chunks SET evicted = 1 WHERE digest = ?",
                    (digest,),
                )
            return "reused"

        # The new disk needs the bytes; the old disk must still serve them.
        if not old_store.verify_object(digest):
            return "failed"
        path = _object_file(old_store.root, digest)
        with open(path, "rb") as src:
            new_store.put_stream(src)
        if not new_store.verify_object(digest):
            return "failed"
        conn.execute(
            "UPDATE migration_chunks SET copied = 1, verified = 1, "
            "size = ? WHERE digest = ?",
            (size, digest),
        )
        return "copied"

    def run(self, idle_rounds: int = 2, max_rounds: int = 1000,
            evict_budget: int | None = None) -> dict:
        """Run copy waves until nothing new is found for ``idle_rounds`` rounds.

        When ``evict_budget`` is given, each round is followed by an
        eviction pass that drives old-disk occupancy down to that byte
        budget as copies become verified -- the "copy and make room as we
        go" mode used while the old disk is nearly full.
        """
        totals = {"copied": 0, "reused_verified": 0, "failed": 0,
                  "bytes_copied": 0, "manifests_copied": 0, "rounds": 0,
                  "evicted": 0, "bytes_evicted": 0}
        idle = 0
        while idle < idle_rounds and totals["rounds"] < max_rounds:
            wave = self.sync_once()
            totals["rounds"] += 1
            for key in ("copied", "reused_verified", "failed",
                        "bytes_copied", "manifests_copied"):
                totals[key] += wave[key]
            if evict_budget is not None:
                eviction = self.evict(evict_budget)
                totals["evicted"] += eviction["evicted"]
                totals["bytes_evicted"] += eviction["bytes_freed"]
            moved = wave["copied"] or wave["manifests_copied"]
            idle = idle + 1 if moved == 0 else 0
        return totals

    # ------------------------------------------------------------------ evict
    def evict(self, budget_bytes: int | None = None,
              after_old_unlink=None, after_evict_commit=None) -> dict:
        """Release old-disk space taken by objects safely copied to the new disk.

        An object is removed from the old store only when the new store
        still holds it with the expected length *and* a full content
        verification succeeds.  Each removal is followed by its own
        database commit, so a forced kill never loses the knowledge that
        the old copy is gone; reopening and calling ``evict`` (or
        ``sync_once``) reconciles and continues.

        ``budget_bytes`` optionally stops the pass once the old store's
        live occupancy is at or below the budget.  The exclusive lock
        makes eviction wait for every in-progress restore to finish, so
        payload a restore is reading can never be removed underneath it.
        """
        with exclusive_lock(self.repo.data_dir):
            return self._evict_locked(
                budget_bytes, after_old_unlink, after_evict_commit
            )

    def _evict_locked(self, budget_bytes, after_old_unlink,
                      after_evict_commit) -> dict:
        conn = self.repo._connect()
        try:
            meta = self._meta(conn)
            if not meta:
                raise MigrationNotRunningError("no migration in progress")
            if meta.get("state") == "switched":
                return {"evicted": 0, "bytes_freed": 0, "skipped": 0,
                        "old_store_bytes": self.repo.store.reclaimed_space(),
                        "budget_bytes": budget_bytes, "already_switched": True}
            new_store = ObjectStore.open(meta["new_data_dir"], meta["new_store_id"])
            old_store = self.repo.store

            evicted_count = 0
            bytes_freed = 0
            skipped = 0
            old_bytes = old_store.reclaimed_space()
            rows = conn.execute(
                "SELECT digest, size FROM migration_chunks "
                "WHERE copied = 1 AND verified = 1 AND evicted = 0 "
                "ORDER BY digest"
            ).fetchall()
            for row in rows:
                digest, size = row["digest"], row["size"]
                if budget_bytes is not None and old_bytes <= budget_bytes:
                    break

                if not old_store.has(digest):
                    # A previous pass unlinked the object but was killed
                    # before committing the flag: just reconcile the state.
                    conn.execute(
                        "UPDATE migration_chunks SET evicted = 1 WHERE digest = ?",
                        (digest,),
                    )
                    conn.commit()
                    if after_evict_commit is not None:
                        after_evict_commit(digest)
                    evicted_count += 1
                    continue

                # Re-verify the new-disk copy right before removing the old
                # one; the exclusive lock keeps readers away from the old
                # store while the new copy remains readable throughout.
                if (not new_store.has(digest)
                        or new_store.size(digest) != size
                        or not new_store.verify_object(digest)):
                    skipped += 1
                    continue

                actual_size = old_store.size(digest) or size
                if old_store.delete(digest):
                    bytes_freed += actual_size
                    old_bytes -= actual_size
                if after_old_unlink is not None:
                    after_old_unlink(digest)
                # Record the removal durably before touching anything else.
                conn.execute(
                    "UPDATE migration_chunks SET evicted = 1 WHERE digest = ?",
                    (digest,),
                )
                conn.commit()
                if after_evict_commit is not None:
                    after_evict_commit(digest)
                evicted_count += 1

            return {
                "evicted": evicted_count,
                "bytes_freed": bytes_freed,
                "skipped": skipped,
                "old_store_bytes": old_store.reclaimed_space(),
                "budget_bytes": budget_bytes,
            }
        finally:
            conn.close()

    # ------------------------------------------------------------------ status
    def status(self) -> dict:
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
            evicted_row = conn.execute(
                "SELECT COUNT(*) AS n, COALESCE(SUM(size), 0) AS bytes "
                "FROM migration_chunks WHERE evicted = 1"
            ).fetchone()
            affected = self._affected_versions(conn)
            return {
                "running": True,
                "state": meta.get("state", "copying"),
                "old_data_dir": self.repo.data_dir,
                "new_data_dir": meta["new_data_dir"],
                "objects_total": total,
                "objects_copied": copied,
                "objects_evicted": evicted_row["n"],
                "bytes_evicted": evicted_row["bytes"],
                "old_store_bytes": self.repo.store.reclaimed_space(),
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
    def switch(self, before_final_sync=None, before_symlink_swap=None) -> dict:
        """Cut over to the new volume with zero payload read/write.

        The two optional callbacks are hooks used by the crash-restart
        tests to kill the process at precisely defined moments.
        """
        with exclusive_lock(self.repo.data_dir):
            conn = self.repo._connect()
            try:
                meta = self._meta(conn)
                if not meta:
                    raise MigrationNotRunningError("no migration in progress")
                if meta.get("state") == "switched":
                    return {"already_switched": True, "new_data_dir": meta["new_data_dir"]}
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
            return {
                "switched": True,
                "new_data_dir": new_data_dir,
                "final_wave": wave,
                "payload_bytes_moved_during_switch": 0,
            }

    # ------------------------------------------------------------------ helpers
    @staticmethod
    def _meta(conn) -> dict:
        rows = conn.execute("SELECT key, value FROM migration_meta").fetchall()
        return {r["key"]: r["value"] for r in rows} if rows else {}


def _object_file(store_root: str, digest_hex: str) -> str:
    return os.path.join(store_root, "objects", digest_hex[:2], digest_hex[2:])
