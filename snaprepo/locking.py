"""Process-level repository locks built on POSIX advisory fcntl locks.

Two modes are used:

* **shared lock** -- taken by saves and restores.  Many of them may run at
  the same time.  Every restore keeps the shared lock for its whole
  duration, so the garbage collector cannot remove payload it is reading.
* **exclusive lock** -- taken by GC, migration switch and destructive
  repairs.  It waits for every save/restore to finish.

Cut-over handover
-----------------
The stable ``root`` path is a symlink whose target changes when a disk
migration switches volume.  A process that opened the repository before a
switch may therefore sit blocked on the *old* lock file while the switch
completes.  :func:`repo_operation_lock` re-resolves the symlink once the
lock is held: if the authoritative directory moved while the process
waited, the stale lock is dropped and the lock retried on the new
directory, so no operation ever commits against an abandoned disk.
"""

from __future__ import annotations

import fcntl
import os
from contextlib import contextmanager

from .errors import LockError


class RepoLock:
    def __init__(self, repo_dir: str):
        os.makedirs(os.path.join(repo_dir, "locks"), exist_ok=True)
        self._path = os.path.join(repo_dir, "locks", "repo.lock")
        self._fh = None

    def acquire_shared(self) -> None:
        fh = open(self._path, "a+")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_SH)
        except OSError as exc:
            fh.close()
            raise LockError(f"cannot acquire shared lock: {exc}") from exc
        self._fh = fh

    def acquire_exclusive(self) -> None:
        fh = open(self._path, "a+")
        try:
            fcntl.flock(fh.fileno(), fcntl.LOCK_EX)
        except OSError as exc:
            fh.close()
            raise LockError(f"cannot acquire exclusive lock: {exc}") from exc
        self._fh = fh

    def release(self) -> None:
        if self._fh is not None:
            try:
                fcntl.flock(self._fh.fileno(), fcntl.LOCK_UN)
            finally:
                self._fh.close()
                self._fh = None


@contextmanager
def repo_operation_lock(repo, exclusive: bool):
    """Lock a repository while following a cut-over symlink.

    ``repo`` is a live :class:`~snaprepo.repository.SnapshotRepository`
    whose ``root`` (the stable, symlinked path) always names the
    repository even though ``data_dir`` may change underneath it.

    The lock is taken on whatever data directory the symlink currently
    points at.  Because the migration switch only repoints the symlink
    while holding the exclusive lock of the old directory, matching the
    post-acquisition symlink target against the directory whose lock is
    held guarantees no switch completed during the wait.  If one did, the
    handle is rebound to the new authoritative directory and the lock is
    taken again there; a request that was queued on the old lock can
    therefore never commit to the abandoned disk.
    """
    attempts = 0
    while True:
        attempts += 1
        repo.rebind_if_taken_over()
        lock = RepoLock(repo.data_dir)
        if exclusive:
            lock.acquire_exclusive()
        else:
            lock.acquire_shared()
        try:
            current = os.path.realpath(repo.root)
            if current == os.path.realpath(repo.data_dir):
                yield
                return
            # The symlink moved while blocked: this lock guards a disk
            # that is no longer authoritative.  Drop it and retry.
        finally:
            lock.release()
        if attempts > 16:  # pathological repeated switches; keep a hard bound
            raise LockError("repository changed repeatedly while acquiring lock")
