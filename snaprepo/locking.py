"""Process-level repository locks built on POSIX advisory fcntl locks.

Two modes are used:

* **shared lock** -- taken by saves and restores.  Many of them may run at
  the same time.  Every restore keeps the shared lock for its whole
  duration, so the garbage collector cannot remove payload it is reading.
* **exclusive lock** -- taken by GC, migration switch and destructive
  repairs.  It waits for every save/restore to finish.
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
def shared_lock(repo_dir: str):
    lock = RepoLock(repo_dir)
    lock.acquire_shared()
    try:
        yield
    finally:
        lock.release()


@contextmanager
def exclusive_lock(repo_dir: str):
    lock = RepoLock(repo_dir)
    lock.acquire_exclusive()
    try:
        yield
    finally:
        lock.release()
