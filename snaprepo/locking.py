"""Process-level repository locks built on POSIX advisory fcntl locks.

Two independent locks are used:

* **repo.lock** -- a shared lock taken by saves, deletes and migration
  copy waves.  Many of them may run at the same time.  Restores only hold
  it briefly while registering their session; afterwards their payload is
  protected by per-session restore pins (see ``repository.restore``), so
  other operations -- including GC -- keep running while payload is being
  read.
* **gc.lock** -- an exclusive lock taken by GC and the migration cut-over.
  Saves also take it in shared mode, so a GC can never sweep an object
  that a concurrent save has just made durable but not yet referenced from
  the database.  Restores do not take it: their pins are what keep their
  payload live.
"""

from __future__ import annotations

import fcntl
import os
from contextlib import contextmanager

from .errors import LockError


class RepoLock:
    def __init__(self, repo_dir: str, name: str = "repo.lock"):
        os.makedirs(os.path.join(repo_dir, "locks"), exist_ok=True)
        self._path = os.path.join(repo_dir, "locks", name)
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
    lock = RepoLock(repo_dir, "repo.lock")
    lock.acquire_shared()
    try:
        yield
    finally:
        lock.release()


@contextmanager
def exclusive_lock(repo_dir: str):
    """Exclusive side of repo.lock.

    Retained as a low-level primitive; the built-in operations now use
    the finer-grained :func:`gc_exclusive_lock` so restores can keep
    reading payload while GC runs.
    """
    lock = RepoLock(repo_dir, "repo.lock")
    lock.acquire_exclusive()
    try:
        yield
    finally:
        lock.release()


@contextmanager
def gc_shared_lock(repo_dir: str):
    """Shared side of gc.lock: saves coexist with each other, block GC."""
    lock = RepoLock(repo_dir, "gc.lock")
    lock.acquire_shared()
    try:
        yield
    finally:
        lock.release()


@contextmanager
def gc_exclusive_lock(repo_dir: str):
    """Exclusive side of gc.lock: GC/cut-over wait for in-flight saves."""
    lock = RepoLock(repo_dir, "gc.lock")
    lock.acquire_exclusive()
    try:
        yield
    finally:
        lock.release()
