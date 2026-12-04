"""Shared helpers for the snaprepo test suite.

Tests are pure-stdlib and never need a running service.  Everything lives
in per-test temporary directories under the system temp dir.
"""

import hashlib
import os
import shutil
import subprocess
import sys
import tempfile

PROJECT_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WRAPPER = os.path.join(PROJECT_ROOT, "bin", "snaprepo")
WORKER = os.path.join(PROJECT_ROOT, "tests", "worker.py")

sys.path.insert(0, PROJECT_ROOT)

from snaprepo import create, open_repo  # noqa: E402
from snaprepo.objectstore import CHUNK_SIZE  # noqa: E402


class TempArea:
    """A fresh scratch directory, removed on teardown."""

    def __init__(self):
        self.path = tempfile.mkdtemp(prefix="snaprepo-test-")

    def sub(self, name):
        path = os.path.join(self.path, name)
        os.makedirs(path, exist_ok=True)
        return path

    def cleanup(self):
        shutil.rmtree(self.path, ignore_errors=True)


def make_repo(area, name="repo", data_dir=None):
    root = os.path.join(area.path, name)
    if data_dir is not None:
        data_dir = os.path.join(area.path, data_dir)
    return create(root, data_dir=data_dir)


def make_tree(base, spec):
    """Build a directory tree from a simple spec.

    spec: {"file.txt": b"bytes", "sub/other": b"...", "link": ("symlink", "target")}
    """
    os.makedirs(base, exist_ok=True)
    for rel, payload in spec.items():
        path = os.path.join(base, rel)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        if isinstance(payload, tuple) and payload and payload[0] == "symlink":
            os.symlink(payload[1], path)
        else:
            with open(path, "wb") as fh:
                fh.write(payload)
    return base


def trees_equal(a, b):
    """Compare two directory trees including file bytes, modes and symlinks."""
    def entries(root):
        out = {}
        for dirpath, dirnames, filenames in os.walk(root):
            for name in dirnames + filenames:
                p = os.path.join(dirpath, name)
                rel = os.path.relpath(p, root)
                if os.path.islink(p):
                    out[rel] = ("link", os.readlink(p))
                elif os.path.isdir(p):
                    out[rel] = ("dir", os.stat(p).st_mode & 0o777)
                else:
                    with open(p, "rb") as fh:
                        out[rel] = ("file", fh.read(),
                                    os.stat(p).st_mode & 0o777)
        return out

    return entries(a) == entries(b)


def object_file(store_root, digest):
    return os.path.join(store_root, "objects", digest[:2], digest[2:])


def corrupt_object(store_root, digest):
    """Flip a byte in a stored object to simulate bit rot."""
    path = object_file(store_root, digest)
    with open(path, "r+b") as fh:
        fh.seek(0)
        first = fh.read(1)
        fh.seek(0)
        fh.write(bytes([first[0] ^ 0xFF]))
    return path


def list_object_digests(store_root):
    store = open_repo  # alias just to keep imports tidy; unused
    del store
    result = []
    obj_dir = os.path.join(store_root, "objects")
    for shard in os.listdir(obj_dir):
        sd = os.path.join(obj_dir, shard)
        if not os.path.isdir(sd):
            continue
        for rest in os.listdir(sd):
            if not rest.startswith(".tmp-"):
                result.append(shard + rest)
    return set(result)


def reset_counters(repo):
    repo.store.bytes_read = 0
    repo.store.bytes_written = 0
    cached = getattr(repo, "_new_store_cache", None)
    if cached is not None:
        cached.bytes_read = 0
        cached.bytes_written = 0


def run_worker(*args, env=None):
    """Run the crash/concurrency worker in an isolated subprocess."""
    cmd = [sys.executable, "-I", WORKER, *args]
    return subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=60)


def sha256_bytes(data):
    return hashlib.sha256(data).hexdigest()


def one_chunk_digest(repo, version_id):
    """Return any chunk digest referenced by a version."""
    conn = repo._connect()
    try:
        row = conn.execute(
            "SELECT digest FROM version_chunks WHERE version_id = ? LIMIT 1",
            (version_id,),
        ).fetchone()
        return row["digest"] if row else None
    finally:
        conn.close()


def make_random_file(path, size, seed=1):
    import random
    rng = random.Random(seed)
    with open(path, "wb") as fh:
        remaining = size
        while remaining:
            block = bytes(rng.randrange(256) for _ in range(min(1 << 16, remaining)))
            fh.write(block)
            remaining -= len(block)
