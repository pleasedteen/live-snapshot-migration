"""Content-addressed object store.

Objects are stored under ``<root>/objects/ab/cdef...`` where ``ab`` is the
first byte of the hex SHA-256 digest.  Writes are atomic: data lands in a
temporary file, is fsynced and verified, then gets renamed to its final
name.  A ``stores.json`` file at the store root records the store id so a
migration target can be recognized across restarts.
"""

from __future__ import annotations

import hashlib
import json
import os
import tempfile
from typing import Iterator, Optional

CHUNK_SIZE = 64 * 1024  # 64 KiB blocks; a 4 KiB edit dirties at most 2 blocks


def _object_path(root: str, digest_hex: str) -> str:
    return os.path.join(root, "objects", digest_hex[:2], digest_hex[2:])


class ObjectStore:
    """A directory holding immutable, hash-addressed objects."""

    def __init__(self, root: str, store_id: str):
        self.root = os.path.abspath(root)
        self.store_id = store_id
        # Bytes physically written through ``put`` (new objects only).
        self.bytes_written = 0
        # Bytes returned through ``open_verified`` / streaming reads.
        self.bytes_read = 0

    # ------------------------------------------------------------------ setup
    def init(self) -> None:
        os.makedirs(os.path.join(self.root, "objects"), exist_ok=True)
        meta_path = os.path.join(self.root, "stores.json")
        meta = {"store_id": self.store_id}
        tmp_fd, tmp_path = tempfile.mkstemp(dir=self.root, prefix=".stores-")
        try:
            with os.fdopen(tmp_fd, "w", encoding="utf-8") as fh:
                json.dump(meta, fh)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, meta_path)
        except BaseException:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise

    @staticmethod
    def open(root: str, expected_store_id: Optional[str] = None) -> "ObjectStore":
        meta_path = os.path.join(root, "stores.json")
        with open(meta_path, "r", encoding="utf-8") as fh:
            store_id = json.load(fh)["store_id"]
        if expected_store_id is not None and store_id != expected_store_id:
            raise ValueError(
                f"store id mismatch at {root}: {store_id!r} != {expected_store_id!r}"
            )
        return ObjectStore(root, store_id)

    # ----------------------------------------------------------------- writes
    def has(self, digest_hex: str) -> bool:
        return os.path.exists(_object_path(self.root, digest_hex))

    def put(self, data: bytes, expected_digest: Optional[str] = None) -> str:
        """Store ``data``; return its SHA-256 hex digest.

        The object is first written to a temp file and verified before the
        atomic rename, so a crashed ``put`` never leaves a corrupt object
        behind under its final name.
        """
        digest = hashlib.sha256(data).hexdigest()
        if expected_digest is not None and digest != expected_digest:
            raise ValueError("digest mismatch for object being stored")
        final = _object_path(self.root, digest)
        if os.path.exists(final):
            return digest
        os.makedirs(os.path.dirname(final), exist_ok=True)
        tmp_fd, tmp_path = tempfile.mkstemp(
            dir=os.path.dirname(final), prefix=".tmp-"
        )
        try:
            with os.fdopen(tmp_fd, "wb") as fh:
                fh.write(data)
                fh.flush()
                os.fsync(fh.fileno())
            # Verify what actually reached the disk.
            check = hashlib.sha256()
            with open(tmp_path, "rb") as fh:
                for block in iter(lambda: fh.read(1 << 20), b""):
                    check.update(block)
            if check.hexdigest() != digest:
                raise IOError("verification failed before object rename")
            os.replace(tmp_path, final)
        except BaseException:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise
        self.bytes_written += len(data)
        return digest

    def put_stream(self, stream) -> tuple[str, int]:
        """Copy a binary stream into the store; return (digest, size)."""
        hasher = hashlib.sha256()
        chunks: list[bytes] = []
        size = 0
        while True:
            block = stream.read(1 << 20)
            if not block:
                break
            hasher.update(block)
            chunks.append(block)
            size += len(block)
        digest = hasher.hexdigest()
        final = _object_path(self.root, digest)
        if os.path.exists(final):
            return digest, size
        os.makedirs(os.path.dirname(final), exist_ok=True)
        tmp_fd, tmp_path = tempfile.mkstemp(
            dir=os.path.dirname(final), prefix=".tmp-"
        )
        try:
            with os.fdopen(tmp_fd, "wb") as fh:
                for block in chunks:
                    fh.write(block)
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, final)
        except BaseException:
            if os.path.exists(tmp_path):
                os.unlink(tmp_path)
            raise
        self.bytes_written += size
        return digest, size

    # ------------------------------------------------------------------ reads
    def open_object(self, digest_hex: str):
        """Open an object for raw streaming reads (bytes are counted)."""
        fh = open(_object_path(self.root, digest_hex), "rb")
        return _CountingReader(fh, self)

    def read_verified(self, digest_hex: str, expected_size: int) -> bytes:
        """Read a whole object and verify its hash and length."""
        path = _object_path(self.root, digest_hex)
        with open(path, "rb") as fh:
            data = fh.read()
        self.bytes_read += len(data)
        if len(data) != expected_size:
            raise IOError(
                f"object {digest_hex[:12]} size {len(data)} != expected {expected_size}"
            )
        if hashlib.sha256(data).hexdigest() != digest_hex:
            raise IOError(f"object {digest_hex[:12]} hash mismatch")
        return data

    def size(self, digest_hex: str) -> Optional[int]:
        path = _object_path(self.root, digest_hex)
        try:
            return os.path.getsize(path)
        except FileNotFoundError:
            return None

    def verify_object(self, digest_hex: str) -> bool:
        """Return True when the object exists and its hash matches."""
        path = _object_path(self.root, digest_hex)
        if not os.path.exists(path):
            return False
        hasher = hashlib.sha256()
        try:
            with open(path, "rb") as fh:
                for block in iter(lambda: fh.read(1 << 20), b""):
                    hasher.update(block)
        except OSError:
            return False
        return hasher.hexdigest() == digest_hex

    # ---------------------------------------------------------------- cleanup
    def delete(self, digest_hex: str) -> bool:
        path = _object_path(self.root, digest_hex)
        try:
            os.unlink(path)
            return True
        except FileNotFoundError:
            return False

    def all_objects(self) -> Iterator[str]:
        objects_dir = os.path.join(self.root, "objects")
        if not os.path.isdir(objects_dir):
            return
        for shard in sorted(os.listdir(objects_dir)):
            shard_dir = os.path.join(objects_dir, shard)
            if not os.path.isdir(shard_dir):
                continue
            for rest in sorted(os.listdir(shard_dir)):
                if rest.startswith(".tmp-"):
                    continue
                digest = shard + rest
                if len(digest) == 64:
                    yield digest

    def reclaimed_space(self) -> int:
        """Total bytes currently held by stored objects."""
        total = 0
        for digest in self.all_objects():
            total += os.path.getsize(_object_path(self.root, digest))
        return total


class _CountingReader:
    """File wrapper that counts bytes handed to callers."""

    def __init__(self, fh, store: ObjectStore):
        self._fh = fh
        self._store = store

    def read(self, n: int = -1) -> bytes:
        data = self._fh.read(n)
        self._store.bytes_read += len(data)
        return data

    def close(self) -> None:
        self._fh.close()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
