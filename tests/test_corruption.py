"""Corruption handling: verified restores, untouched targets, fsck."""

import os
import unittest

from snaprepo.errors import CorruptionError
from tests.helpers import (
    TempArea,
    corrupt_object,
    list_object_digests,
    make_repo,
    make_tree,
    object_file,
    one_chunk_digest,
    trees_equal,
)


class TestCorruption(unittest.TestCase):
    def setUp(self):
        self.area = TempArea()
        self.repo = make_repo(self.area, "repo", data_dir="disk1")
        self.src = self.area.sub("src")
        make_tree(self.src, {
            "good.txt": b"unchanged content",
            "docs/a.md": b"# title\n" * 5000,
            "docs/b.md": b"# other\n" * 5000,
        })
        self.version = self.repo.save(self.src, label="v1")["id"]

    def tearDown(self):
        self.area.cleanup()

    def test_corrupt_chunk_is_reported_and_target_untouched(self):
        digest = one_chunk_digest(self.repo, self.version)
        target = self.area.sub("restore-target")
        sentinel = os.path.join(target, "preexisting.txt")
        with open(sentinel, "wb") as fh:
            fh.write(b"do not touch me")
        pre_stat = os.stat(sentinel)

        corrupt_object(self.repo.data_dir, digest)

        with self.assertRaises(CorruptionError) as ctx:
            self.repo.restore(self.version, target)
        # The error names the affected file(s).
        self.assertTrue(ctx.exception.affected)
        self.assertTrue(any("docs" in name for name in ctx.exception.affected))

        # Target directory and its contents are completely untouched.
        self.assertTrue(os.path.exists(sentinel))
        self.assertEqual(os.stat(sentinel).st_mtime_ns, pre_stat.st_mtime_ns)
        with open(sentinel, "rb") as fh:
            self.assertEqual(fh.read(), b"do not touch me")
        # No staging leftovers.
        leftovers = [n for n in os.listdir(os.path.dirname(target))
                     if n.startswith(".snaprepo-staging-")]
        self.assertEqual(leftovers, [])

        # Healthy versions still restore (only one version here, but a
        # freshly saved healthy version must work after the damage).
        src2 = self.area.sub("src2")
        make_tree(src2, {"fresh.txt": b"brand new healthy bytes" * 100})
        v2 = self.repo.save(src2)["id"]
        out = self.area.sub("healthy-out")
        self.repo.restore(v2, out)
        self.assertTrue(trees_equal(src2, out))

    def test_fsck_reports_damaged_versions(self):
        digest = one_chunk_digest(self.repo, self.version)
        corrupt_object(self.repo.data_dir, digest)
        report = self.repo.fsck()
        self.assertFalse(report["ok"])
        self.assertIn(self.version, report["damaged_versions"])
        self.assertTrue(report["issues"])

    def test_gc_does_not_delete_referenced_payload(self):
        before = list_object_digests(self.repo.data_dir)
        self.repo.gc()
        after = list_object_digests(self.repo.data_dir)
        self.assertEqual(before, after)

    def test_manifest_corruption_blocks_restore_safely(self):
        conn = self.repo._connect()
        try:
            row = conn.execute(
                "SELECT manifest_digest FROM versions WHERE id = ?",
                (self.version,),
            ).fetchone()
        finally:
            conn.close()
        target = self.area.sub("manifest-target")
        with open(os.path.join(target, "sentinel.txt"), "wb") as fh:
            fh.write(b"keep")
        corrupt_object(self.repo.data_dir, row["manifest_digest"])
        with self.assertRaises(CorruptionError):
            self.repo.restore(self.version, target)
        # Target untouched: pre-existing content remains, nothing restored.
        self.assertEqual(os.listdir(target), ["sentinel.txt"])

    def test_repair_by_replacing_object_restores_health(self):
        digest = one_chunk_digest(self.repo, self.version)
        path = object_file(self.repo.data_dir, digest)
        with open(path, "rb") as fh:
            original = fh.read()
        corrupt_object(self.repo.data_dir, digest)
        self.assertFalse(self.repo.fsck()["ok"])
        # Repair: rewrite the exact original bytes.
        with open(path, "wb") as fh:
            fh.write(original)
        report = self.repo.fsck()
        self.assertTrue(report["ok"])
        out = self.area.sub("repaired-out")
        self.repo.restore(self.version, out)
        self.assertTrue(trees_equal(self.src, out))

    def test_missing_object_detected(self):
        digest = one_chunk_digest(self.repo, self.version)
        os.unlink(object_file(self.repo.data_dir, digest))
        report = self.repo.fsck()
        self.assertFalse(report["ok"])
        with self.assertRaises(CorruptionError):
            self.repo.restore(self.version, self.area.sub("gone"))


if __name__ == "__main__":
    unittest.main(verbosity=2)
