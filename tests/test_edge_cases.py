"""Additional edge cases for restore fallbacks and write-time failures."""

import os
import unittest

from snaprepo.errors import CorruptionError
from snaprepo import open_repo
from tests.helpers import (
    TempArea,
    corrupt_object,
    make_repo,
    make_tree,
    one_chunk_digest,
    trees_equal,
)


class TestEdgeCases(unittest.TestCase):
    def setUp(self):
        self.area = TempArea()
        self.repo = make_repo(self.area, "repo", data_dir="disk1")
        self.src = self.area.sub("src")
        make_tree(self.src, {
            "alpha.txt": b"alpha content " * 1000,
            "beta.bin": os.urandom(180_000),
        })
        self.vid = self.repo.save(self.src, label="v1")["id"]
        self.new_disk = os.path.join(self.area.path, "disk2")
        self.repo_path = os.path.join(self.area.path, "repo")

    def tearDown(self):
        self.area.cleanup()

    def test_restore_falls_back_to_new_disk_healthy_copy(self):
        mig = self.repo.migration()
        mig.begin(self.new_disk)
        mig.run()

        # Damage every chunk of the version on the OLD store only.
        conn = self.repo._connect()
        try:
            digests = [r["digest"] for r in conn.execute(
                "SELECT digest FROM version_chunks WHERE version_id = ?",
                (self.vid,))]
        finally:
            conn.close()
        for digest in digests:
            corrupt_object(self.repo.data_dir, digest)

        # fsck still calls the version healthy because the new disk has it.
        report = self.repo.fsck()
        self.assertNotIn(self.vid, report["damaged_versions"])

        # Restore transparently reads the healthy copy from the new disk.
        out = self.area.sub("fallback-out")
        self.repo.restore(self.vid, out)
        self.assertTrue(trees_equal(self.src, out))

        # And the migration can still switch, since a healthy copy exists.
        self.assertTrue(mig.switch()["switched"])
        final = open_repo(self.repo_path)
        out2 = self.area.sub("post-switch-out")
        final.restore(self.vid, out2)
        self.assertTrue(trees_equal(self.src, out2))

    def test_no_healthy_copy_anywhere_blocks_restore(self):
        mig = self.repo.migration()
        mig.begin(self.new_disk)
        mig.run()
        digest = one_chunk_digest(self.repo, self.vid)
        corrupt_object(self.repo.data_dir, digest)
        # Remove the new-disk copy too: nowhere healthy to read from.
        from tests.helpers import object_file
        os.unlink(object_file(self.new_disk, digest))

        target = self.area.sub("no-copy-target")
        with open(os.path.join(target, "keep.txt"), "wb") as fh:
            fh.write(b"untouched")
        with self.assertRaises(CorruptionError) as ctx:
            self.repo.restore(self.vid, target)
        self.assertTrue(ctx.exception.affected)
        self.assertEqual(os.listdir(target), ["keep.txt"])

    def test_manifest_fallback_to_new_disk(self):
        mig = self.repo.migration()
        mig.begin(self.new_disk)
        mig.run()
        conn = self.repo._connect()
        try:
            manifest_digest = conn.execute(
                "SELECT manifest_digest FROM versions WHERE id = ?", (self.vid,)
            ).fetchone()["manifest_digest"]
        finally:
            conn.close()
        # Corrupt the manifest only on the old disk; new disk stays healthy.
        corrupt_object(self.repo.data_dir, manifest_digest)
        out = self.area.sub("manifest-fallback-out")
        self.repo.restore(self.vid, out)
        self.assertTrue(trees_equal(self.src, out))

    def test_save_after_gc_reuses_and_keeps_counts_sane(self):
        # Save identical content twice: second save must add no payload.
        self.repo.store.bytes_written = 0
        self.repo.save(self.src, label="dup")
        self.assertEqual(self.repo.store.bytes_written, 0)
        # GC on a fully referenced store frees nothing.
        report = self.repo.gc()
        self.assertEqual(report["freed_bytes"], 0)
        self.assertTrue(self.repo.fsck()["ok"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
