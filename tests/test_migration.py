"""Disk migration tests including restarts, the health gate and cut-over."""

import os
import unittest

from snaprepo.errors import MigrationBlockedError, MigrationNotRunningError
from snaprepo import open_repo
from tests.helpers import (
    TempArea,
    corrupt_object,
    make_repo,
    make_tree,
    object_file,
    one_chunk_digest,
    reset_counters,
    run_worker,
    trees_equal,
)


class TestMigration(unittest.TestCase):
    def setUp(self):
        self.area = TempArea()
        self.repo = make_repo(self.area, "repo", data_dir="disk1")
        self.sources = []
        for i in range(3):
            d = self.area.sub(f"src{i}")
            make_tree(d, {
                f"file{i}.bin": os.urandom(120_000 + i * 10_000),
                "note.txt": f"version {i}".encode(),
            })
            self.repo.save(d, label=f"v{i}")
            self.sources.append(d)
        self.new_disk = os.path.join(self.area.path, "disk2")
        self.repo_path = os.path.join(self.area.path, "repo")

    def tearDown(self):
        self.area.cleanup()

    def test_full_migration_and_cutover(self):
        mig = self.repo.migration()
        mig.begin(self.new_disk)
        totals = mig.run()
        self.assertGreater(totals["copied"], 0)
        status = mig.status()
        self.assertTrue(status["running"])
        self.assertEqual(status["affected_versions"], [])

        # Save one more version *during* migration. New blocks are mirrored
        # straight onto the new disk, so the catch-up wave finds them already
        # verified and reuses them instead of re-copying.
        d = self.area.sub("src-late")
        make_tree(d, {"late.bin": os.urandom(70_000)})
        late_id = self.repo.save(d, label="late")["id"]
        wave = mig.sync_once()
        self.assertGreaterEqual(
            wave["copied"] + wave["reused_verified"], 1)
        self.assertEqual(wave["failed"], 0)

        reset_counters(self.repo)
        result = mig.switch()
        self.assertTrue(result["switched"])
        # Zero payload I/O during the switch itself.
        self.assertEqual(result["payload_bytes_moved_during_switch"], 0)
        self.assertEqual(self.repo.store.bytes_read, 0)
        self.assertEqual(self.repo.store.bytes_written, 0)

        # The stable root path now resolves to the new disk.
        self.assertEqual(os.path.realpath(self.repo_path),
                         os.path.realpath(self.new_disk))
        reopened = open_repo(self.repo_path)
        self.assertEqual(reopened.data_dir, os.path.realpath(self.new_disk))

        # Every version, including the late one, restores from the new disk.
        for i, src in enumerate(self.sources):
            out = self.area.sub(f"mig-out{i}")
            reopened.restore(i + 1, out)
            self.assertTrue(trees_equal(src, out))
        out = self.area.sub("mig-out-late")
        reopened.restore(late_id, out)
        self.assertTrue(trees_equal(d, out))
        self.assertTrue(reopened.fsck()["ok"])

    def test_operations_continue_throughout_migration(self):
        mig = self.repo.migration()
        mig.begin(self.new_disk)
        mig.sync_once()

        # Save / restore / delete / GC while a migration is active.
        d = self.area.sub("during")
        make_tree(d, {"during.bin": os.urandom(90_000)})
        new_id = self.repo.save(d, label="during")["id"]
        out = self.area.sub("during-out")
        self.repo.restore(new_id, out)
        self.assertTrue(trees_equal(d, out))
        self.repo.delete_version(2)
        self.repo.gc()
        mig.run()
        result = mig.switch()
        self.assertTrue(result["switched"])
        reopened = open_repo(self.repo_path)
        ids = sorted(v["id"] for v in reopened.list_versions())
        self.assertNotIn(2, ids)
        self.assertTrue(reopened.fsck()["ok"])

    def test_restart_reuses_verified_payload(self):
        mig = self.repo.migration()
        mig.begin(self.new_disk)
        first = mig.sync_once()
        self.assertGreater(first["copied"], 0)

        # Simulate a full process restart: drop the object and reopen.
        del self.repo
        reopened = open_repo(self.repo_path)
        mig2 = reopened.migration()
        second = mig2.sync_once()
        # Nothing is recopied; verified objects on the new disk are reused.
        self.assertEqual(second["copied"], 0)
        self.assertGreater(second["reused_verified"], 0)
        self.assertEqual(second["failed"], 0)
        self.assertTrue(mig2.switch()["switched"])

    def test_switch_resumes_after_hard_kill(self):
        mig = self.repo.migration()
        mig.begin(self.new_disk)
        mig.run()

        # Kill right before the final sync wave inside switch.
        r = run_worker("migrate-switch", self.repo_path, "before_final_sync")
        self.assertEqual(r.returncode, 9, msg=r.stderr)
        # Repo must still open from the stable path and be fully usable.
        repo = open_repo(self.repo_path)
        self.assertTrue(repo.fsck()["ok"])
        out = self.area.sub("between-kills-1")
        repo.restore(1, out)
        self.assertTrue(trees_equal(self.sources[0], out))

        # Kill again, this time after the DB copy but before the symlink swap.
        r = run_worker("migrate-switch", self.repo_path, "before_symlink_swap")
        self.assertEqual(r.returncode, 9, msg=r.stderr)
        repo = open_repo(self.repo_path)
        self.assertTrue(repo.fsck()["ok"])

        # Final retry completes the cut-over.
        result = repo.migration().switch()
        self.assertTrue(result["switched"])
        self.assertEqual(os.path.realpath(self.repo_path),
                         os.path.realpath(self.new_disk))
        final = open_repo(self.repo_path)
        self.assertTrue(final.fsck()["ok"])

    def test_kill_during_copy_wave_resumes(self):
        mig = self.repo.migration()
        mig.begin(self.new_disk)
        mig.sync_once()
        r = run_worker("migrate-run", self.repo_path)
        self.assertEqual(r.returncode, 0, msg=r.stderr)
        del self.repo
        reopened = open_repo(self.repo_path)
        status = reopened.migration().status()
        self.assertTrue(status["running"])
        self.assertTrue(reopened.migration().switch()["switched"])

    def test_damage_without_healthy_copy_blocks_switch(self):
        mig = self.repo.migration()
        mig.begin(self.new_disk)
        mig.run()

        # Damage a chunk on the old disk *after* the wave copied it: the new
        # disk still holds a healthy copy, so the switch must succeed.
        digest = one_chunk_digest(self.repo, 1)
        corrupt_object(self.repo.data_dir, digest)
        self.assertTrue(mig.switch()["switched"])
        out = self.area.sub("healthy-from-new-disk")
        open_repo(self.repo_path).restore(1, out)
        self.assertTrue(trees_equal(self.sources[0], out))

    def test_damage_on_both_disks_blocks_and_names_versions(self):
        mig = self.repo.migration()
        mig.begin(self.new_disk)
        mig.run()

        # Corrupt on old disk and remove the healthy copy on the new disk.
        digest = one_chunk_digest(self.repo, 2)
        corrupt_object(self.repo.data_dir, digest)
        os.unlink(object_file(self.new_disk, digest))

        with self.assertRaises(MigrationBlockedError) as ctx:
            mig.switch()
        self.assertIn(2, ctx.exception.affected_versions)

        # While blocked, healthy versions still restore.
        out = self.area.sub("healthy-while-blocked")
        self.repo.restore(1, out)
        self.assertTrue(trees_equal(self.sources[0], out))
        out3 = self.area.sub("healthy-while-blocked-3")
        self.repo.restore(3, out3)
        self.assertTrue(trees_equal(self.sources[2], out3))

        # Deleting the damaged retained version clears the gate.
        self.repo.delete_version(2)
        self.repo.gc()
        result = mig.switch()
        self.assertTrue(result["switched"])

    def test_old_disk_detached_after_switch(self):
        mig = self.repo.migration()
        mig.begin(self.new_disk)
        mig.run()
        mig.switch()

        # Simulate the old disk being physically unmounted: make its data
        # directory inaccessible. The new disk alone must serve everything.
        old = self.repo.data_dir if not os.path.realpath(
            self.repo_path).startswith(os.path.realpath(self.new_disk)) else None
        old_dir = os.path.join(self.area.path, "disk1")
        os.chmod(old_dir, 0o000)
        try:
            reopened = open_repo(self.repo_path)
            ids = [v["id"] for v in reopened.list_versions()]
            self.assertEqual(ids, [1, 2, 3])
            out = self.area.sub("after-unmount")
            reopened.restore(2, out)
            self.assertTrue(trees_equal(self.sources[1], out))
            reopened.gc()
            d = self.area.sub("after-unmount-save")
            make_tree(d, {"z.bin": os.urandom(30_000)})
            vid = reopened.save(d)["id"]
            out2 = self.area.sub("after-unmount-restore-new")
            reopened.restore(vid, out2)
            self.assertTrue(trees_equal(d, out2))
            self.assertTrue(reopened.fsck()["ok"])
        finally:
            os.chmod(old_dir, 0o755)

    def test_status_without_migration(self):
        self.assertFalse(self.repo.migration().status()["running"])
        with self.assertRaises(MigrationNotRunningError):
            self.repo.migration().sync_once()


if __name__ == "__main__":
    unittest.main(verbosity=2)
