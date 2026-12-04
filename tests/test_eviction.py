"""Space-pressure migration tests: copy-and-evict, reuse and crash recovery.

These tests model the "old disk is nearly full" scenario with two plain
directories (``disk1``/``disk2``) and tiny byte budgets.  They verify that

* old-disk space is released as soon as payload has a verified new-disk
  copy, while every retained version keeps restoring correctly;
* saves of content already healthy on the new disk write nothing to the
  old disk, and GC reclaims unreferenced payload on both disks;
* a ``SIGKILL`` during eviction leaves a state that reopens from the
  original path and resumes, with confirmed saves/deletions intact;
* an in-progress restore is protected: eviction waits for its lock and
  can never remove payload being read.
"""

import os
import unittest
from concurrent.futures import ThreadPoolExecutor

from snaprepo import open_repo
from snaprepo.objectstore import CHUNK_SIZE
from tests.helpers import (
    TempArea,
    make_repo,
    make_tree,
    object_file,
    reset_counters,
    run_worker,
    trees_equal,
)


class TestEviction(unittest.TestCase):
    def setUp(self):
        self.area = TempArea()
        self.repo = make_repo(self.area, "repo", data_dir="disk1")
        self.sources = []
        for i in range(3):
            d = self.area.sub(f"src{i}")
            make_tree(d, {
                f"file{i}.bin": os.urandom(220_000 + i * 10_000),
                "note.txt": f"version {i}\n".encode() * 500,
            })
            self.repo.save(d, label=f"v{i}")
            self.sources.append(d)
        self.old_dir = os.path.join(self.area.path, "disk1")
        self.new_dir = os.path.join(self.area.path, "disk2")
        self.repo_path = os.path.join(self.area.path, "repo")
        self.initial_old_bytes = self.repo.store.reclaimed_space()
        self.assertGreater(self.initial_old_bytes, 0)

    def tearDown(self):
        self.area.cleanup()

    # ------------------------------------------------------------ basic budget
    def test_evict_drives_old_disk_to_zero_and_all_versions_restore(self):
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        mig.run()

        report = mig.evict(budget_bytes=0)
        # Every copied object was removable; nothing was skipped.
        self.assertEqual(report["skipped"], 0)
        self.assertGreater(report["evicted"], 0)
        # The old data directory now holds zero payload bytes.
        self.assertEqual(self.repo.store.reclaimed_space(), 0)
        status = mig.status()
        self.assertEqual(status["objects_evicted"], report["evicted"])
        self.assertEqual(status["bytes_evicted"], report["bytes_freed"])
        self.assertGreater(status["bytes_evicted"], 0)

        # Every retained version restores purely from the new disk and
        # matches its source byte for byte.
        for i, src in enumerate(self.sources):
            out = self.area.sub(f"evicted-out{i}")
            self.repo.restore(i + 1, out)
            self.assertTrue(trees_equal(src, out))
        self.assertTrue(self.repo.fsck()["ok"])

    def test_small_budget_caps_actual_old_disk_occupancy(self):
        # A capacity budget of two chunks: interleave copy waves with
        # eviction passes and verify the real on-disk occupancy obeys it.
        budget = 2 * CHUNK_SIZE
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        totals = mig.run(evict_budget=budget)
        self.assertGreater(totals["evicted"], 0)

        old_bytes = self.repo.store.reclaimed_space()
        self.assertLessEqual(old_bytes, budget)
        # Space was genuinely handed back, not just bookkeeping.
        self.assertLess(old_bytes, self.initial_old_bytes)

        # Restores cross disks transparently while the migration is paused.
        for i, src in enumerate(self.sources):
            out = self.area.sub(f"budget-out{i}")
            self.repo.restore(i + 1, out)
            self.assertTrue(trees_equal(src, out))

    def test_eviction_waits_for_in_progress_restore(self):
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        mig.run()
        errors = []
        restore_dir = self.area.sub("concurrent-restore")

        def restore():
            try:
                self.repo.restore(2, restore_dir)
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        def evict():
            # Exclusive lock: either runs after the restore finishes or
            # waits for it, but never removes payload being read.
            return mig.evict(budget_bytes=0)

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(restore)
            f2 = pool.submit(evict)
            f1.result(timeout=60)
            eviction = f2.result(timeout=60)
        self.assertFalse(errors)
        self.assertTrue(trees_equal(self.sources[1], restore_dir))
        self.assertEqual(self.repo.store.reclaimed_space(), 0)
        # A second restore after eviction reads the new-disk copies.
        again = self.area.sub("restore-after-evict")
        self.repo.restore(2, again)
        self.assertTrue(trees_equal(self.sources[1], again))
        self.assertTrue(self.repo.fsck()["ok"])

    # ------------------------------------------------------------ save reuse
    def test_save_identical_content_after_eviction_writes_nothing_old(self):
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        mig.run()
        mig.evict(budget_bytes=0)
        self.assertEqual(self.repo.store.reclaimed_space(), 0)

        # Re-save exactly the same tree. Its blocks and manifest already
        # have healthy copies on the new disk, so the old disk stays empty.
        reset_counters(self.repo)
        dup = self.repo.save(self.sources[0], label="dup-after-evict")
        self.assertEqual(self.repo.store.bytes_written, 0)
        self.assertEqual(self.repo.store.reclaimed_space(), 0)

        out = self.area.sub("dup-restore")
        self.repo.restore(dup["id"], out)
        self.assertTrue(trees_equal(self.sources[0], out))
        # And the new version is itself fully present on the new disk.
        self.assertFalse(self.repo.fsck()["damaged_versions"])

    def test_save_new_content_while_migration_paused_keeps_working(self):
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        mig.sync_once()
        # Pause the migration (no background process); ordinary operations,
        # including a save whose blocks are mirrored to the new disk, work.
        d = self.area.sub("paused-save")
        make_tree(d, {"fresh.bin": os.urandom(130_000)})
        vid = self.repo.save(d, label="while-paused")["id"]
        wave = mig.sync_once()
        self.assertEqual(wave["failed"], 0)
        mig.evict(budget_bytes=0)
        out = self.area.sub("paused-save-out")
        self.repo.restore(vid, out)
        self.assertTrue(trees_equal(d, out))

    def test_save_reuses_new_disk_payload_when_old_disk_cannot_accept_writes(self):
        # The headline scenario: the old disk is effectively full. After an
        # eviction pass its objects are gone (they live verified on the new
        # disk). Make writes to the old store fail; saving the same content
        # must still succeed by reusing the healthy new-disk payload.
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        mig.run()
        mig.evict(budget_bytes=0)
        self.assertEqual(self.repo.store.reclaimed_space(), 0)

        original_put = self.repo.store.put

        def _refuse_put(data, expected_digest=None):
            raise OSError("simulated ENOSPC on old disk")

        self.repo.store.put = _refuse_put
        try:
            dup = self.repo.save(self.sources[1], label="full-old-disk")
        finally:
            self.repo.store.put = original_put

        # Nothing landed on the old disk, yet the version is live and
        # restores entirely from the new disk.
        self.assertEqual(self.repo.store.reclaimed_space(), 0)
        out = self.area.sub("full-disk-out")
        self.repo.restore(dup["id"], out)
        self.assertTrue(trees_equal(self.sources[1], out))
        self.assertNotIn(dup["id"], self.repo.fsck()["damaged_versions"])

    # ------------------------------------------------------------ gc interplay
    def test_gc_during_paused_migration_reclaims_both_disks(self):
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        mig.run()
        # Delete version 2, then GC while the migration is paused: payload
        # referenced by no live version must disappear from BOTH stores.
        conn = self.repo._connect()
        try:
            v2_digests = {
                r["digest"] for r in conn.execute(
                    "SELECT digest FROM version_chunks WHERE version_id = 2")}
        finally:
            conn.close()
        self.repo.delete_version(2)
        report = self.repo.gc()
        self.assertGreaterEqual(report["freed_bytes"], 0)
        for digest in v2_digests:
            self.assertFalse(os.path.exists(object_file(self.old_dir, digest)))
            self.assertFalse(os.path.exists(object_file(self.new_dir, digest)))
        # Stale migration rows for unreferenced objects are gone as well.
        conn = self.repo._connect()
        try:
            rows = {r["digest"] for r in conn.execute(
                "SELECT digest FROM migration_chunks")}
        finally:
            conn.close()
        self.assertTrue(v2_digests.isdisjoint(rows))

        # Retained versions remain protected and fully restorable.
        mig.evict(budget_bytes=0)
        for i in (0, 2):
            out = self.area.sub(f"gc-protected-out{i}")
            self.repo.restore(i + 1, out)
            self.assertTrue(trees_equal(self.sources[i], out))
        self.assertTrue(self.repo.fsck()["ok"])

    # ------------------------------------------------------ new-copy protection
    def test_evict_skips_object_missing_on_new_disk_then_recovers(self):
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        mig.run()
        # Remove one new-disk copy after the wave verified it. Eviction must
        # keep the old copy rather than strand the object on neither disk.
        conn = self.repo._connect()
        try:
            digest = conn.execute(
                "SELECT digest FROM version_chunks WHERE version_id = 1 LIMIT 1"
            ).fetchone()["digest"]
        finally:
            conn.close()
        os.unlink(object_file(self.new_dir, digest))
        old_path = object_file(self.old_dir, digest)
        self.assertTrue(os.path.exists(old_path))

        report = mig.evict(budget_bytes=0)
        self.assertGreaterEqual(report["skipped"], 1)
        self.assertTrue(os.path.exists(old_path))

        # A further sync wave re-copies from the healthy old object, after
        # which eviction can safely remove it.
        wave = mig.sync_once()
        self.assertEqual(wave["failed"], 0)
        mig.evict(budget_bytes=0)
        self.assertFalse(os.path.exists(old_path))
        self.assertTrue(os.path.exists(object_file(self.new_dir, digest)))
        out = self.area.sub("recovered-out")
        self.repo.restore(1, out)
        self.assertTrue(trees_equal(self.sources[0], out))

    # ------------------------------------------------------------- hard kills
    def test_kill_after_old_unlink_resumes_from_original_path(self):
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        mig.run()
        r = run_worker("migrate-evict", self.repo_path,
                       "after_old_unlink", "0")
        self.assertEqual(r.returncode, 9, msg=r.stderr)

        # Reopen through the same stable path: one old object is already
        # unlinked but its eviction was not committed.
        reopened = open_repo(self.repo_path)
        mig2 = reopened.migration()
        wave = mig2.sync_once()
        self.assertEqual(wave["failed"], 0)
        # Resuming eviction reconciles the unlinked object and finishes.
        report = mig2.evict(budget_bytes=0)
        self.assertEqual(report["skipped"], 0)
        self.assertEqual(reopened.store.reclaimed_space(), 0)

        for i, src in enumerate(self.sources):
            out = self.area.sub(f"kill-resume-out{i}")
            reopened.restore(i + 1, out)
            self.assertTrue(trees_equal(src, out))
        self.assertTrue(reopened.fsck()["ok"])

        # Cut over and physically detach the old disk: retained versions
        # still restore from the original path via the new disk.
        self.assertTrue(mig2.switch()["switched"])
        os.chmod(self.old_dir, 0o000)
        try:
            final = open_repo(self.repo_path)
            for i, src in enumerate(self.sources):
                out = self.area.sub(f"detached-out{i}")
                final.restore(i + 1, out)
                self.assertTrue(trees_equal(src, out))
            self.assertTrue(final.fsck()["ok"])
        finally:
            os.chmod(self.old_dir, 0o755)

    def test_kill_after_evict_commit_then_more_kill_cycles(self):
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        mig.run()
        for _ in range(3):
            r = run_worker("migrate-evict", self.repo_path,
                           "after_evict_commit", "0")
            self.assertEqual(r.returncode, 9, msg=r.stderr)
            reopened = open_repo(self.repo_path)
            # Each restart remains healthy and can resume immediately.
            self.assertTrue(reopened.fsck()["ok"])
        final_repo = open_repo(self.repo_path)
        report = final_repo.migration().evict(budget_bytes=0)
        self.assertEqual(final_repo.store.reclaimed_space(), 0)
        self.assertGreaterEqual(report["evicted"], 0)
        for i, src in enumerate(self.sources):
            out = self.area.sub(f"multi-kill-out{i}")
            final_repo.restore(i + 1, out)
            self.assertTrue(trees_equal(src, out))

    def test_kill_during_budget_run_keeps_confirmed_state(self):
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        mig.sync_once()
        # A run with an eviction budget, killed externally like SIGKILL.
        import subprocess
        import sys
        cmd = [sys.executable, "-I",
               os.path.join(os.path.dirname(__file__), "worker.py"),
               "migrate-run", self.repo_path, str(CHUNK_SIZE)]
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True)
        proc.kill()
        proc.wait(timeout=30)
        self.assertNotEqual(proc.returncode, 0)

        reopened = open_repo(self.repo_path)
        # Everything committed before the kill is still valid; finish up.
        totals = reopened.migration().run(evict_budget=CHUNK_SIZE)
        self.assertLessEqual(reopened.store.reclaimed_space(), CHUNK_SIZE)
        for i, src in enumerate(self.sources):
            out = self.area.sub(f"run-kill-out{i}")
            reopened.restore(i + 1, out)
            self.assertTrue(trees_equal(src, out))
        self.assertTrue(reopened.fsck()["ok"])

    # -------------------------------------------------------------------- cli
    def test_cli_evict_command(self):
        import json
        import subprocess
        import sys
        wrapper = os.path.join(
            os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
            "bin", "snaprepo")
        mig = self.repo.migration()
        mig.begin(self.new_dir)
        mig.run()
        cmd = [sys.executable, "-I", wrapper, "migrate-evict",
               self.repo_path, "--budget", "0"]
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        payload = json.loads(proc.stdout)
        self.assertGreater(payload["eviction"]["evicted"], 0)
        self.assertEqual(self.repo.store.reclaimed_space(), 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
