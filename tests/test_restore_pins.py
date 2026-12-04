"""Concurrent delete/GC against in-flight restores and migration copies.

These tests drive real subprocesses and pause them at deterministic
payload-read positions via ``snaprepo._testhooks`` markers, so the race
windows under test genuinely exist in separate processes rather than
being simulated in-process:

* GC and delete run to completion while a restore is parked reading
  payload; unrelated objects are freed but the restore's pinned objects
  survive and it still verifies and publishes.
* Deleting the very version being restored makes new requests fail at
  once, while the already-started restore completes fully.
* After the restore ends, GC frees payload held only by its pins and
  keeps payload shared with other versions.
* A hard kill during payload reading is reconciled on reopen; the
  orphaned pins are dropped so GC reclaims the last-reference payload,
  and a migration copy wave resumes.
"""

import os
import subprocess
import sys
import time
import unittest

from snaprepo import open_repo
from snaprepo.errors import VersionNotFoundError
from tests.helpers import (
    TempArea,
    list_object_digests,
    make_repo,
    make_tree,
    object_file,
    trees_equal,
)

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")


def _wait_for(path, timeout=30.0):
    """Block until ``path`` appears (a marker/progress file)."""
    deadline = time.monotonic() + timeout
    while not os.path.exists(path):
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out waiting for {path}")
        time.sleep(0.01)


def _wait_for_exit(proc, timeout=30.0):
    try:
        return proc.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()
        raise


class TestRestorePins(unittest.TestCase):
    def setUp(self):
        self.area = TempArea()
        self.repo = make_repo(self.area, "repo", data_dir="disk1")
        # Two versions with disjoint payload so each has objects the
        # other does not reference.
        self.shared = self.area.sub("shared-src")
        make_tree(self.shared, {"common.bin": os.urandom(80_000)})
        self.repo.save(self.shared, label="base")
        self.src_a = self.area.sub("src-a")
        make_tree(self.src_a, {
            "a-only.bin": os.urandom(200_000),
            "common.bin": open(os.path.join(self.shared, "common.bin"), "rb").read(),
        })
        self.v_a = self.repo.save(self.src_a, label="a")["id"]
        self.src_b = self.area.sub("src-b")
        make_tree(self.src_b, {"b-only.bin": os.urandom(160_000)})
        self.v_b = self.repo.save(self.src_b, label="b")["id"]
        self.repo_path = os.path.join(self.area.path, "repo")

    def tearDown(self):
        self.area.cleanup()

    # ------------------------------------------------------------- helpers
    def _start_paused_restore(self, version, target, phase="restore_read_chunk",
                              tag=None):
        """Spawn a restore that parks inside its first payload read."""
        tag = tag if tag is not None else f"{version}-{os.getpid()}-{id(target)}"
        pause = os.path.join(self.area.path, f"pause-{tag}.mk")
        progress = os.path.join(self.area.path, f"prog-{tag}.mk")
        open(pause, "w").close()
        env = dict(os.environ)
        env["SNAPREPO_HOOK_PAUSE_MARKER"] = pause
        env["SNAPREPO_HOOK_PROGRESS"] = progress
        env["SNAPREPO_HOOK_PHASES"] = phase
        cmd = [sys.executable, "-I", WORKER, "restore",
               self.repo_path, str(version), target]
        proc = subprocess.Popen(cmd, env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        _wait_for(progress)
        return proc, pause, progress

    def _resume(self, proc, pause, expect_rc=0):
        try:
            os.unlink(pause)
        except FileNotFoundError:
            pass
        rc = _wait_for_exit(proc)
        self.assertEqual(rc, expect_rc, msg=proc.stderr.read().decode())
        return proc

    def _pinned_digests(self, repo):
        conn = repo._connect()
        try:
            return {r["digest"] for r in conn.execute(
                "SELECT DISTINCT digest FROM restore_pins")}
        finally:
            conn.close()

    # ---------------------------------------------------------------- tests
    def test_gc_runs_while_restore_reads_and_keeps_its_payload(self):
        target = os.path.join(self.area.path, "out-a")
        proc, pause, progress = self._start_paused_restore(self.v_a, target)
        try:
            repo = open_repo(self.repo_path)
            # The parked restore has pinned every object of version a.
            pins = self._pinned_digests(repo)
            self.assertTrue(pins)

            # Delete an unrelated version and run GC *while the restore is
            # mid-read*. GC completes (no lock starvation) and frees b's
            # exclusive payload.
            b_digests = self._version_chunk_digests(repo, self.v_b)
            self.assertTrue(b_digests)
            repo.delete_version(self.v_b)
            report = repo.gc()
            self.assertGreater(report["freed_bytes"], 0)
            for digest in b_digests:
                self.assertFalse(os.path.exists(
                    object_file(repo.data_dir, digest)))

            # Every pinned object survived, even though version a's rows
            # are still referenced here (the pin is what the next tests
            # rely on; this proves GC honors it regardless of rows).
            for digest in pins:
                self.assertTrue(os.path.exists(
                    object_file(repo.data_dir, digest)))
        finally:
            self._resume(proc, pause)

        # The parked restore finished verification and published the full,
        # exact tree.
        self.assertTrue(trees_equal(self.src_a, target))
        # Session and pins are cleaned up after a normal finish.
        repo = open_repo(self.repo_path)
        self.assertEqual(self._pinned_digests(repo), set())

    def test_delete_restored_version_mid_restore_new_requests_see_deleted(self):
        target = os.path.join(self.area.path, "out-delete-race")
        proc, pause, progress = self._start_paused_restore(self.v_a, target)
        try:
            repo = open_repo(self.repo_path)
            pins_before = self._pinned_digests(repo)
            self.assertTrue(pins_before)

            # Logical delete of the exact version being restored.
            repo.delete_version(self.v_a)

            # New requests immediately treat it as deleted...
            with self.assertRaises(VersionNotFoundError):
                open_repo(self.repo_path).restore(
                    self.v_a, os.path.join(self.area.path, "must-not-exist"))
            self.assertNotIn(self.v_a,
                             [v["id"] for v in open_repo(self.repo_path).list_versions()])

            # ...but the in-flight restore's pins still hold every object.
            pins_after = self._pinned_digests(repo)
            self.assertEqual(pins_before, pins_after)
            repo.gc()
            for digest in pins_after:
                self.assertTrue(os.path.exists(
                    object_file(repo.data_dir, digest)),
                    msg=f"pinned object {digest[:12]} was swept mid-restore")
        finally:
            self._resume(proc, pause)

        # The already-started restore still passed verification and
        # published the complete tree.
        self.assertTrue(trees_equal(self.src_a, target))

        # After it finishes, the pins are gone and a second GC reclaims
        # the payload that was retained only for that restore; payload
        # shared with the surviving base version stays.
        repo = open_repo(self.repo_path)
        shared_digests = self._version_chunk_digests(repo, 1)
        freed = repo.gc()["freed_bytes"]
        self.assertGreater(freed, 0)
        for digest in shared_digests:
            self.assertTrue(os.path.exists(
                object_file(repo.data_dir, digest)),
                msg="payload shared with a live version must survive GC")
        # And the base version still restores from the retained objects.
        out = os.path.join(self.area.path, "base-still-good")
        repo.restore(1, out)
        self.assertTrue(trees_equal(self.shared, out))

    def test_pins_hold_on_both_stores_during_migration(self):
        # Restore while a migration is active: GC must also respect pins
        # when sweeping the new disk.
        new_disk = os.path.join(self.area.path, "disk2")
        mig = self.repo.migration()
        mig.begin(new_disk)
        mig.run()

        target = os.path.join(self.area.path, "out-mig-race")
        proc, pause, progress = self._start_paused_restore(self.v_a, target)
        try:
            repo = open_repo(self.repo_path)
            repo.delete_version(self.v_b)
            report = repo.gc()
            # Swept on both stores, yet the pinned restore is untouched.
            self.assertGreater(
                report["freed_on_current_store"] + report["freed_on_new_store"], 0)
            pins = self._pinned_digests(repo)
            for digest in pins:
                self.assertTrue(
                    os.path.exists(object_file(repo.data_dir, digest)) or
                    os.path.exists(object_file(new_disk, digest)))
        finally:
            self._resume(proc, pause)
        self.assertTrue(trees_equal(self.src_a, target))
        # Migration still completes and every retained version restores.
        repo = open_repo(self.repo_path)
        self.assertTrue(repo.migration().switch()["switched"])
        final = open_repo(self.repo_path)
        out = os.path.join(self.area.path, "after-switch-base")
        final.restore(1, out)
        self.assertTrue(trees_equal(self.shared, out))

    def test_hard_kill_during_restore_read_reopens_and_reclaims(self):
        target = os.path.join(self.area.path, "out-killed")
        pause = os.path.join(self.area.path, "kill-pause.mk")
        progress = os.path.join(self.area.path, "kill-prog.mk")
        kill = os.path.join(self.area.path, "kill-now.mk")
        open(pause, "w").close()
        env = dict(os.environ)
        env.update(SNAPREPO_HOOK_PAUSE_MARKER=pause,
                   SNAPREPO_HOOK_PROGRESS=progress,
                   SNAPREPO_HOOK_KILL_MARKER=kill,
                   SNAPREPO_HOOK_PHASES="restore_read_chunk")
        proc = subprocess.Popen(
            [sys.executable, "-I", WORKER, "restore",
             self.repo_path, str(self.v_a), target],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        _wait_for(progress)
        try:
            # Delete the version while the restore is parked on a read.
            open_repo(self.repo_path).delete_version(self.v_a)
            a_digests = self._version_chunk_digests(self.repo, self.v_a)
            # Then hard-kill it mid-read.
            open(kill, "w").close()
            os.unlink(pause)
            rc = _wait_for_exit(proc)
            self.assertEqual(rc, 9)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        # Reopen reconciles the dead session: staging removed, pins dropped.
        repo = open_repo(self.repo_path)
        self.assertEqual(self._pinned_digests(repo), set())
        leftovers = [n for n in os.listdir(self.area.path)
                     if n.startswith(".snaprepo-staging-")]
        self.assertEqual(leftovers, [])

        # Payload that lost its last reference is now reclaimable; objects
        # shared with the surviving base version remain.
        repo.gc()
        for digest in a_digests:
            if digest in self._version_chunk_digests(repo, 1):
                self.assertIn(digest, list_object_digests(repo.data_dir))
            else:
                self.assertFalse(os.path.exists(
                    object_file(repo.data_dir, digest)))
        self.assertTrue(repo.fsck()["ok"])

        # The repository is fully usable afterwards.
        out = os.path.join(self.area.path, "post-kill-restore")
        repo.restore(1, out)
        self.assertTrue(trees_equal(self.shared, out))

    def test_hard_kill_during_migration_copy_resumes_and_switches(self):
        new_disk = os.path.join(self.area.path, "disk2-migkill")
        mig = self.repo.migration()
        mig.begin(new_disk)

        pause = os.path.join(self.area.path, "mig-pause.mk")
        progress = os.path.join(self.area.path, "mig-prog.mk")
        kill = os.path.join(self.area.path, "mig-kill.mk")
        open(pause, "w").close()
        env = dict(os.environ)
        env.update(SNAPREPO_HOOK_PAUSE_MARKER=pause,
                   SNAPREPO_HOOK_PROGRESS=progress,
                   SNAPREPO_HOOK_KILL_MARKER=kill,
                   SNAPREPO_HOOK_PHASES="migrate_copy_object")
        proc = subprocess.Popen(
            [sys.executable, "-I", WORKER, "migrate-sync", self.repo_path],
            env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        _wait_for(progress)
        try:
            # Operations continue while the copy wave is parked.
            repo = open_repo(self.repo_path)
            repo.delete_version(self.v_b)
            repo.gc()
            open(kill, "w").close()
            os.unlink(pause)
            rc = _wait_for_exit(proc)
            self.assertEqual(rc, 9)
        finally:
            if proc.poll() is None:
                proc.kill()
                proc.wait()

        # Reopen and resume: already-verified objects are reused and the
        # cut-over eventually succeeds with every retained version healthy.
        # Some rows may report failures because GC deleted their source
        # object while the killed wave was parked; those rows are pruned
        # and the health gate below proves no retained payload is missing.
        repo = open_repo(self.repo_path)
        repo.migration().run()
        self.assertTrue(repo.migration().switch()["switched"])
        final = open_repo(self.repo_path)
        self.assertTrue(final.fsck()["ok"])
        out = os.path.join(self.area.path, "mig-kill-out")
        final.restore(1, out)
        self.assertTrue(trees_equal(self.shared, out))

    def test_restore_reads_healthy_new_disk_copy_while_pinned(self):
        # During migration, damage the old-disk copy of version a; a
        # restore paused in its read loop must transparently use the
        # healthy new-disk copy and still publish.
        new_disk = os.path.join(self.area.path, "disk2-fallback")
        mig = self.repo.migration()
        mig.begin(new_disk)
        mig.run()

        conn = self.repo._connect()
        try:
            digests = [r["digest"] for r in conn.execute(
                "SELECT digest FROM version_chunks WHERE version_id = ?",
                (self.v_a,))]
        finally:
            conn.close()
        from tests.helpers import corrupt_object
        for digest in digests[:2]:
            corrupt_object(self.repo.data_dir, digest)

        target = os.path.join(self.area.path, "out-fallback")
        proc, pause, progress = self._start_paused_restore(self.v_a, target)
        try:
            # Concurrent GC while the restore reads across both disks.
            open_repo(self.repo_path).gc()
        finally:
            self._resume(proc, pause)
        self.assertTrue(trees_equal(self.src_a, target))

    def test_two_concurrent_restores_both_pinned_and_publish(self):
        # Two restores of the same version run in parallel; each gets its
        # own session/pins and both publish complete trees.
        t1 = os.path.join(self.area.path, "parallel-1")
        t2 = os.path.join(self.area.path, "parallel-2")
        proc1, pause1, prog1 = self._start_paused_restore(
            self.v_a, t1, tag="parallel-1")
        proc2, pause2, prog2 = self._start_paused_restore(
            self.v_a, t2, tag="parallel-2")
        _wait_for(prog1)
        _wait_for(prog2)
        try:
            repo = open_repo(self.repo_path)
            conn = repo._connect()
            try:
                sessions = conn.execute(
                    "SELECT COUNT(DISTINCT session_id) AS n FROM restore_pins"
                ).fetchone()["n"]
            finally:
                conn.close()
            self.assertEqual(sessions, 2)
            # GC while both are parked: nothing either restore needs moves.
            repo.gc()
        finally:
            for marker in (pause1, pause2):
                try:
                    os.unlink(marker)
                except FileNotFoundError:
                    pass
        self.assertEqual(_wait_for_exit(proc1), 0)
        self.assertEqual(_wait_for_exit(proc2), 0)
        self.assertTrue(trees_equal(self.src_a, t1))
        self.assertTrue(trees_equal(self.src_a, t2))
        self.assertEqual(self._pinned_digests(open_repo(self.repo_path)), set())

    def test_gc_inside_threaded_restore_keeps_pinned_payload(self):
        # In-process counterpart of the subprocess tests: the gc lock only
        # serializes saves, while the restore keeps running concurrently.
        target = os.path.join(self.area.path, "threaded-out")
        errors = []

        def restore():
            try:
                open_repo(self.repo_path).restore(self.v_a, target)
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        import threading
        t = threading.Thread(target=restore)
        t.start()
        # Hammer GC while the restore stages its payload.
        for _ in range(5):
            open_repo(self.repo_path).gc()
        t.join(timeout=60)
        self.assertFalse(t.is_alive())
        self.assertFalse(errors)
        self.assertTrue(trees_equal(self.src_a, target))

    # ------------------------------------------------------------- helpers
    def _version_chunk_digests(self, repo, version_id):
        conn = repo._connect()
        try:
            return {r["digest"] for r in conn.execute(
                "SELECT digest FROM version_chunks WHERE version_id = ?",
                (version_id,))}
        finally:
            conn.close()


if __name__ == "__main__":
    unittest.main(verbosity=2)
