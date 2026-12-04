"""Cut-over handover tests across real local processes.

These tests cover the requirement that disk migration never strands a
client on the old volume:

* handles opened *before* the switch keep querying, saving, deleting and
  restoring through the stable path, and every confirmed change is also
  visible when the repository is reopened;
* save/delete requests already queued on the old repository lock are
  redirected to the new disk instead of committing to the abandoned one;
* a second, late switch exits safely and preserves changes already
  confirmed on the new disk;
* a switch forcibly interrupted before or after publication leaves every
  confirmed version/change intact, and reopening takes the new disk as
  authoritative;
* after the old volume is detached, old and new handles alike keep
  reading and writing along the original path.

A switch worker can block at a precise phase while holding the repository
lock, which gives the tests a deterministic lock gatekeeper: ordinary
``save``/``delete`` workers launched afterwards are guaranteed to be
queued in the kernel ``flock`` table.
"""

import json
import os
import subprocess
import sys
import time
import unittest

from snaprepo import open_repo
from tests.helpers import TempArea, make_repo, make_tree, trees_equal

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")


def _worker(*args):
    return subprocess.Popen(
        [sys.executable, "-I", WORKER, *args],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,
    )


def _wait_for(path, timeout=20.0):
    deadline = time.monotonic() + timeout
    while not os.path.exists(path):
        if time.monotonic() > deadline:
            raise TimeoutError(f"timed out waiting for {path}")
        time.sleep(0.01)


def _flock_inodes():
    """Inodes of files currently involved in an flock (holders or waiters).

    /proc/locks lines look like (whitespace separated)::

        1: FLOCK ADVISORY WRITE 1346 00:4e:276753 0 EOF
        1: -> FLOCK ADVISORY READ 1347 00:4e:276753 0 EOF

    where ``00:4e:276753`` is major:minor:inode of the locked file.
    """
    inodes = set()
    try:
        with open("/proc/locks", "r") as fh:
            for line in fh:
                parts = line.split()
                if "FLOCK" not in parts:
                    continue
                for token in parts:
                    fields = token.split(":")
                    if len(fields) == 3 and fields[2].isdigit():
                        inodes.add(int(fields[2]))
                        break
    except OSError:
        pass
    return inodes


def _wait_blocked_on_lock(proc, lock_path, timeout=20.0):
    """Wait until ``proc`` is queued in the kernel flock table."""
    inode = os.stat(lock_path).st_ino
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise AssertionError(
                f"worker exited early (rc={proc.returncode}); "
                f"stderr={proc.stderr.read()}")
        if inode in _flock_inodes():
            return
        time.sleep(0.02)
    raise TimeoutError(f"pid {proc.pid} never blocked on {lock_path}")


def _hard_kill(proc):
    proc.kill()
    out, err = proc.communicate(timeout=15)
    return proc.returncode, out, err


class TestSwitchHandover(unittest.TestCase):
    def setUp(self):
        self.area = TempArea()
        self.repo = make_repo(self.area, "repo", data_dir="disk1")
        self.repo_path = os.path.join(self.area.path, "repo")
        self.disk1 = os.path.join(self.area.path, "disk1")
        self.disk2 = os.path.join(self.area.path, "disk2")
        self.old_lock = os.path.join(self.disk1, "locks", "repo.lock")

        base = self.area.sub("base")
        make_tree(base, {"keep.bin": os.urandom(150_000),
                         "note.txt": b"baseline"})
        self.repo.save(base, label="base")
        for i in range(2):
            d = self.area.sub(f"src{i}")
            make_tree(d, {f"f{i}.bin": os.urandom(80_000)})
            self.repo.save(d, label=f"v{i}")
        self.procs = []

    def tearDown(self):
        for proc in self.procs:
            if proc.poll() is None:
                proc.kill()
                proc.communicate(timeout=15)
        self.area.cleanup()

    def _track(self, proc):
        self.procs.append(proc)
        return proc

    def _migrate_caught_up(self):
        mig = self.repo.migration()
        mig.begin(self.disk2)
        mig.run()

    def _start_save_worker(self, name, label):
        src = self.area.sub(name)
        make_tree(src, {f"{name}.bin": os.urandom(70_000)})
        marker = os.path.join(self.area.path, f"{name}.never")
        proc = self._track(_worker(
            "save", self.repo_path, src, label, marker))
        return proc, src

    def _start_delete_worker(self, version):
        return self._track(_worker(
            "delete", self.repo_path, str(version)))

    def _start_switch_gatekeeper(self, phase, mode):
        gate = os.path.join(self.area.path, f"switch-{phase}-{mode}.gate")
        release = os.path.join(self.area.path,
                               f"switch-{phase}-{mode}.release")
        for path in (gate, release):
            if os.path.exists(path):
                os.unlink(path)
        proc = self._track(_worker(
            "migrate-switch-gate", self.repo_path, phase, gate, release, mode))
        _wait_for(gate)
        return proc, gate, release

    # ------------------------------------------------------------ scenarios
    def test_old_handle_operations_follow_cutover_and_reopen_matches(self):
        old = open_repo(self.repo_path)  # bound to disk1 before the switch
        self._migrate_caught_up()
        old.migration().switch()

        # Reads through the pre-switch handle now come from the new disk.
        self.assertEqual(old.data_dir, os.path.realpath(self.disk2))
        self.assertEqual(
            [v["id"] for v in old.list_versions()], [1, 2, 3])

        # A confirmed save through the old handle...
        src = self.area.sub("old-handle-save")
        make_tree(src, {"new.bin": os.urandom(60_000)})
        new_id = old.save(src, label="via-old-handle")["id"]

        # ...is visible through a freshly reopened handle on the new disk,
        # restores byte-identically, and did not touch the old database.
        fresh = open_repo(self.repo_path)
        self.assertEqual(fresh.data_dir, os.path.realpath(self.disk2))
        self.assertIn(new_id, [v["id"] for v in fresh.list_versions()])
        out = self.area.sub("old-handle-restore")
        fresh.restore(new_id, out)
        self.assertTrue(trees_equal(src, out))

        # Delete through the old handle, then confirm via a new handle.
        old.delete_version(2)
        ids = [v["id"] for v in open_repo(self.repo_path).list_versions()]
        self.assertNotIn(2, ids)
        self.assertTrue(open_repo(self.repo_path).fsck()["ok"])

    def test_queued_requests_interrupted_before_publication_finish_migration(self):
        # The gatekeeper switch holds the OLD exclusive lock, blocked at
        # its first internal phase while the stable symlink still points at
        # disk1.  Two saves and a delete queue behind it on the old lock.
        self._migrate_caught_up()
        keeper, _, release = self._start_switch_gatekeeper(
            "before_final_sync", mode="continue")
        save_a, src_a = self._start_save_worker("qa", "qa")
        save_b, src_b = self._start_save_worker("qb", "qb")
        delete_c = self._start_delete_worker(version=3)
        for proc in (save_a, save_b, delete_c):
            _wait_blocked_on_lock(proc, self.old_lock)

        # Forcibly interrupt the switch BEFORE publication (the gate is
        # never released).  The kernel drops the old lock, and the queued
        # requests complete against disk1, still the authoritative dir.
        rc, _, err = _hard_kill(keeper)
        self.assertEqual(rc, -9, msg=err)
        self.assertEqual(os.path.realpath(self.repo_path),
                         os.path.realpath(self.disk1))
        for proc in (save_a, save_b, delete_c):
            out, err = proc.communicate(timeout=30)
            self.assertEqual(proc.returncode, 0, msg=err)
        # The release file is irrelevant now that the keeper was killed.
        if os.path.exists(release):
            os.unlink(release)

        # Every change confirmed before the interruption survived and is
        # visible through a handle reopened along the original path.
        reopened = open_repo(self.repo_path)
        labels = {v["label"] for v in reopened.list_versions()}
        self.assertIn("qa", labels)
        self.assertIn("qb", labels)
        self.assertNotIn("v1", labels)  # version 3 was logically deleted
        qa_id = next(v["id"] for v in reopened.list_versions()
                     if v["label"] == "qa")
        out_dir = self.area.sub("qa-restore")
        reopened.restore(qa_id, out_dir)
        self.assertTrue(trees_equal(src_a, out_dir))
        self.assertTrue(reopened.fsck()["ok"])

        # The migration can still be driven to completion; reopening then
        # takes the new disk as authoritative.
        reopened.migration().run()
        result = reopened.migration().switch()
        self.assertTrue(result["switched"])
        self.assertEqual(os.path.realpath(self.repo_path),
                         os.path.realpath(self.disk2))
        final = open_repo(self.repo_path)
        labels = {v["label"] for v in final.list_versions()}
        self.assertIn("qa", labels)
        self.assertIn("qb", labels)
        self.assertNotIn("v1", labels)
        qb_id = next(v["id"] for v in final.list_versions()
                     if v["label"] == "qb")
        out_dir = self.area.sub("qb-restore-new-disk")
        final.restore(qb_id, out_dir)
        self.assertTrue(trees_equal(src_b, out_dir))
        self.assertTrue(final.fsck()["ok"])

    def test_queued_requests_interrupted_after_publication_land_on_new_disk(self):
        # A gatekeeper switch blocks just AFTER publishing the new symlink
        # while still holding the old lock.  The queued requests cannot
        # proceed until it is interrupted; on waking they must re-resolve
        # the symlink and complete on the new disk.
        self._migrate_caught_up()
        keeper, _, _ = self._start_switch_gatekeeper(
            "after_symlink_swap", mode="continue")
        save_a, src_a = self._start_save_worker("pa", "pa")
        delete_b = self._start_delete_worker(version=2)
        for proc in (save_a, delete_b):
            _wait_blocked_on_lock(proc, self.old_lock)

        # Forcibly interrupt the published switch (no release, SIGKILL).
        rc, _, err = _hard_kill(keeper)
        self.assertEqual(rc, -9, msg=err)
        self.assertEqual(os.path.realpath(self.repo_path),
                         os.path.realpath(self.disk2))

        # The queued requests wake up, notice the cut-over, drop the old
        # lock and complete against the new disk.
        for proc in (save_a, delete_b):
            out, err = proc.communicate(timeout=30)
            self.assertEqual(proc.returncode, 0, msg=err)
            json.loads(out.strip())

        # Reopening takes the new disk as authoritative; all confirmed
        # versions and changes are present.
        reopened = open_repo(self.repo_path)
        self.assertEqual(reopened.data_dir, os.path.realpath(self.disk2))
        labels = {v["label"] for v in reopened.list_versions()}
        self.assertIn("pa", labels)
        self.assertNotIn("v0", labels)  # version 2 deleted
        self.assertIn("v1", labels)    # version 3 untouched
        pa_id = next(v["id"] for v in reopened.list_versions()
                     if v["label"] == "pa")
        out_dir = self.area.sub("pa-restore")
        reopened.restore(pa_id, out_dir)
        self.assertTrue(trees_equal(src_a, out_dir))
        self.assertTrue(reopened.fsck()["ok"])

        # The interrupted switch resumes as a no-op.
        result = reopened.migration().switch()
        self.assertTrue(result["already_switched"])
        self.assertEqual(result["new_data_dir"],
                         os.path.realpath(self.disk2))
        self.assertEqual(os.path.realpath(self.repo_path),
                         os.path.realpath(self.disk2))

    def test_late_switch_exits_safely_and_keeps_new_disk_changes(self):
        late_handle = open_repo(self.repo_path)  # bound to disk1
        self._migrate_caught_up()
        self.repo.migration().switch()

        # Confirmed changes accumulate on the authoritative new disk.
        authoritative = open_repo(self.repo_path)
        src = self.area.sub("post-takeover")
        make_tree(src, {"post.bin": os.urandom(50_000)})
        post_id = authoritative.save(src, label="post-takeover")["id"]
        authoritative.delete_version(1)

        # A second switch from the stale handle must not overwrite the
        # new database; it rebinds and reports the existing cut-over.
        result = late_handle.migration().switch()
        self.assertTrue(result["already_switched"])
        self.assertEqual(result["new_data_dir"],
                         os.path.realpath(self.disk2))

        final = open_repo(self.repo_path)
        ids = [v["id"] for v in final.list_versions()]
        self.assertIn(post_id, ids)
        self.assertNotIn(1, ids)
        out_dir = self.area.sub("post-restore")
        final.restore(post_id, out_dir)
        self.assertTrue(trees_equal(src, out_dir))
        self.assertTrue(final.fsck()["ok"])

    def test_two_switch_processes_contend_and_only_one_publishes(self):
        self._migrate_caught_up()
        # First switch publishes and blocks afterwards.
        first, _, _ = self._start_switch_gatekeeper(
            "after_symlink_swap", mode="continue")
        # A second switch process starts after publication; it must rebind
        # onto the new disk and exit without re-copying or overwriting.
        second = self._track(_worker(
            "migrate-switch-gate", self.repo_path, "before_final_sync",
            os.path.join(self.area.path, "unused.gate"),
            os.path.join(self.area.path, "unused.release"),
            "continue"))
        out, err = second.communicate(timeout=30)
        self.assertEqual(second.returncode, 0, msg=err)
        payload = json.loads(out.strip())
        self.assertTrue(payload["switch"]["already_switched"], msg=payload)

        # Let the first switch finish and confirm the cut-over.
        release = os.path.join(
            self.area.path, "switch-after_symlink_swap-continue.release")
        open(release, "w").write("go\n")
        out, err = first.communicate(timeout=30)
        self.assertEqual(first.returncode, 0, msg=err)

        self.assertEqual(os.path.realpath(self.repo_path),
                         os.path.realpath(self.disk2))
        self.assertTrue(open_repo(self.repo_path).fsck()["ok"])

    def test_old_and_new_handles_work_after_old_disk_detached(self):
        old = open_repo(self.repo_path)  # opened before the cut-over
        self._migrate_caught_up()
        self.repo.migration().switch()
        new = open_repo(self.repo_path)  # opened after the cut-over

        # Simulate physically unmounting and removing the old volume: the
        # whole directory is moved out of place, not just made unreadable.
        moved = self.disk1 + "-moved-away"
        os.rename(self.disk1, moved)
        try:
            self.assertFalse(os.path.exists(self.disk1))
            # Both handles read through the original stable path.
            for handle, tag in ((old, "old"), (new, "new")):
                self.assertEqual(
                    [v["id"] for v in handle.list_versions()], [1, 2, 3])
                out_dir = self.area.sub(f"detached-restore-{tag}")
                handle.restore(3, out_dir)
                self.assertTrue(trees_equal(
                    os.path.join(self.area.path, "src1"), out_dir))

            # Both handles write through the original path; changes are
            # durable on the new disk and visible after reopening.
            src = self.area.sub("detached-save")
            make_tree(src, {"only-new-disk.bin": os.urandom(40_000)})
            via_old = old.save(src, label="via-old-handle")["id"]
            via_new = new.save(src, label="via-new-handle")["id"]
            reopened = open_repo(self.repo_path)
            ids = [v["id"] for v in reopened.list_versions()]
            self.assertIn(via_old, ids)
            self.assertIn(via_new, ids)
            self.assertEqual(reopened.data_dir, os.path.realpath(self.disk2))
            self.assertTrue(reopened.fsck()["ok"])
        finally:
            if os.path.exists(moved) and not os.path.exists(self.disk1):
                os.rename(moved, self.disk1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
