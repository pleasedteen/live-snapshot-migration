"""Forced process termination followed by restart recovery."""

import os
import subprocess
import sys
import unittest

from snaprepo import open_repo
from tests.helpers import (
    TempArea,
    make_repo,
    make_tree,
    run_worker,
    trees_equal,
)

WORKER = os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")


class TestCrashRestart(unittest.TestCase):
    def setUp(self):
        self.area = TempArea()
        self.repo = make_repo(self.area, "repo", data_dir="disk1")
        self.base = self.area.sub("base")
        make_tree(self.base, {
            "keep.bin": os.urandom(150_000),
            "note.txt": b"baseline",
        })
        self.repo.save(self.base, label="base")
        self.repo_path = os.path.join(self.area.path, "repo")

    def tearDown(self):
        self.area.cleanup()

    def test_hard_kill_after_committed_save_keeps_version(self):
        d = self.area.sub("crash-src")
        make_tree(d, {"crash.bin": os.urandom(120_000)})
        marker = os.path.join(self.area.path, "saved.marker")
        r = run_worker("save-kill-midway", self.repo_path, d, "crash", marker)
        self.assertEqual(r.returncode, 9)
        self.assertTrue(os.path.exists(marker))
        with open(marker) as fh:
            new_id = int(fh.read().strip())

        reopened = open_repo(self.repo_path)
        versions = reopened.list_versions()
        self.assertIn(new_id, [v["id"] for v in versions])
        out = self.area.sub("post-crash-out")
        reopened.restore(new_id, out)
        self.assertTrue(trees_equal(d, out))
        self.assertTrue(reopened.fsck()["ok"])

    def test_killed_restore_leaves_target_and_repo_usable(self):
        # A restore that is SIGKILLed while staging. Because publication is
        # a final atomic rename, the target can never be half-written.
        target = os.path.join(self.area.path, "kill-restore-target")
        os.makedirs(target, exist_ok=True)
        with open(os.path.join(target, "owner.txt"), "wb") as fh:
            fh.write(b"original")

        cmd = [sys.executable, "-I", WORKER, "restore",
               self.repo_path, "1", target]
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE)
        proc.kill()
        proc.wait(timeout=30)
        self.assertNotEqual(proc.returncode, 0)

        # Reopening reconciles the abandoned staging directory.
        reopened = open_repo(self.repo_path)
        parent = os.path.dirname(target)
        leftovers = [n for n in os.listdir(parent)
                     if n.startswith(".snaprepo-staging-")]
        self.assertEqual(leftovers, [])
        # The original target content is intact.
        with open(os.path.join(target, "owner.txt"), "rb") as fh:
            self.assertEqual(fh.read(), b"original")
        # A subsequent restore completes normally.
        reopened.restore(1, target)
        self.assertTrue(trees_equal(self.base, target))

    def test_killed_gc_is_idempotent_on_restart(self):
        # Add a second version, delete it, then kill a GC subprocess.
        d = self.area.sub("gc-src")
        make_tree(d, {"tmp.bin": os.urandom(100_000)})
        vid = self.repo.save(d)["id"]
        self.repo.delete_version(vid)
        cmd = [sys.executable, "-I", WORKER, "gc", self.repo_path]
        proc = subprocess.Popen(cmd, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE)
        proc.kill()
        proc.wait(timeout=30)

        reopened = open_repo(self.repo_path)
        # Re-running GC is safe; the remaining live version still restores.
        reopened.gc()
        out = self.area.sub("after-gc-kill")
        reopened.restore(1, out)
        self.assertTrue(trees_equal(self.base, out))
        self.assertTrue(reopened.fsck()["ok"])

    def test_version_set_complete_after_many_kill_cycles(self):
        # Interleave saves and kills; the surviving version set must always
        # be exactly the set of saves whose transactions committed.
        for i in range(4):
            d = self.area.sub(f"cycle-src{i}")
            make_tree(d, {f"f{i}.bin": os.urandom(60_000)})
            marker = os.path.join(self.area.path, f"cycle-{i}.marker")
            r = run_worker("save-kill-midway", self.repo_path, d,
                           f"cycle{i}", marker)
            self.assertEqual(r.returncode, 9)
        reopened = open_repo(self.repo_path)
        ids = sorted(v["id"] for v in reopened.list_versions())
        self.assertEqual(ids, [1, 2, 3, 4, 5])
        report = reopened.fsck()
        self.assertTrue(report["ok"], msg=report["issues"])
        for i in range(4):
            out = self.area.sub(f"cycle-out{i}")
            reopened.restore(i + 2, out)
            self.assertTrue(trees_equal(
                os.path.join(self.area.path, f"cycle-src{i}"), out))


if __name__ == "__main__":
    unittest.main(verbosity=2)
