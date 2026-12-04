"""Concurrency tests: parallel processes and threads on one repository."""

import json
import os
import subprocess
import sys
import unittest
from concurrent.futures import ThreadPoolExecutor

from tests.helpers import (
    TempArea,
    make_repo,
    make_tree,
    run_worker,
    trees_equal,
)


class TestConcurrency(unittest.TestCase):
    def setUp(self):
        self.area = TempArea()
        self.repo = make_repo(self.area, "repo", data_dir="disk1")

    def tearDown(self):
        self.area.cleanup()

    def test_four_processes_save_distinct_trees(self):
        trees = []
        for i in range(4):
            d = self.area.sub(f"src{i}")
            make_tree(d, {
                f"file{i}.txt": f"content-{i}\n".encode() * 2000,
                "common.bin": os.urandom(50_000),
            })
            trees.append(d)

        procs = []
        outputs = []
        for i, d in enumerate(trees):
            marker = os.path.join(self.area.path, f"marker-{i}")
            cmd = [sys.executable, "-I",
                   os.path.join(os.path.dirname(__file__), "worker.py"),
                   "save",
                   os.path.join(self.area.path, "repo"), d,
                   f"p{i}", marker]
            procs.append(subprocess.Popen(
                cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True))
        for p in procs:
            out, err = p.communicate(timeout=60)
            self.assertEqual(p.returncode, 0, msg=err)
            outputs.append(json.loads(out.strip()))

        versions = self.repo.list_versions()
        self.assertEqual(len(versions), 4)
        labels = sorted(v["label"] for v in versions)
        self.assertEqual(labels, ["p0", "p1", "p2", "p3"])
        # Every version is restorable with exactly its own content.
        for i, d in enumerate(trees):
            ver = next(v for v in versions if v["label"] == f"p{i}")
            out_dir = self.area.sub(f"out{i}")
            self.repo.restore(ver["id"], out_dir)
            self.assertTrue(trees_equal(d, out_dir))

    def test_parallel_threaded_saves_are_complete(self):
        dirs = []
        for i in range(8):
            d = self.area.sub(f"tsrc{i}")
            make_tree(d, {f"f{i}": bytes([i]) * 30_000})
            dirs.append(d)

        def save_one(pair):
            i, d = pair
            from snaprepo import open_repo
            repo = open_repo(os.path.join(self.area.path, "repo"))
            return repo.save(d, label=f"t{i}")["id"]

        with ThreadPoolExecutor(max_workers=8) as pool:
            ids = list(pool.map(save_one, enumerate(dirs)))
        self.assertEqual(sorted(ids), list(range(1, 9)))
        self.assertEqual(len(self.repo.list_versions()), 8)
        report = self.repo.fsck()
        self.assertTrue(report["ok"], msg=report["issues"])

    def test_gc_waits_for_restore_and_keeps_payload_readable(self):
        big = self.area.sub("big-src")
        make_tree(big, {"big.bin": os.urandom(300_000)})
        v = self.repo.save(big)["id"]

        restore_dir = self.area.sub("concurrent-restore")
        errors = []

        def restore():
            try:
                self.repo.restore(v, restore_dir)
            except Exception as exc:  # pragma: no cover - failure path
                errors.append(exc)

        def gc():
            # The shared/exclusive locks serialize this against restore;
            # either it runs first or waits, but it must never remove
            # payload the restore needs.
            return self.repo.gc()

        with ThreadPoolExecutor(max_workers=2) as pool:
            f1 = pool.submit(restore)
            f2 = pool.submit(gc)
            f1.result(timeout=60)
            f2.result(timeout=60)
        self.assertFalse(errors)
        self.assertTrue(trees_equal(big, restore_dir))
        # Restoring again still works after GC actually ran.
        again = self.area.sub("restore-after-gc")
        self.repo.restore(v, again)
        self.assertTrue(trees_equal(big, again))

    def test_cli_and_api_share_locks(self):
        d = self.area.sub("cli-src")
        make_tree(d, {"x": b"y" * 1000})
        r = run_worker("save",
                       os.path.join(self.area.path, "repo"), d, "cli",
                       os.path.join(self.area.path, "never-created"))
        self.assertEqual(r.returncode, 0, msg=r.stderr)
        self.assertTrue(json.loads(r.stdout)["ok"])
        self.assertEqual(self.repo.list_versions()[0]["label"], "cli")


if __name__ == "__main__":
    unittest.main(verbosity=2)
