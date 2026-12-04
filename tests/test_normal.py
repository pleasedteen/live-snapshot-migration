"""Normal lifecycle tests and the deduplication / read-volume budget."""

import os
import random
import unittest

from tests.helpers import (
    CHUNK_SIZE,
    TempArea,
    make_repo,
    make_tree,
    reset_counters,
    trees_equal,
)


class TestNormalOperations(unittest.TestCase):
    def setUp(self):
        self.area = TempArea()
        self.src = self.area.sub("src")
        make_tree(self.src, {
            "a.txt": b"hello world\n",
            "sub/b.bin": os.urandom(4096),
            "sub/deep/c.txt": b"nested",
            "link": ("symlink", "a.txt"),
        })
        os.chmod(os.path.join(self.src, "sub", "b.bin"), 0o700)
        self.repo = make_repo(self.area, "repo", data_dir="disk1")

    def tearDown(self):
        self.area.cleanup()

    def test_save_list_restore_roundtrip(self):
        v1 = self.repo.save(self.src, label="first")
        v2 = self.repo.save(self.src, label="second")
        self.assertEqual(v1["id"], 1)
        self.assertEqual(v2["id"], 2)
        listed = self.repo.list_versions()
        self.assertEqual([v["id"] for v in listed], [1, 2])
        self.assertEqual(listed[0]["label"], "first")

        out = self.area.sub("out")
        got = self.repo.restore(1, out)
        self.assertEqual(got["id"], 1)
        self.assertTrue(trees_equal(self.src, out))
        # Permissions survive.
        self.assertEqual(
            os.stat(os.path.join(out, "sub", "b.bin")).st_mode & 0o777, 0o700
        )
        # Symlinks survive.
        self.assertTrue(os.path.islink(os.path.join(out, "link")))
        self.assertEqual(os.readlink(os.path.join(out, "link")), "a.txt")

    def test_restore_latest_and_unknown_version(self):
        self.repo.save(self.src)
        self.repo.save(self.src)
        out = self.area.sub("out")
        self.assertEqual(self.repo.restore("latest", out)["id"], 2)
        with self.assertRaises(Exception):
            self.repo.restore(99, self.area.sub("nope"))

    def test_delete_and_gc_reclaims_space(self):
        v1 = self.repo.save(self.src)
        unique = self.area.sub("unique")
        make_tree(unique, {"only_here.bin": os.urandom(200_000)})
        v2 = self.repo.save(unique)

        before = self.repo.store.reclaimed_space()
        self.repo.delete_version(v2["id"])
        # Deletion is logical first; objects of other versions stay intact.
        still_ok = self.area.sub("still-ok")
        self.repo.restore(v1["id"], still_ok)
        self.assertTrue(trees_equal(self.src, still_ok))
        report = self.repo.gc()
        after = self.repo.store.reclaimed_space()
        self.assertGreater(report["freed_bytes"], 0)
        self.assertLess(after, before)
        # Deleted versions are hidden but still recorded.
        ids = [v["id"] for v in self.repo.list_versions()]
        self.assertNotIn(v2["id"], ids)
        self.assertIn(v2["id"],
                      [v["id"] for v in self.repo.list_versions(include_deleted=True)])

    def test_reopen_persists_state(self):
        from snaprepo import open_repo
        v = self.repo.save(self.src, label="persist-me")
        del self.repo
        reopened = open_repo(os.path.join(self.area.path, "repo"))
        self.assertEqual([x["id"] for x in reopened.list_versions()], [v["id"]])
        out = self.area.sub("reopened-out")
        reopened.restore("latest", out)
        self.assertTrue(trees_equal(self.src, out))

    def test_empty_directory_snapshot(self):
        empty = self.area.sub("empty")
        v = self.repo.save(empty)
        self.assertEqual(v["num_files"], 0)
        out = self.area.sub("empty-out")
        self.repo.restore(v["id"], out)
        self.assertTrue(os.path.isdir(out))


class TestDeduplicationBudget(unittest.TestCase):
    """The headline performance contract from the spec."""

    def setUp(self):
        self.area = TempArea()
        self.repo = make_repo(self.area, "repo", data_dir="disk1")
        self.src = self.area.sub("src")
        # Incompressible 16 MiB file.
        rng = random.Random(42)
        self.data = bytes(rng.getrandbits(8) for _ in range(16 * 1024 * 1024))
        self.big = os.path.join(self.src, "big.bin")
        with open(self.big, "wb") as fh:
            fh.write(self.data)

    def tearDown(self):
        self.area.cleanup()

    def test_4kib_edit_costs_under_1mib_new_payload(self):
        self.repo.save(self.src, label="v1")
        after_v1 = self.repo.store.reclaimed_space()

        # Mutate one contiguous 4 KiB region near the middle.
        offset = 8 * 1024 * 1024
        edited = bytearray(self.data)
        for i in range(offset, offset + 4096):
            edited[i] ^= 0x5A
        with open(self.big, "wb") as fh:
            fh.write(edited)

        reset_counters(self.repo)
        self.repo.save(self.src, label="v2")
        new_payload = self.repo.store.bytes_written
        store_growth = self.repo.store.reclaimed_space() - after_v1

        # At most two 64 KiB blocks + a small manifest.
        self.assertLessEqual(new_payload, 2 * CHUNK_SIZE + 8192)
        self.assertLess(new_payload, 1 * 1024 * 1024)
        self.assertLess(store_growth, 1 * 1024 * 1024)

    def test_restore_read_volume_independent_of_history(self):
        sizes = []
        for i in range(6):
            # Each version changes a different region -> distinct blocks.
            edited = bytearray(self.data)
            edited[i * 1000] ^= 0x01
            with open(self.big, "wb") as fh:
                fh.write(edited)
            self.repo.save(self.src, label=f"v{i}")

        # Restore v1. It must read roughly one version's payload, not all six.
        reset_counters(self.repo)
        out1 = self.area.sub("out-v1")
        self.repo.restore(1, out1)
        read_for_v1 = self.repo.store.bytes_read
        self.assertLessEqual(read_for_v1, 16 * 1024 * 1024 + 64 * 1024)
        sizes.append(read_for_v1)

        # Restore again after more history existed; same order of magnitude.
        reset_counters(self.repo)
        out6 = self.area.sub("out-v6")
        self.repo.restore(6, out6)
        read_for_v6 = self.repo.store.bytes_read
        self.assertLess(abs(read_for_v6 - read_for_v1), 256 * 1024)

    def test_identical_content_adds_no_payload(self):
        self.repo.save(self.src)
        before = self.repo.store.reclaimed_space()
        reset_counters(self.repo)
        self.repo.save(self.src)
        self.assertEqual(self.repo.store.bytes_written, 0)
        self.assertEqual(self.repo.store.reclaimed_space(), before)


def _restored(area, name):
    return os.path.join(area.path, name)


if __name__ == "__main__":
    unittest.main(verbosity=2)
