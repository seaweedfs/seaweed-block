"""Controls for the complete unit-package partition, independent of scheduling."""
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCRIPT = Path(__file__).with_name("unit-test-shards.py")
MODULE = "example.invalid/product"
REQUIRED = ["core/storage", "core/frontend/durable", "core/frontend/chunkstore", "cmd/sw-block",
            "core/geometry", "internal/buildinfo", "core/recovery", "core/replication", "core/transport"]


class UnitShardTests(unittest.TestCase):
    def run_plan(self, packages, directory):
        return subprocess.run([sys.executable, str(SCRIPT), MODULE, str(directory)],
                              input="\n".join(packages), text=True, capture_output=True)

    def packages(self):
        return [MODULE + "/" + p for p in REQUIRED +
                ["core/host/master", "core/authority", "internal/newpackage", "core/storage/child"]]

    def test_every_package_has_exactly_one_default_shard(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            result = self.run_plan(self.packages(), root)
            self.assertEqual(result.returncode, 0, result.stderr)
            shards = {name: (root / (name + ".txt")).read_text().splitlines()
                      for name in ("u1", "u2", "u3", "u4")}
            self.assertEqual(shards["u1"], [MODULE + "/core/storage"])
            self.assertEqual(shards["u2"], [MODULE + "/core/frontend/durable"])
            self.assertEqual(shards["u3"], [MODULE + "/cmd/sw-block", MODULE + "/core/frontend/chunkstore"])
            flat = [p for group in shards.values() for p in group]
            self.assertCountEqual(flat, self.packages())
            self.assertEqual(len(flat), len(set(flat)))
            for package in ("core/host/master", "core/authority", "internal/newpackage", "core/storage/child"):
                self.assertIn(MODULE + "/" + package, shards["u4"])
            first = {p.name: p.read_bytes() for p in root.iterdir()}
            self.assertEqual(self.run_plan(list(reversed(self.packages())), root).returncode, 0)
            self.assertEqual({p.name: p.read_bytes() for p in root.iterdir()}, first)

    def test_tagged_steps_keep_their_existing_package_sets(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.assertEqual(self.run_plan(self.packages(), root).returncode, 0)
            for name, expected in {
                "u5-lab": ["core/geometry", "core/frontend/durable", "internal/buildinfo", "core/storage"],
                "u5-v3": ["core/frontend/durable", "core/recovery", "core/replication", "core/transport"],
            }.items():
                self.assertCountEqual((root / (name + ".txt")).read_text().splitlines(),
                                      [MODULE + "/" + p for p in expected])

    def test_bad_or_incomplete_input_is_refused_before_writing_a_plan(self):
        cases = [[], self.packages() + [self.packages()[0]],
                 self.packages() + ["example.invalid/foreign/core/storage"],
                 [p for p in self.packages() if p != MODULE + "/core/storage"]]
        for packages in cases:
            with self.subTest(packages=packages), tempfile.TemporaryDirectory() as tmp:
                out = Path(tmp) / "plan"
                result = self.run_plan(packages, out)
                self.assertEqual(result.returncode, 2)
                self.assertFalse(out.exists())


if __name__ == "__main__":
    unittest.main()
