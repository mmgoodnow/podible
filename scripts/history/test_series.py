"""Run with python3 -B -m unittest discover -s scripts/history -p test_series.py."""

import io
import json
import os
import shutil
import subprocess
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import acceptance
import application
import application_series as series
import consolidation


class SeriesTest(unittest.TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.home = Path(tmp.name)
        self.path = self.home / ".cache/podible-history/application-series-v1.json"
        self.metrics = dict.fromkeys(application.METRICS, 1)

    def test_resume_only_valid_trees_from_this_algorithm(self):
        a, b = "a" * 40, "b" * 40
        series.save(self.path, "v1", {a: self.metrics, b: dict(self.metrics, workerKinds=True)})
        self.assertEqual(series.load(self.path, "v2"), {})
        with patch.object(series, "fingerprint", return_value="v1"), redirect_stdout(io.StringIO()), \
             patch.object(series, "revisions", return_value={a: "one", b: "two"}), \
             patch.object(series, "measure", return_value=self.metrics) as measure:
            series.backfill(self.path)
            series.backfill(self.path)
            measure.assert_called_once_with(b)
        self.assertEqual(series.load(self.path, "v1"), {a: self.metrics, b: self.metrics})

    def test_probe_failures_leave_gaps_and_repeated_failures_stop(self):
        commits = {c * 40: c for c in "abcd"}

        def probe(tree):
            if tree == "a" * 40:
                return self.metrics
            raise subprocess.CalledProcessError(1, ["bun", "probe"])

        with patch.object(series, "fingerprint", return_value="v1"), redirect_stdout(io.StringIO()), \
             patch.object(series, "revisions", return_value=commits), redirect_stderr(io.StringIO()) as log, \
             patch.object(series, "measure", probe):
            with self.assertRaises(subprocess.CalledProcessError):
                series.backfill(self.path)
            with self.assertRaisesRegex(RuntimeError, "All requested measurements failed"):
                series.backfill(self.path, limit=2)
        self.assertIn("Skipping b", log.getvalue())
        self.assertEqual(series.load(self.path, "v1"), {"a" * 40: self.metrics})

    @unittest.skipUnless(shutil.which("cloc") and shutil.which("bun"), "needs cloc and Bun")
    def test_optional_cache_joins_only_exact_trees_without_changing_commit(self):
        ref = "83b6bde0"
        if subprocess.run(["git", "cat-file", "-e", ref + "^"], capture_output=True).returncode:
            self.skipTest("requires the December history")
        sha, day, tree, time, title = consolidation.git(
            "show", "-s", "--format=%H%n%as%n%T%n%ct%n%s", ref).splitlines()

        def point():
            cmd = ["bun", acceptance.HERE / "architecture.cjs", ref, self.home / "blobs.json"]
            raw = subprocess.check_output(cmd, env=dict(os.environ, HOME=str(self.home)))
            return json.loads(raw)["data"][0]

        original = point()
        self.assertEqual(original["commit"], [sha, day, title, tree])
        self.assertEqual(original["committedAt"], int(time))
        self.assertNotIn("structural", original)
        version = series.fingerprint()
        series.save(self.path, "stale", {tree: self.metrics})
        self.assertEqual(point(), original)
        series.save(self.path, version, {sha: self.metrics, tree: dict(self.metrics, score=1)})
        self.assertEqual(point(), original)
        series.save(self.path, version, {tree: self.metrics})
        self.assertEqual(point(), dict(original, structural=self.metrics))
        self.path.write_text("{")
        self.assertEqual(point(), original)
