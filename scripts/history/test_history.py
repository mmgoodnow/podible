"""Run with python3 -B -m unittest discover -s scripts/history."""

import re
import unittest
from unittest.mock import call, patch

import server


class SourceSelectionTest(unittest.TestCase):
    def test_app_and_tests_are_disjoint(self):
        for pattern, files in [
            (server.APP, ["server.ts", "src/test-request.ts", "packages/video/model.ts",
                          "web/src/main.tsx", "web/src/style.css", "src/db/catalog.sql",
                          "tvos/PodibleTV/BrowseView.swift"]),
            (server.TESTS, ["test/browser/login.ts", "test/unit/content-rail.test.tsx",
                            "test/fixtures/module.js", "tvos/TransportTests/ClientTests.swift"]),
            (None, ["scripts/history/charts.js", "packages/video/package.json",
                    "web/README.md", "test/lab/compose.yml", "docs/demo.html"]),
        ]:
            for path in files:
                with self.subTest(path=path):
                    matches = [p for p in (server.APP, server.TESTS) if re.match(p, path)]
                    self.assertEqual(matches, [pattern] if pattern else [])


class PollingTest(unittest.TestCase):
    def test_only_analyze_changes_to_main(self):
        history = server.History()
        with patch("server.git", side_effect=["a", "a", "b"]) as git, \
             patch("server.analyze", side_effect=lambda sha: {"sha": sha}) as analyze:
            for _ in range(3):
                history.refresh()
            self.assertEqual(git.call_args_list, [
                call("rev-parse", "--verify", "refs/heads/main^{commit}")
            ] * 3)
            self.assertEqual(analyze.call_args_list, [call("a"), call("b")])
            self.assertEqual(history.report["sha"], "b")

    def test_retry_failed_analysis_without_losing_the_previous_report(self):
        history = server.History()
        history.report = {"sha": "a"}
        with patch("server.git", return_value="b"), patch("traceback.print_exc"), \
             patch("server.analyze", side_effect=[RuntimeError(), {"sha": "b"}]):
            history.refresh()
            self.assertEqual(history.report["sha"], "a")
            self.assertIn("retrying", history.status)
            history.refresh()
            self.assertEqual(history.report["sha"], "b")
            self.assertEqual(history.status, "Watching main")
