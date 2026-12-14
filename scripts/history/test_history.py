"""Run with python3 -B -m unittest discover -s scripts/history."""

import unittest
from unittest.mock import call, patch

import server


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
