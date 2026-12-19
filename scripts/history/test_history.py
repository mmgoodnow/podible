"""Run with python3 -B -m unittest discover -s scripts/history."""

import io
import json
import re
import shutil
import subprocess
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from datetime import date, timedelta
from unittest.mock import call, patch

import server
import acceptance
import consolidation


class AcceptanceTest(unittest.TestCase):
    def test_journey_evidence_is_specific_to_each_family_and_scenario(self):
        scenario = next(iter(consolidation.SCENARIOS.values()))
        rows = consolidation.journey_rows({
            f"{consolidation.JOURNEYS}#movie: {scenario}": "passed",
            f"{consolidation.JOURNEYS}#book: {scenario}": "failed",
        })
        self.assertEqual(len(rows), 7)
        self.assertEqual(rows[-1]["label"], "Protect seeds before retirement")
        self.assertEqual(rows[-1]["states"], dict.fromkeys(consolidation.FAMILIES, "missing"))
        self.assertEqual(rows[0]["states"], {"movie": "passed", "book": "failed",
                                           "TV pack": "missing", "synthetic album": "missing"})
        self.assertEqual(rows[1]["label"], "Find a late replacement")
        self.assertEqual(rows[1]["states"], dict.fromkeys(consolidation.FAMILIES, "missing"))

    def test_all_requirements_have_executable_scenarios(self):
        rows = acceptance.contract()
        self.assertEqual(len(rows), 51)
        for row in rows:
            for key in row["checks"] + row["proof"]:
                self.assertTrue((acceptance.ROOT / "test" / key.split("#", 1)[0]).is_file(), key)

    def test_proof_requires_shared_path_tests_and_closed_gaps(self):
        row = dict(checks=["a"], proof=[], remaining="prove restart")
        def state(results):
            return acceptance.evaluate([row], results)[0]["status"]
        self.assertEqual(state({"a": "passed"}), "partial")
        row["proof"] = ["b"]
        self.assertEqual(state({"a": "passed"}), "missing")
        self.assertEqual(state({"a": "failed"}), "failed")
        self.assertEqual(state({"a": "passed", "b": "passed"}), "partial")
        row["remaining"] = ""
        self.assertEqual(state({"a": "passed", "b": "passed"}), "proven")
        self.assertEqual(state({"a": "passed", "b": "failed"}), "failed")

    def test_exact_identity_and_skipped_assertions(self):
        xml = io.StringIO("""<testsuite>
          <testcase file="test/other" name="one" assertions="4"/>
          <testcase file="test/a" name="one" assertions="0"/>
          <testcase file="test/a" name="two"><skipped/></testcase>
          <testcase file="test/a" name="three"><failure/></testcase>
          <testcase file="test/a" name="four" assertions="1"/>
        </testsuite>""")
        expected = {"a#one":"missing", "a#two":"missing", "a#three":"failed", "a#four":"passed"}
        self.assertEqual(acceptance.outcomes(xml, expected), expected)

    def test_only_exact_tree_gets_evidence_and_preserves_its_contract(self):
        rows = acceptance.contract()
        with TemporaryDirectory() as tmp, patch.object(acceptance, "STORE", Path(tmp)):
            acceptance.save("first", rows, {})
            rows[0]["requirement"] = "changed"
            acceptance.save("second", rows, {})
            report = server.matrix({"data": [{"commit":["sha","date","title",tree]}
                                            for tree in ("first","second","unmeasured")]})
            self.assertEqual(set(report["runs"]), {"first","second"})
            first = report["runs"]["first"]["contract"]
            self.assertNotEqual(first, report["runs"]["second"]["contract"])
            self.assertNotEqual(report["contracts"][first][0]["requirement"], "changed")


class FileBurndownTest(unittest.TestCase):
    def test_groups_by_week_end_and_keeps_the_partial_week(self):
        days = [{"date": (date(2026, 1, 16) + timedelta(days=i)).isoformat()} for i in range(18)]
        matrices = [
            ("src/example.ts", [[10, 7, 4], [0, 6, 5], [0, 0, 2]]),
            ("test/example.ts", [[0, 0, 0], [0, 0, 0], [0, 0, 8]]),
        ]
        files = server.file_burndown(days, matrices)
        self.assertEqual(files["dates"], ["2026-01-22", "2026-01-29", "2026-02-02"])
        self.assertEqual(files["entries"], [
            {"path": "src/example.ts", "cohorts": {"2026-01": [10, 13, 9], "2026-02": [0, 0, 2]}},
            {"path": "test/example.ts", "cohorts": {"2026-02": [0, 0, 8]}},
        ])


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


class ArchitectureTest(unittest.TestCase):
    def test_independent_of_behavior_and_never_inherited(self):
        with TemporaryDirectory() as tmp, patch.object(acceptance, "STORE", Path(tmp)):
            audit = dict(tree="first",rows=[{"pass":False}])
            for tree in ["first","second"]:
                (Path(tmp) / (tree + ".architecture.json")).write_text(json.dumps(audit))
            report = server.matrix({"data":[{"commit":["sha","date","title",tree]}
                                             for tree in ("first","second","third")]})
            self.assertEqual(report["runs"], {})
            self.assertEqual(report["audits"], {"first":audit})

    def test_retirement_detects_renamed_controller(self):
        original = "async function run() {" + "".join(
            "if (valid(item)) await start(item," + str(i) + ");" for i in range(40)) + "}"
        moved = original.replace("item","work").replace("run","renamed")
        self.assertGreaterEqual(len(consolidation.blocks(original) & consolidation.blocks(moved)), 3)

    def test_baseline_must_fail_every_retirement(self):
        if subprocess.run(["git","cat-file","-e",consolidation.BASE], capture_output=True).returncode:
            self.skipTest("requires deployed baseline")
        self.assertEqual(consolidation.sizes(consolidation.BASE), {"app":83421,"tests":86904})
        self.assertEqual([r["pass"] for r in consolidation.retirements(consolidation.BASE)], [False]*4)

    @unittest.skipUnless(shutil.which("cloc") and shutil.which("bun"), "needs cloc and Bun")
    def test_first_parent_graph_and_cached_counts(self):
        sha = "83b6bde0"
        if subprocess.run(["git", "cat-file", "-e", sha + "^"], capture_output=True).returncode:
            self.skipTest("requires the December history")
        with TemporaryDirectory() as tmp:
            cmd = ["bun", str(server.HERE / "architecture.cjs"), sha, str(Path(tmp) / "blobs.json")]
            report = json.loads(subprocess.check_output(cmd))
            self.assertEqual(report, json.loads(subprocess.check_output(cmd)))
        first, = report["data"]
        self.assertEqual(sum(first["loc"]), 57609)
        self.assertEqual(len(first["entered"]), 2)
        self.assertEqual(len(first["added"]), len(report["links"]))
        self.assertTrue(all(a != b for a, b, *_ in report["links"]))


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
