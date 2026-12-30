"""Run with python3 -B -m unittest discover -s scripts/history."""

import io
import json
import re
import shutil
import subprocess
from contextlib import contextmanager
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from datetime import date, timedelta
from unittest.mock import call, patch

import server
import acceptance
import consolidation


class AcceptanceTest(unittest.TestCase):
    def test_only_applicable_journeys_count_and_absence_never_passes(self):
        blank = consolidation.coverage_rows({})
        self.assertEqual(consolidation.applicable(blank), ["missing"] * 21)
        self.assertEqual(sum(len(row["reasons"]) for row in blank), 3)
        cleanup = next(row for row in blank if row["label"] == "Recover disk cleanup")
        self.assertEqual(cleanup["states"], dict.fromkeys(consolidation.FAMILIES, "missing"))
        for row in blank:
            for family, reason in row["reasons"].items():
                self.assertTrue(reason)
                self.assertEqual(row["states"][family], "inapplicable")
        key = consolidation.COVERAGE + "#movie: " + blank[0]["scenario"]
        rows = consolidation.coverage_rows({key:"failed"})
        self.assertEqual(rows[0]["states"]["movie"], "failed")
        self.assertEqual(consolidation.applicable(rows).count("missing"), 20)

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
    def test_boundary_contract_only_applies_to_new_measurements(self):
        current = [key for key in consolidation.EXPECTED if key.startswith("BD")]
        self.assertEqual(current, [f"BD{i:02}" for i in range(1, 17)])
        writers = [key for key in consolidation.EXPECTED if key.startswith("WR")]
        self.assertEqual(writers, [f"WR{i:02}" for i in range(1, 11)])
        with TemporaryDirectory() as tmp, patch.object(acceptance, "STORE", Path(tmp)):
            audits = {}
            for tree, ids in (("baseline", current[:8]), ("previous", current[:14]),
                              ("preports", current + writers[:6]), ("new", current + writers)):
                rows = [{"id": key, "label": key, "detail": tree, "pass": key != "BD09"} for key in ids]
                audit = dict(tree=tree, rows=rows, contract=tree)
                audits[tree] = audit
                (Path(tmp) / (tree + ".architecture.json")).write_text(json.dumps(audit))
            report = server.matrix({"data": [{"commit": ["sha", "date", "title", tree]}
                                             for tree in ("baseline", "previous", "preports", "new", "unmeasured")]})
            self.assertEqual(report["audits"], audits)

    @contextmanager
    def archive(self, rev):
        # Do not import workspace packages via node_modules/@podible: they
        # can change or disappear independently of the archived controllers.
        root = acceptance.ROOT
        if subprocess.run(["git","cat-file","-e",rev], cwd=root, capture_output=True).returncode:
            self.skipTest(f"requires {rev} history")
        with TemporaryDirectory() as tmp:
            archived = Path(tmp).resolve()
            archive = subprocess.check_output(["git","archive",rev], cwd=root)
            subprocess.run(["tar","-xf","-"], input=archive, cwd=archived, check=True)
            modules = archived / "node_modules"
            modules.mkdir()
            for dep in (root / "node_modules").iterdir():
                if dep.name != "@podible":
                    (modules / dep.name).symlink_to(dep)
            # Old controllers import Kysely directly, before it moved to the database workspace.
            if not (modules / "kysely").exists():
                kysely = root / "packages/database/node_modules/kysely"
                (modules / "kysely").symlink_to(kysely.resolve(strict=True))
            (modules / "@podible").symlink_to(archived / "packages")
            # Keep the mutation controls on the probe suite from the application
            # baseline. Later probes require fixtures these workers never had.
            probes = "520b5ff3fca4a65389c847bd66e785545f199426"
            for name in ("journeys.test.ts", "trace-preload.ts", "execution.ts", "upgrade.ts"):
                probe = subprocess.check_output(["git", "show", f"{probes}:test/architecture/{name}"],
                                                cwd=root, text=True)
                # These controls predate the formats extraction. Bind the probe
                # to the job names from the archived tree, never the checkout.
                if not (archived / "packages/application/package.json").exists():
                    probe = probe.replace('from "@podible/application/formats"', 'from "../../src/media/formats"')
                (archived / "test/architecture" / name).write_text(probe)
            yield archived

    def test_pre_consolidation_execution(self):
        with self.archive("fd606443") as archived:
            rows, journeys = consolidation.execution(archived)
            self.assertTrue(all(state == "passed" for row in journeys for state in row["states"].values()))
            checks = {row["id"]:row for row in rows}
            self.assertTrue(all(checks[f"EX0{i}"]["pass"] for i in range(1,5)))
            for key in ("CT02", "CT03"):
                self.assertIs(checks[key]["pass"], False)
                self.assertIn("synthetic album", checks[key]["detail"])
                self.assertNotIn("not executed", checks[key]["detail"])
            self.assertIs(checks["CT01"]["pass"], True, checks["CT01"]["detail"])
            self.assertIs(checks["CT04"]["pass"], False)
            self.assertIs(checks["CT05"]["pass"], False)

            worker = archived / "src/worker/acquisition-operation.ts"
            worker.rename(worker.with_name("original-acquisition.ts"))
            shutil.copyfile(consolidation.HERE / "alternate-runner.ts", worker)
            with TemporaryDirectory() as out:
                traced, traces = consolidation.trace_journeys(archived, out)
                self.assertEqual(len(traces), 8)
                self.assertTrue(all(state == "passed" for row in traced[:2] for state in row["states"].values()))
                mutant = consolidation.execution_rows({}, journeys, traced, traces, archived=True)
                dispatch = next(row for row in mutant if row["id"] == "CT01")
                self.assertIs(dispatch["pass"], False)
                self.assertIn("generators (synthetic album):", dispatch["detail"])

    def test_durable_authorities_and_split_promotion(self):
        def probe():
            with TemporaryDirectory() as out:
                traced, traces = consolidation.trace_journeys(archived, out)
            self.assertEqual(len(traces), 8)
            self.assertTrue(all(state == "passed" for row in traced[:2] for state in row["states"].values()))
            checks = {row["id"]: row for row in consolidation.execution_rows({}, [], traced, traces, archived=True)}
            for i in range(1, 7):
                row = checks[f"CT{i:02}"]
                self.assertIs(row["pass"], True, row["detail"])
            for key in ("CT07", "CT08"):
                self.assertIs(checks[key]["pass"], False)
                self.assertNotIn("not executed", checks[key]["detail"])
            for scenario in ("saved", "late"):
                def paths(family, effect):
                    return consolidation.authority_paths(traces[family, scenario], effect)
                for effect in ("register", "assign", "pair"):
                    self.assertNotEqual(paths("synthetic album", effect), paths("movie", effect))
                self.assertNotEqual(paths("book", "activate"), paths("movie", "activate"))
                yield paths("synthetic album", "activate"), paths("movie", "activate")

        with self.archive("9d2870b3") as archived:
            # At this revision only book bypasses the guarded promotion. Split
            # registered from movie without changing the leaf writer or result.
            for album, movie in probe():
                self.assertEqual(album, movie)
            versions = archived / "packages/lifecycle/versions.ts"
            source = versions.read_text()
            start = source.index("  promote(version:")
            end = source.index("\n  }", start) + 4
            clone = source[start:end].replace("  promote(", "  alternate(", 1)
            versions.write_text(source[:end] + "\n" + clone + source[end:])
            store = archived / "packages/lifecycle/store.ts"
            self.assertEqual(store.read_text().count("versions.promote("), 1)
            store.write_text(store.read_text().replace("versions.promote(", "versions.alternate("))
            for album, movie in probe():
                self.assertNotEqual(album, movie)
                self.assertEqual(album[0].split(" > ")[-1], movie[0].split(" > ")[-1])

    def test_forwarders_and_incomplete_writes_are_not_authority(self):
        write = dict(path=["wrapper", "decision", "leaf"], guards=[None, 1, None], driven=True, complete=True)
        self.assertEqual(consolidation.authority_paths({"activate":[write]}, "activate"), ("decision > leaf",))
        for bad in (dict(complete=False), dict(driven=False), dict(guards=[None, None, 2])):
            with self.assertRaises(ValueError):
                consolidation.authority_paths({"activate":[write, {**write, **bad}]}, "activate")
        admission = {effect:[dict(write, driven=False)] for effect in consolidation.ADMISSION}
        admission["link"] = [dict(write, driven=False, guards=[None, 2, None])]
        with self.assertRaises(ValueError):
            consolidation.authority_paths(admission, "reserve")

    def test_current_trace_requires_a_shared_reducer_inside_the_driver(self):
        states = [{"states": dict.fromkeys(consolidation.ROUTES, "passed")}] * 2
        traces = {(family, scenario): {
            "drive": [{"path": ["dispatch"], "driven": True}],
            "reduce": [{"path": ["driver", "step"], "driven": True}],
        } for family in consolidation.ROUTES for scenario in ("saved", "late")}

        def result():
            rows = consolidation.execution_rows({}, [], states, traces)
            return next(row for row in rows if row["id"] == "CT01")["pass"]

        self.assertIs(result(), True)
        recording = traces["synthetic album", "late"]
        recording["reduce"][0]["driven"] = False
        self.assertIs(result(), False)
        recording["reduce"] = [{"path": ["driver", "alternate"], "driven": True}]
        self.assertIs(result(), False)
        recording.pop("reduce")
        self.assertIs(result(), False)

    def test_unknown_execution_does_not_count_as_failure(self):
        checks = consolidation.execution_rows({}, [], [], {})
        self.assertTrue(all(row["pass"] is None for row in checks))
        with TemporaryDirectory() as tmp, patch.object(acceptance, "STORE", Path(tmp)):
            audit = dict(tree="exact", rows=checks)
            (Path(tmp) / "exact.architecture.json").write_text(json.dumps(audit))
            report = server.matrix({"data":[{"commit":["sha","date","title","exact"]}]})
            self.assertEqual(report["audits"]["exact"], audit)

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


if __name__ == "__main__":
    unittest.main()
