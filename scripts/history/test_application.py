"""Run with python3 -B -m unittest discover -s scripts/history -p test_application.py."""

import io
import json
import os
import subprocess
import unittest
from contextlib import redirect_stdout
from functools import partial
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import acceptance
import application
import consolidation


class ContractTest(unittest.TestCase):
    def test_simplification_requires_both_discovery_and_provider_evidence_and_fixed_budget(self):
        data = application.contract()
        checks = data["phases"][-1]["checks"]
        self.assertEqual([c["id"] for c in checks], ["S1", "S2", "S3", "S4", "S5"])
        with patch.object(application, "CONTRACT") as file:
            for key in ("appLines", "minimumRemoved"):
                file.read_text.return_value = json.dumps(dict(data, simplification={**data["simplification"], key: 1}))
                with self.assertRaises(ValueError):
                    application.contract()
            for check in checks:
                key = check["proof"].pop()
                file.read_text.return_value = json.dumps(data)
                with self.assertRaises(ValueError):
                    application.contract()
                check["proof"].append(key)

    def test_a4_keeps_both_suites_and_rejects_substitutions(self):
        data = application.contract()
        checks = data["phases"][3]["checks"]
        with patch.object(application, "CONTRACT") as file:
            for check in checks:
                keys = check["proof"]
                self.assertCountEqual([key.partition("#")[0] for key in keys],
                                      ["architecture/application-families.test.ts"] * 2 +
                                      ["architecture/application-integration.test.ts"] * 2)
                other = f"architecture/other.test.ts#{check['id']} unrelated"
                for bad in (keys[:2], keys[2:], keys[:-1], keys[:-1] + [other], keys[:-1] + [keys[-2]]):
                    with self.subTest(bad=bad), self.assertRaises(ValueError):
                        check["proof"] = bad
                        file.read_text.return_value = json.dumps(data)
                        application.contract()
                check["proof"] = keys

    def test_pinned_ids_and_distinct_dedicated_proof_pairs(self):
        data = application.contract()
        phase = data["phases"][0]
        first, second = phase["checks"][0]["proof"]
        other = "architecture/recovery.test.ts#A1.1 another case"
        with patch.object(application, "CONTRACT") as file:
            check = phase["checks"][0]
            for bad in (dict(id="A1.2"), dict(state="passed"), dict(zero=["unknown"]),
                        dict(proof=[]), dict(proof=[first]), dict(proof=[first, first]),
                        dict(proof=[first, second, other]), dict(proof=[first, application.GUARD]),
                        dict(proof=[first, "unit/old.test.ts#A1.1 existing"]),
                        dict(proof=[first, "architecture/old.test.ts#unrelated"]),
                        dict(proof=[first, "architecture/other.test.ts#A1.10 different"])):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    phase["checks"][0] = {**check, **bad}
                    file.read_text.return_value = json.dumps(data)
                    application.contract()
            phase["checks"][0] = dict(check, proof=[first, other])
            file.read_text.return_value = json.dumps(data)
            self.assertEqual(application.contract(), data)
            phase["checks"].pop()
            file.read_text.return_value = json.dumps(data)
            with self.assertRaises(ValueError):
                application.contract()
            file.read_text.side_effect = FileNotFoundError
            with self.assertRaises(FileNotFoundError):
                application.contract()

    def test_bad_probe_or_baseline_drift_fails_closed(self):
        base = application.contract()["baseline"]
        values = {k: base["metrics"][k] for k in application.PROBE_KEYS}
        for bad in ["{}", json.dumps(dict(values, rpcCycle=True)), json.dumps(dict(values, workerKinds=-1)),
                    json.dumps(values)[:-1] + ', "rpcMethods": 1}', "log\n" + json.dumps(values)]:
            with self.assertRaises(ValueError), patch.object(subprocess, "check_output", return_value=bad):
                application.metrics("ref", {"app": 1, "tests": 1})
        with patch.object(consolidation, "git", return_value=application.TREE), \
             patch.object(consolidation, "sizes", return_value={"app": 1, "tests": 1}), \
             patch.object(subprocess, "check_output", return_value=json.dumps(values)), \
             self.assertRaisesRegex(ValueError, "baseline drift"):
            application.verify_baseline(base)


class ProofTest(unittest.TestCase):
    def test_real_bun_junit_across_files_and_absent_proofs(self):
        guard_file, guard_name = application.GUARD.split("#")
        keys = ["architecture/one.test.ts#A1.1 first", "architecture/two.test.ts#A1.1 second"]
        check = dict(id="A1.1", label="one", detail="proof", proof=keys)
        phases = [dict(checks=[check])]
        # Exercise Bun's suite-level ci and commit properties even outside Actions.
        ci = dict(CI="true", GITHUB_ACTIONS="true", GITHUB_REPOSITORY="fixture/app",
                  GITHUB_SERVER_URL="https://ci.example.invalid", GITHUB_SHA="a" * 40,
                  GITHUB_REF="refs/heads/main", GITHUB_RUN_ID="1001", GITHUB_RUN_NUMBER="308", GITHUB_RUN_ATTEMPT="1")
        with TemporaryDirectory() as tmp, patch.object(acceptance, "ROOT", Path(tmp)), \
             patch.dict(os.environ, ci), \
             patch.object(subprocess, "run", partial(subprocess.run, capture_output=True)):
            root = acceptance.ROOT / "test"
            (root / "architecture").mkdir(parents=True)
            header = 'import {test, expect} from "bun:test";\n'
            (root / guard_file).write_text(header + f'test("{guard_name}", () => expect(1).toBe(1));')
            self.assertEqual(application.run_proofs(phases), {application.GUARD: "passed"})
            (root / "architecture/one.test.ts").write_text(header + """
                test("A1.1 first", () => expect(1).toBe(1));
                test("A1.1 second", () => expect(1).toBe(1));
            """)
            for body, status, expected in [
                ('test("unrelated", () => expect(1).toBe(1));', "missing", "open"),
                ('test.skip("A1.1 second", () => expect(1).toBe(1));', "missing", "open"),
                ('test("A1.1 second", () => {});', "missing", "open"),
                ('test("A1.1 second", () => expect(1).toBe(2));', "failed", "failed"),
                ('test("A1.1 second", () => expect(1).toBe(1));', "passed", "passed"),
            ]:
                with self.subTest(body=body):
                    (root / "architecture/two.test.ts").write_text(header + body)
                    outcome = application.evaluate(check, application.run_proofs(phases), {})
                    self.assertEqual(outcome["state"], expected)
                    self.assertEqual(outcome["proofs"], {keys[0]: "passed", keys[1]: status})
                    self.assertEqual(outcome["detail"], "proof")

    def test_suite_properties_are_not_proofs(self):
        metadata = """
            <properties>
              <property name="ci" value="https://ci.example.invalid/fixture/app/actions/runs/1001"/>
              <property name="commit" value="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"/>
            </properties>"""
        xml = f"""<testsuites>
            <testsuite>{metadata}</testsuite>
            <testsuite>{metadata}
              <testcase file="test/architecture/a.test.ts" name="A1.1 first" assertions="1"/>
              <testcase file="test/architecture/a.test.ts" name="A1.1 second" assertions="1"><failure/></testcase>
              <testcase file="test/architecture/a.test.ts" name="A1.1 third" assertions="0"/>
            </testsuite>
        </testsuites>"""
        self.assertEqual(application.outcomes(io.StringIO(xml)), {
            "architecture/a.test.ts#A1.1 first": "passed",
            "architecture/a.test.ts#A1.1 second": "failed",
            "architecture/a.test.ts#A1.1 third": "missing",
        })

    def test_malformed_or_nested_junit_metadata_is_rejected(self):
        case = '<testcase file="test/architecture/a.test.ts" name="A1.1 first" assertions="1"/>'
        prop = '<property name="ci" value="fixture"/>'
        metadata = f"<properties>{prop}</properties>"
        bad = [prop, metadata * 2, '<properties assertions="1"/>', "<properties>text</properties>",
               '<properties><property name="ci"/></properties>', '<properties><property value="x"/></properties>',
               '<properties><property name=" " value="x"/></properties>', f"<properties>{prop}text</properties>"]
        for hidden in (case, "<failure/>", "<error/>", "<skipped/>", "<unknown/>", metadata):
            bad.append(f"<properties>{prop}{hidden}</properties>")
            bad.append(f'<properties><property name="ci" value="x">{hidden}</property></properties>')
        for fragment in bad:
            with self.subTest(fragment=fragment), self.assertRaises(ValueError):
                application.outcomes(io.StringIO(f"<testsuites><testsuite>{fragment}{case}</testsuite></testsuites>"))

    def test_malformed_or_ambiguous_junit_cannot_pass(self):
        case = '<testcase file="test/architecture/a.test.ts" name="A1.1 first" assertions="1"/>'
        for cases in (case + case, case.replace('"1"', '"-1"'), case.replace('file="test/', 'file="../test/'),
                      "<testcase/>", "<error/>", case.replace("/>", "><skipped><error/></skipped></testcase>")):
            with self.assertRaises(ValueError):
                application.outcomes(io.StringIO(f"<testsuites><testsuite>{cases}</testsuite></testsuites>"))


class GateTest(unittest.TestCase):
    def setUp(self):
        self.data = application.contract()
        self.checks = [c for phase in self.data["phases"] for c in phase["checks"]]
        self.values = dict.fromkeys(application.METRICS, 0)
        self.results = {application.GUARD: "passed"}

    def measure(self, strict=False):
        with patch.object(application, "verify_baseline"), patch.object(application, "metrics", return_value=self.values), \
             patch.object(application, "run_proofs", return_value=self.results), redirect_stdout(io.StringIO()):
            return application.measure("tree", {}, strict)

    def test_guard_is_required_but_cannot_prove_any_criterion(self):
        for status in (None, "missing", "failed", "passed"):
            self.results = {application.GUARD: status} if status else {}
            audit, ok = self.measure()
            self.assertEqual(ok, status == "passed")
            self.assertEqual(audit["scopeGuard"], status or "missing")
            self.assertEqual([c["state"] for p in audit["phases"] for c in p["checks"]], ["open"] * 23)
        self.assertFalse(self.measure(strict=True)[1])
        self.values["runtimeCyclicModules"] = 1
        self.assertFalse(self.measure()[1])

    def test_each_a4_proof_is_required_and_reported(self):
        self.results.update({key: "passed" for c in self.checks for key in c["proof"]})
        for i, check in enumerate(self.data["phases"][3]["checks"]):
            for key in check["proof"]:
                with self.subTest(key=key):
                    del self.results[key]
                    audit, ok = self.measure(strict=True)
                    self.assertFalse(ok)
                    row = audit["phases"][3]["checks"][i]
                    self.assertEqual(row["state"], "open")
                    self.assertEqual(row["proofs"], {k: "missing" if k == key else "passed" for k in check["proof"]})
                    self.results[key] = "failed"
                    audit, ok = self.measure()
                    self.assertFalse(ok)
                    self.assertEqual(audit["phases"][3]["checks"][i]["state"], "failed")
                    self.results[key] = "passed"
        self.assertTrue(self.measure(strict=True)[1])

    def test_only_net_application_savings_count_and_do_not_replace_evidence(self):
        self.results.update({key: "passed" for c in self.checks for key in c["proof"]})
        self.values.update(appLines=93161, testLines=0)
        audit, ok = self.measure(strict=True)
        self.assertFalse(ok)
        self.assertIn("2,999 net", audit["phases"][-1]["checks"][-1]["detail"])
        self.values.update(appLines=93160, testLines=200000)
        self.assertTrue(self.measure(strict=True)[1])
        for c in self.data["phases"][-1]["checks"]:
            for key in c["proof"]:
                self.results.pop(key)
                self.assertFalse(self.measure(strict=True)[1])
                self.results[key] = "passed"

    def test_failures_block_normal_and_unmet_zero_blocks_strict(self):
        self.results[self.checks[0]["proof"][0]] = "failed"
        self.assertFalse(self.measure()[1])
        self.results.update({key: "passed" for c in self.checks for key in c["proof"]})
        self.assertTrue(self.measure(strict=True)[1])
        self.values["rpcRepoRefs"] = 2
        audit, ok = self.measure()
        self.assertTrue(ok)
        target = next(c for p in audit["phases"] for c in p["checks"] if c["id"] == "A2.1")
        self.assertEqual(target["state"], "open")
        self.assertIn("rpcRepoRefs = 2", target["detail"])
        self.assertFalse(self.measure(strict=True)[1])

    def test_tree_pinning_preserves_existing_evidence_and_nests_scope_guard(self):
        rows = [{"id": key, "label": key, "pass": True, "detail": ""} for key in consolidation.EXPECTED]
        journeys = [dict(states={"book": "passed"})]
        sizes = dict(app=100, tests=200)
        with TemporaryDirectory() as tmp, patch.object(acceptance, "STORE", Path(tmp)), \
             patch.object(acceptance, "checkout") as checkout, patch.object(consolidation, "PROBES", {}), \
             patch.object(consolidation, "retirements", return_value=rows), \
             patch.object(consolidation, "execution", return_value=([], journeys)), \
             patch.object(consolidation, "run_coverage", return_value=[]), \
             patch.object(consolidation, "sizes", return_value=sizes), \
             patch.object(application, "verify_baseline"), patch.object(application, "metrics", return_value=self.values) as probe, \
             patch.object(application, "run_proofs", return_value=self.results), redirect_stdout(io.StringIO()):
            checkout.side_effect = ["other", "same", "other", "same", "same"]
            for _ in range(2):
                with self.assertRaisesRegex(RuntimeError, "Checkout changed"):
                    consolidation.measure(expected_tree="same")
                self.assertFalse(list(Path(tmp).iterdir()))
            self.assertFalse(consolidation.measure(expected_tree="same", require_application=True))
            probe.assert_called_with("same", sizes)
            record = json.loads((Path(tmp) / "same.architecture.json").read_text())
            self.assertEqual(record["application"]["scopeGuard"], "passed")
            self.assertNotIn("scopeGuard", record)
            self.assertEqual((record["rows"], record["journeys"], record["sizes"]), (rows, journeys, sizes))
