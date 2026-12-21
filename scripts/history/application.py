"""Measure application criteria from dedicated Bun evidence on the accepted tree."""

import argparse
import hashlib
import json
import re
import subprocess
import tempfile
import xml.etree.ElementTree as ET
from collections import Counter
from pathlib import Path

import acceptance
import consolidation

COMMIT = "520b5ff3fca4a65389c847bd66e785545f199426"
TREE = "9ccfbdccd0d5d2e1bcdf498594b37b3c10937544"
CONTRACT = acceptance.HERE / "application-contract.json"
PROBE = acceptance.HERE / "application-metrics.ts"
GUARD = "architecture/application-surface.test.ts#Application scope preserves RPC access, tRPC procedures and durable jobs"
PROBE_KEYS = {"rpcMethods", "rpcRepoRefs", "workerKinds", "storeConsumers", "rpcCycle",
              "workerCycle", "cyclicModules", "runtimeCyclicModules", "repoConsumers"}
METRICS = PROBE_KEYS | {"appLines", "testLines"}
TITLES = ("Application ownership", "Dependency inversion", "Persistence and recovery",
          "Media families", "Read models", "Retirement and enforcement", "Simplification")
SIMPLIFICATION = dict(commit="5b376315b4fbbdad78a1c6e80ba06396a70906ae",
                      tree="ff08bcb45a7080d37fdc2c603c16c5dbf63b2660", appLines=96160, minimumRemoved=3000)
SIMPLIFICATION_SUITES = {
    "S1": {"architecture/simplification-scope.test.ts": 3},
    "S2": {"architecture/simplification-worker.test.ts": 2},
    "S3": {"architecture/simplification-discovery.test.ts": 2, "architecture/simplification-provider.test.ts": 2},
    "S4": {"architecture/simplification-viewer.test.ts": 3},
    "S5": {"integration/recovery.test.ts": 2},
}


def unique_object(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("Duplicate application JSON key")
    return obj


def validate_metrics(values, keys):
    if not isinstance(values, dict) or values.keys() != keys or any(
            type(n) is not int or n < 0 for n in values.values()):
        raise ValueError(f"Invalid application metrics: {values}")


def has_proof_pairs(check_id, keys):
    if check_id in SIMPLIFICATION_SUITES:
        return Counter(k.partition("#")[0] for k in keys) == SIMPLIFICATION_SUITES[check_id]
    if not check_id.startswith("A4."):
        return len(keys) == 2
    return Counter(key.partition("#")[0] for key in keys) == {
        "architecture/application-families.test.ts": 2,
        "architecture/application-integration.test.ts": 2,
    }


def contract():
    data = json.loads(CONTRACT.read_text(), object_pairs_hook=unique_object)
    if set(data) != {"baseline", "phases", "simplification"} or data["simplification"] != SIMPLIFICATION:
        raise ValueError("Expected pinned application and simplification baselines")
    base = data["baseline"]
    if set(base) != {"commit", "tree", "metrics"} or base["commit"] != COMMIT or base["tree"] != TREE:
        raise ValueError("Wrong application baseline")
    validate_metrics(base["metrics"], METRICS)
    phases = data["phases"]
    if not isinstance(phases, list) or len(phases) != len(TITLES):
        raise ValueError("Expected application phases A1 through A6 and S")
    proofs = {GUARD}
    for i, phase in enumerate(phases, 1):
        group = "S" if i == len(TITLES) else f"A{i}"
        if (set(phase) != {"id", "title", "checks"} or phase["id"] != group
                or phase["title"] != TITLES[i-1] or not isinstance(phase["checks"], list)
                or len(phase["checks"]) != (len(SIMPLIFICATION_SUITES) if group == "S" else 3)):
            raise ValueError(f"Invalid application phase {group}")
        for j, check in enumerate(phase["checks"], 1):
            if (set(check) - {"id", "label", "detail", "proof", "zero"}
                    or check.get("id") != (f"S{j}" if group == "S" else f"{group}.{j}")
                    or not all(isinstance(check.get(k), str) and check[k].strip() for k in ("label", "detail"))
                    or not isinstance(check.get("proof"), list)):
                raise ValueError(f"Invalid application criterion in {group}: {check}")
            zero = check.get("zero", [])
            if not isinstance(zero, list) or len(set(zero)) != len(zero) or not set(zero) <= METRICS:
                raise ValueError(f"Invalid zero targets for {check['id']}")
            for key in check["proof"]:
                if (not isinstance(key, str) or key in proofs
                        or not re.fullmatch(("integration" if check["id"] == "S5" else "architecture")
                                            + r"/(?:[\w-]+/)*[\w.-]+\.test\.tsx?#"
                                            + re.escape(check["id"]) + r" \S[^\r\n]*", key)):
                    raise ValueError(f"Invalid or duplicate application proof: {key}")
                proofs.add(key)
            if not has_proof_pairs(check["id"], check["proof"]):
                raise ValueError(f"Invalid application proof pairs for {check['id']}")
    return data


def metrics(ref, sizes):
    stdout = subprocess.check_output(["bun", str(PROBE), ref], cwd=acceptance.ROOT, text=True, timeout=300)
    values = json.loads(stdout, object_pairs_hook=unique_object)
    validate_metrics(values, PROBE_KEYS)
    values.update(appLines=sizes["app"], testLines=sizes["tests"])
    validate_metrics(values, METRICS)
    return values


def verify_baseline(base):
    if consolidation.git("rev-parse", COMMIT + "^{tree}") != TREE:
        raise ValueError("Application baseline commit does not match its pinned tree")
    observed = metrics(COMMIT, consolidation.sizes(TREE))
    if observed != base["metrics"]:
        raise ValueError(f"Application baseline drift: expected {base['metrics']}, measured {observed}")
    start = SIMPLIFICATION
    if (consolidation.git("rev-parse", start["commit"] + "^{tree}") != start["tree"]
            or consolidation.sizes(start["tree"])["app"] != start["appLines"]):
        raise ValueError("Simplification baseline drift")


def validate_properties(properties):
    # Bun adds CI metadata to each suite. Only flat name/value pairs are
    # metadata; never discard a subtree that could contain test results.
    if properties.attrib or (properties.text or "").strip():
        raise ValueError("Invalid application JUnit properties")
    for prop in properties:
        if (prop.tag != "property" or set(prop.attrib) != {"name", "value"} or not prop.get("name").strip()
                or len(prop) or (prop.text or "").strip() or (prop.tail or "").strip()):
            raise ValueError("Invalid application JUnit property")


def outcomes(xml):
    root = ET.parse(xml).getroot()
    if root.tag != "testsuites" or any(s.tag != "testsuite" for s in root):
        raise ValueError("Expected Bun JUnit test suites")
    results = {}
    for suite in root:
        seen_properties = False
        for case in suite:
            if case.tag == "properties":
                if seen_properties:
                    raise ValueError("Duplicate application JUnit properties")
                validate_properties(case)
                seen_properties = True
                continue
            path, name = case.get("file", ""), case.get("name", "")
            if (case.tag != "testcase" or not path.startswith("test/") or not name
                    or not re.fullmatch("[0-9]+", case.get("assertions", "0"))
                    or any(child.tag not in ("failure", "error", "skipped") or len(child) for child in case)):
                raise ValueError(f"Invalid application JUnit case: tag={case.tag!r}, file={path!r}, "
                                 f"name={name!r}, assertions={case.get('assertions')!r}, "
                                 f"children={[child.tag for child in case]}")
            key = path.removeprefix("test/") + "#" + name
            if key in results:
                raise ValueError("Ambiguous test identity: " + key)
            results[key] = acceptance.case_state(case)
    return results


def run_proofs(phases):
    keys = {key for phase in phases for check in phase["checks"] for key in check["proof"]} | {GUARD}
    files = {"./test/" + key.split("#", 1)[0] for key in keys}
    existing = sorted(path for path in files if (acceptance.ROOT / path).is_file())
    if not existing:
        return {}
    with tempfile.TemporaryDirectory() as tmp:
        xml = Path(tmp) / "application.xml"
        proc = subprocess.run(["bun", "test", "--isolate", "--only-failures", "--reporter=junit",
                               "--reporter-outfile=" + str(xml), *existing], cwd=acceptance.ROOT, timeout=300)
        results = outcomes(xml)
    failed = {key for key, state in results.items() if state == "failed"}
    if failed - keys or (proc.returncode and not failed):
        raise RuntimeError("Application runner failed outside the mapped tests")
    return results


def evaluate(check, results, values):
    states = {key: results.get(key, "missing") for key in check["proof"]}
    zero = check.get("zero", [])
    state = "open"
    if "failed" in states.values():
        state = "failed"
    elif (has_proof_pairs(check["id"], states) and all(s == "passed" for s in states.values())
          and all(values[k] == 0 for k in zero)):
        state = "passed"
    detail = [check["detail"], *(f"{key} = {values[key]} (required: 0)" for key in zero)]
    if check["id"] == "S5":
        removed = SIMPLIFICATION["appLines"] - values["appLines"]
        required = SIMPLIFICATION["minimumRemoved"]
        detail.append(f"{removed:,} net app lines removed (required: {required:,}).")
        if removed < required and state == "passed":
            state = "open"
    return dict(id=check["id"], label=check["label"], state=state, detail="\n".join(detail), proofs=states)


def measure(tree, sizes, require_application=False):
    data = contract()
    base = data["baseline"]
    verify_baseline(base)
    values = metrics(tree, sizes)
    results = run_proofs(data["phases"])
    phases = [{**phase, "checks": [evaluate(c, results, values) for c in phase["checks"]]}
              for phase in data["phases"]]
    revision = hashlib.sha256()
    for path in (CONTRACT, PROBE, acceptance.HERE / "boundaries.ts", Path(__file__),
                 acceptance.HERE / "acceptance.py", acceptance.HERE / "consolidation.py"):
        revision.update(path.read_bytes())
    guard = results.get(GUARD, "missing")
    audit = dict(version=revision.hexdigest()[:12], baseline=base, metrics=values, phases=phases,
                 simplification=data["simplification"], scopeGuard=guard)
    print("Simplification:", phases[-1]["checks"][-1]["detail"].splitlines()[-1])
    print("Application scope guard:", guard, GUARD)
    states = [check["state"] for phase in phases for check in phase["checks"]]
    print(f'Application: {states.count("passed")}/{len(states)} passed, '
          f'{states.count("open")} open, {states.count("failed")} failed')
    for phase in phases:
        for check in phase["checks"]:
            if check["state"] == "failed" or (require_application and check["state"] == "open"):
                print(check["id"], check["state"], check["detail"])
                for key, status in check["proofs"].items():
                    if status != "passed":
                        print(" ", status, key)
    cycles = values["runtimeCyclicModules"]
    limit = base["metrics"]["runtimeCyclicModules"]
    if cycles > limit:
        print(f"Runtime cycle regression: {cycles} cyclic modules, baseline {limit}")
    ok = (guard == "passed" and cycles <= limit and "failed" not in states
          and (not require_application or "open" not in states))
    return audit, ok


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Verify the pinned application baseline without writing a score.")
    parser.add_argument("--verify-baseline", action="store_true", required=True)
    parser.parse_args()
    baseline = contract()["baseline"]
    verify_baseline(baseline)
    print(json.dumps(baseline, sort_keys=True))
