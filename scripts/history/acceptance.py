"""Run the reviewed contract on the checked-out tree. History only reads results."""

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent.parent
STORE = Path.home() / ".cache" / "podible-history" / "acceptance-v1"
IDS = [f"{letter}{n:02}" for letter, count in zip("DFSTPXRO", (7, 6, 8, 7, 6, 5, 7, 5))
       for n in range(1, count + 1)]


def contract():
    rows = json.loads((HERE / "requirements.json").read_text())
    if [r["id"] for r in rows] != IDS:
        raise ValueError("Expected exactly the 51 reviewed requirement IDs in order")
    for row in rows:
        if not row["checks"] or not row["requirement"] or not row["title"]:
            raise ValueError(f"Incomplete requirement {row['id']}")
        if not row["remaining"] and not row["proof"]:
            raise ValueError(f"No replacement proof for {row['id']}")
        for key in row["checks"] + row["proof"]:
            path, name = key.split("#", 1)
            if not re.fullmatch(r"[\w/-]+\.test\.tsx?", path) or not name:
                raise ValueError(key)
            if key in row["proof"] and not path.startswith("acceptance/"):
                raise ValueError("Replacement proof must use the production-path acceptance suite")
    return rows


def checkout():
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=ROOT, text=True).strip()

    if git("diff", "--name-only") or git("ls-files", "--others", "--exclude-standard"):
        raise RuntimeError("Stage intended edits first. Refusing to attribute unstaged work to a commit.")
    return git("write-tree")


def case_state(case):
    if case.find("failure") is not None or case.find("error") is not None:
        return "failed"
    if case.find("skipped") is not None or int(case.get("assertions", 0)) <= 0:
        return "missing"
    return "passed"


def outcomes(xml, checks):
    results = {}
    for case in ET.parse(xml).iter("testcase"):
        key = case.attrib["file"].removeprefix("test/") + "#" + case.attrib["name"]
        if key not in checks:
            continue
        if key in results:
            raise ValueError("Ambiguous test identity: " + key)
        results[key] = case_state(case)
    return results


def evaluate(rows, results):
    evidence = []
    for row in rows:
        states = {key: results.get(key, "missing") for key in row["checks"] + row["proof"]}
        status = ("failed" if "failed" in states.values() else
                  "missing" if "missing" in states.values() else
                  "proven" if row["proof"] and not row["remaining"] else "partial")
        evidence.append({**row, "states": states, "status": status})
    return evidence


def save(tree, rows, results):
    evidence = evaluate(rows, results)
    revision = hashlib.sha256(json.dumps(rows, sort_keys=True).encode()).hexdigest()[:12]
    record = dict(tree=tree, contract=revision, rows=evidence,
                  measured=datetime.now(timezone.utc).isoformat(timespec="seconds"))
    STORE.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=STORE, mode="w", delete=False) as f:
        json.dump(record, f)
    os.replace(f.name, STORE / (tree + ".json"))
    return evidence


def behavioral(tree):
    rows = contract()
    checks = {key for row in rows for key in row["checks"] + row["proof"]}
    files = sorted({"./test/" + key.split("#", 1)[0] for key in checks})
    pattern = "|".join(sorted({re.escape(key.split("#", 1)[1]) for key in checks}))
    with tempfile.TemporaryDirectory() as tmp:
        xml = Path(tmp) / "results.xml"
        # The full suite now takes nearly 15 minutes. Leave headroom for
        # additional scenarios without changing individual test deadlines.
        proc = subprocess.run(["bun", "test", "--isolate", "--reporter=junit",
                               "--reporter-outfile=" + str(xml), "-t", pattern, *files],
                              cwd=ROOT, timeout=1200)
        results = outcomes(xml, checks)
    if checkout() != tree:
        raise RuntimeError("Checkout changed during acceptance; no result recorded")
    if proc.returncode and not any(results.get(k) == "failed" for k in checks):
        raise RuntimeError("Test runner failed outside a mapped test; no result recorded")
    evidence = save(tree, rows, results)
    for row in evidence:
        print(row["id"], row["status"], row["title"])
        for key, state in row["states"].items():
            if state != "passed":
                print(" ", state, key)
    print(f"{len(checks)} checks · {sum(r['status']=='proven' for r in evidence)}/51 proven · tree {tree[:12]}")
    return int(any(row["status"] in ("failed", "missing") for row in evidence))


def main():
    import consolidation

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--require-application", action="store_true",
                        help="also require every application criterion to pass")
    args = parser.parse_args()
    tree = checkout()
    result = behavioral(tree)
    if not consolidation.measure(expected_tree=tree, require_application=args.require_application):
        print("Architecture incomplete. Behavioral results do not establish architecture acceptance.")
        result = 1
    return result


if __name__ == "__main__":
    sys.exit(main())
