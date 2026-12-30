"""Measure the exact staged application. Never infer success from an absent runner."""

import hashlib
import json
import os
import re
import subprocess
import sys
import tempfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

import acceptance

JOURNEYS = "architecture/journeys.test.ts"
FAMILIES = ("book", "movie", "TV pack", "synthetic album")
SCENARIOS = {
    "Replace a stalled download": "recover a stalled offer and reconcile the alternate after restart",
    "Find a late replacement": "discover a new replacement after a stall and recover its lost reply",
    "Recover and share one copy": "recover a lost add and interrupted publication, verify every requested item and reuse it for shared demand",
    "Cross-seed after a lost reply": "cross-seed exact published files after a lost seed-only reply",
    "Resume a partial upgrade": "resume a partial upgrade across restarts without replacing the transfer",
    "Verify before switching copies": "keep the original through interrupted upgrade verification and promote only verified coverage",
    "Protect seeds before retirement": "protect seeding obligations and retire only the eligible torrent record",
}


COVERAGE = "architecture/coverage.test.ts"
ADDITIONAL = {
    "Join an outstanding add": ("join during add and withdraw the first requester before reconciliation", {}),
    "Withdraw during recovery": ("settle a lost add after final withdrawal without publishing", {}),
    "Incomplete coverage": ("keep incomplete coverage pending and expose only verified items", {
        "movie": "A movie target is one playable copy; another resolution is a separate request.",
    }),
    "Ordered multipart recovery": ("reconcile the second part and wait for the first before publishing", {
        "movie": "A movie release does not assemble ordered parts from separate transfers.",
        "TV pack": "Episodes are independently publishable; a pack is not an ordered multi-transfer edition.",
    }),
    "Replay upgrade completion": ("recover an upgrade interrupted at durable job acknowledgement", {}),
    "Recover disk cleanup": ("reconcile interrupted disk cleanup without losing demand or seed bytes", {}),
}


def coverage_rows(results):
    return [dict(label=label, scenario=scenario, reasons=reasons, states={
        family: "inapplicable" if family in reasons else results.get(f"{COVERAGE}#{family}: {scenario}", "missing")
        for family in FAMILIES}) for label, (scenario, reasons) in ADDITIONAL.items()]


def run_coverage():
    checks = {f"{COVERAGE}#{family}: {scenario}" for scenario, reasons in ADDITIONAL.values()
              for family in FAMILIES if family not in reasons}
    with tempfile.TemporaryDirectory() as tmp:
        xml = Path(tmp) / "coverage.xml"
        proc = subprocess.run(["bun", "test", "--isolate", "--only-failures", "--reporter=junit",
                               "--reporter-outfile=" + str(xml), "./test/" + COVERAGE],
                              cwd=acceptance.ROOT, timeout=300)
        results = acceptance.outcomes(xml, checks)
    if proc.returncode and "failed" not in results.values():
        raise RuntimeError("Coverage runner failed outside the mapped scenarios")
    return coverage_rows(results)


def applicable(rows):
    return [state for row in rows for state in row["states"].values() if state != "inapplicable"]


def journey_rows(results):
    return [dict(label=label, scenario=scenario, states={
        family: results.get(f"{JOURNEYS}#{family}: {scenario}", "missing")
        for family in FAMILIES}) for label, scenario in SCENARIOS.items()]


def run_journeys(root=acceptance.ROOT, trace=None):
    checks = {f"{JOURNEYS}#{family}: {scenario}" for family in FAMILIES for scenario in SCENARIOS.values()}
    with tempfile.TemporaryDirectory() as tmp:
        xml = Path(tmp) / "journeys.xml"
        flags = ["--isolate"] if trace is None else [
            "--preload", "./test/architecture/trace-preload.ts", "-t", "stall"]
        env = os.environ.copy()
        env.pop("PODIBLE_TRACE_DIR", None)
        if trace is not None:
            env["PODIBLE_TRACE_DIR"] = str(trace)
        proc = subprocess.run(["bun", "test", *flags, "--only-failures", "--reporter=junit",
                               "--reporter-outfile=" + str(xml), "./test/" + JOURNEYS],
                              cwd=root, timeout=300, env=env)
        results = acceptance.outcomes(xml, checks)
    if proc.returncode and "failed" not in results.values():
        raise RuntimeError("Journey runner failed outside the mapped scenarios")
    return journey_rows(results)

BASE = "f005bc1ccb597a6c803dd890af297bed6008501f"
HERE = acceptance.HERE
PROBES = {"BD": HERE / "boundaries.ts", "WR": HERE / "writers.ts"}
ARCH = acceptance.ROOT / "test/architecture"
ROUTES = ("synthetic album", "book", "movie", "TV pack")
ADMISSION = ("reserve", "link", "receipt")
AUTHORITIES = {
    "CT06": ("Durable admission: reservation, job link and receipt", ADMISSION),
    "CT07": ("Durable transfer registration, assignment and release pairing", ("register", "assign", "pair")),
    "CT08": ("Durable activation of verified items", ("activate",)),
}
CONTROLS = {
    "CT01": ("Dispatcher and reducer call sites", ("drive", "reduce")),
    "CT02": ("Discovery controller", ("discover",)),
    "CT03": ("Stall replacement controller", ("replace",)),
    "CT04": ("Committed selection and client submission", ("select", "add")),
    "CT05": ("Controller transitions and ordered effects through promotion", ("sequence",)),
    **AUTHORITIES,
}
EXPECTED = [f"DL{i}" for i in range(1, 5)] + [
    f"{prefix}{i:02}" for prefix, count in (("BD", 16), ("WR", 10), ("EX", 4))
    for i in range(1, count + 1)] + list(CONTROLS)
CONTROLLERS = {
    "Book": ["worker/" + name for name in ("acquire", "book-operation", "book-registration", "downloads", "imports")],
    "Movie": ["movies/acquisition" + suffix for suffix in ("", "-transfer", "-search", "-publication", "-import")],
    "TV": ["tv/acquisition" + suffix for suffix in ("", "-transfer", "-search", "-publication", "-import")],
    "Synthetic": ["worker/item-" + name for name in ("operation", "selection", "publication")],
}


def git(*args):
    return subprocess.check_output(["git", *args], cwd=acceptance.ROOT, text=True).strip()


def sizes(tree):
    # Count complete blobs, not diffs from paths that might have been renamed.
    empty = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
    counts = dict(app=0, tests=0)
    for line in git("diff", "--no-renames", "--numstat", empty, tree).splitlines():
        added, _, path = line.split("\t", 2)
        if not re.search(r"\.(ts|tsx|js|jsx|css|html|sql|swift)$", path):
            continue
        if re.match(r"^(test/|tvos/[^/]*Tests/)", path):
            counts["tests"] += int(added)
        elif path.startswith(("src/", "packages/", "web/", "tvos/PodibleTV/")) or path in ("server.ts", "dev.ts"):
            counts["app"] += int(added)
    return counts


def sources(tree):
    paths = [p for p in git("ls-tree", "-r", "--name-only", tree, "src", "packages").splitlines()
             if p.endswith((".ts", ".tsx"))]
    data = subprocess.check_output(["git", "cat-file", "--batch"], cwd=acceptance.ROOT,
                                   input="".join(f"{tree}:{p}\n" for p in paths).encode())
    pos = 0
    for path in paths:
        end = data.index(b"\n", pos)
        size = int(data[pos:end].split()[-1])
        yield path, data[end+1:end+1+size].decode()
        pos = end + 2 + size


def blocks(source):
    # Ignore local renames and formatting. A match is a review signal, not
    # proof of semantic equivalence. Runtime routing is tested separately.
    tokens = re.findall(r"[\w$]+|[^\s]", re.sub(r"//[^\n]*", "", source))
    skeleton = " ".join("_" if t.isidentifier() and t not in
                        ("await", "if", "else", "for", "return", "throw", "yield", "const", "async") else t
                        for t in tokens)
    return {hash(skeleton[i:i+400]) for i in range(len(skeleton)-399)
            if skeleton.startswith(("await ", "if ", "yield ", "throw ", "return "), i)}


def retirements(tree):
    baseline = dict(sources(BASE))
    remaining = {name: set() for name in CONTROLLERS}
    index = defaultdict(set)
    for name, modules in CONTROLLERS.items():
        for module in modules:
            path = "src/" + module + ".ts"
            for block in blocks(baseline[path]):
                index[block].add((name, path))
    for path, source in sources(tree):
        hits = defaultdict(int)
        for block in blocks(source):
            for key in index.get(block, ()):
                hits[key] += 1
        for (name, original), count in hits.items():
            if count >= 3:
                remaining[name].add(original if original == path else original + " -> " + path)
    return [dict(id=f"DL{i}", label=f"{name} controller blocks retired", **{"pass": not matches},
                 detail="; ".join(sorted(matches)) or "No substantial matching baseline blocks.")
            for i, (name, matches) in enumerate(remaining.items(), 1)]


def transitions(sequence):
    # The client may need another observation after restart. Only collapse
    # an idle self-loop; never drop decisions, submissions or replacements.
    result = []
    for event in sequence:
        result.append(event)
        if result[-4:] == ["stage:observe", "drive", "stage:resume", "stage:observe"]:
            del result[-3:]
    return tuple(result)


def authority_paths(trace, effect):
    # A common SQL helper is insufficient. Follow every committed mutation
    # back to the nearest caller that actually evaluated an exit guard.
    # Admission must enclose all three writes in the same guarded invocation,
    # not just call three shared primitives from separate family controllers.
    admission = effect in ADMISSION
    common = None
    if admission:
        for name in ADMISSION:
            for write in trace.get(name, []):
                callers = set(write.get("guards", [])[:-1]) - {None}
                common = callers if common is None else common & callers
    sites = set()
    for write in trace.get(effect, []):
        path, guards = write["path"], write.get("guards", [])
        if not write.get("complete") or len(path) != len(guards) or write["driven"] == admission:
            raise ValueError("unverified write coverage or driver scope")
        start = next((i for i in reversed(range(len(path)-1))
                      if guards[i] and (common is None or guards[i] in common)), None)
        if start is None:
            raise ValueError("no guarded authority above durable write")
        sites.add(" > ".join(path[start:]))
    return tuple(sorted(sites))


def execution_rows(entries, journeys, traced, traces, *, archived=False):
    rows = []
    for n, family in enumerate(ROUTES, 1):
        key = f"EX{n:02}"
        entry = entries.get(key, {})
        states = {row["label"]: row["states"][family] for row in journeys}
        failures = [label for label, state in states.items() if state == "failed"]
        incomplete = len(states) != len(SCENARIOS) or "missing" in states.values()
        if entry.get("entry") is False or failures:
            passed = False
        elif incomplete or entry.get("entry") is not True:
            passed = None
        else:
            passed = True
        detail = entry.get("detail", "No entry evidence") + "\n" + json.dumps(states, indent=2)
        rows.append({"id": key, "label": family + ": dispatch through verified lifecycle journeys",
                     "pass": passed, "detail": detail})

    # Compare sets, not counts: a pack may have more members and a restart
    # more turns. Never pool the saved and fresh replacement paths.
    for key, (label, effects) in CONTROLS.items():
        # The frozen mutation controls exercise the historical generator driver.
        if archived and key == "CT01":
            effects = ("drive", "generators")
        failed = missing = False
        detail = []
        for index, scenario in enumerate(("saved", "late")):
            for effect in effects:
                observed = {}
                for family in ROUTES:
                    state = traced[index]["states"][family] if traced else "missing"
                    trace = traces.get((family, scenario))
                    if state != "passed" or trace is None:
                        failed |= state == "failed"
                        missing |= state != "failed"
                        detail.append(f"{scenario} {family}: {state if state != 'passed' else 'missing trace'}")
                        continue
                    paths = trace.get(effect, [])
                    if key in AUTHORITIES:
                        try:
                            observed[family] = authority_paths(trace, effect)
                        except ValueError as exc:
                            failed = True
                            detail.append(f"{scenario} {family}: {effect} {exc}")
                    elif effect == "sequence":
                        observed[family] = transitions(paths)
                        if not trace.get("promote") or any(not p["driven"] for p in trace["promote"]):
                            failed = True
                            detail.append(f"{scenario} {family}: promotion missing or outside driver")
                    elif effect == "generators":
                        observed[family] = tuple(paths)
                    else:
                        # The caller issuing the decision/effect must be shared.
                        # Intermediate injectors and domain factories may differ.
                        observed[family] = tuple(sorted({p["path"][-1] for p in paths if p["path"]}))
                        if any(not p["path"] or p["driven"] != (not archived or effect != "drive") for p in paths):
                            failed = True
                            detail.append(f"{scenario} {family}: {effect} outside expected driver scope")
                    if not paths:
                        failed = True
                        detail.append(f"{scenario} {family}: {effect} not executed")
                groups = defaultdict(list)
                for family, paths in observed.items():
                    groups[paths].append(family)
                failed |= len(groups) > 1
                for paths, families in groups.items():
                    detail.append(f"{scenario} {effect} ({', '.join(families)}): " + " > ".join(paths))
        rows.append({"id": key, "label": label, "pass": False if failed else None if missing else True,
                     "detail": "\n".join(detail)})
    return rows


def trace_journeys(root, tmp):
    traced = run_journeys(root, tmp)
    traces = {}
    for family in ROUTES:
        for scenario in ("saved", "late"):
            path = Path(tmp) / f"{family}-{scenario}.json"
            if path.exists():
                traces[family, scenario] = json.loads(path.read_text())
    return traced, traces


def execution(root=acceptance.ROOT):
    output = subprocess.check_output(["bun", "test/architecture/execution.ts"], cwd=root, timeout=300, text=True)
    entries = json.loads(output.strip().splitlines()[-1])
    if [row["id"] for row in entries] != [f"EX{i:02}" for i in range(1,5)]:
        raise ValueError("Invalid entry evidence")
    journeys = run_journeys(root)
    with tempfile.TemporaryDirectory() as tmp:
        traced, traces = trace_journeys(root, tmp)
    rows = execution_rows({r["id"]: r for r in entries}, journeys, traced, traces, archived=root != acceptance.ROOT)
    for row, family in zip(rows, ROUTES):
        for scenario in ("saved", "late"):
            trace = traces.get((family, scenario), {})
            row["detail"] += "\n" + scenario + " raw paths:"
            row["detail"] += "\n" + " > ".join(trace.get("sequence", []))
            for effect, paths in trace.items():
                if effect not in ("generators", "sequence"):
                    for path in paths:
                        row["detail"] += "\n" + effect + ": " + " > ".join(path["path"])
    return rows, journeys


def measure(baseline=False, *, expected_tree=None, require_application=False):
    checkout = acceptance.checkout()
    if expected_tree is not None and checkout != expected_tree:
        raise RuntimeError("Checkout changed between behavioral and architecture measurement")
    tree = git("rev-parse", BASE + "^{tree}") if baseline else checkout
    if baseline:
        changed = git("diff", "--name-only", tree, checkout).splitlines()
        if any(not f.startswith(("scripts/history/", "test/architecture/", "docs/", ".github/workflows/")) for f in changed):
            raise RuntimeError("Baseline execution requires the original application and fixtures")
    rows = retirements(tree)
    for prefix, path in PROBES.items():
        stdout = subprocess.check_output(["bun", str(path)], cwd=acceptance.ROOT, timeout=300, text=True)
        checks = json.loads(stdout.strip().splitlines()[-1])
        if not checks or any(not row["id"].startswith(prefix) or type(row["pass"]) is not bool
                             or not row["label"] or not isinstance(row["detail"], str) for row in checks):
            raise ValueError(f"Invalid architecture result from {path}")
        rows.extend(checks)
    if baseline:
        # The historical baseline has no equivalent four-family journeys.
        # Never overwrite its original evidence with today's contract.
        rows.extend(execution_rows({}, [], [], {}))
        journeys = []
    else:
        checks, journeys = execution()
        rows.extend(checks)
        journeys.extend(run_coverage())
    ids = [row["id"] for row in rows]
    if ids != EXPECTED:
        raise ValueError(f"Incomplete architecture evidence: {ids}")
    revision = hashlib.sha256()
    for path in [HERE / "consolidation.py", *PROBES.values(), HERE / "production-guards.ts", ARCH / "execution.ts",
                 ARCH / "trace-preload.ts", ARCH / "journeys.test.ts", ARCH / "upgrade.ts",
                 ARCH / "coverage.test.ts"]:
        revision.update(path.read_bytes())
    record = dict(tree=tree, rows=rows, journeys=journeys, sizes=sizes(tree), contract=revision.hexdigest()[:12])
    application_ok = True
    if not baseline:
        import application
        record["application"], application_ok = application.measure(tree, record["sizes"], require_application)
    if checkout != acceptance.checkout():
        raise RuntimeError("Checkout changed during architecture measurement")
    record["measured"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    acceptance.STORE.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=acceptance.STORE, mode="w", delete=False) as f:
        json.dump(record, f)
    target = acceptance.STORE / (tree + ".architecture.json")
    if baseline and target.exists():
        Path(f.name).unlink()
    else:
        os.replace(f.name, target)
    for row in rows:
        print(row["id"], {True:"pass", False:"FAIL", None:"missing"}[row["pass"]], row["label"], row["detail"][:120])
    print(tree[:12], record["sizes"])
    states = applicable(journeys)
    if states:
        print(f'{states.count("passed")}/{len(states)} local lifecycle journeys passed')
    return application_ok and all(row["pass"] for row in rows) and all(state == "passed" for state in states)


if __name__ == "__main__":
    if sys.argv[1:] == ["--execution-only"]:
        # Diagnostic only: no staged-tree check, cache write or score attribution.
        rows, journeys = execution()
        journeys.extend(run_coverage())
        for row in rows:
            print(row["id"], {True:"pass", False:"FAIL", None:"missing"}[row["pass"]], row["label"])
            print(row["detail"])
        for journey in journeys:
            print(journey["label"], journey["states"])
        states = applicable(journeys)
        print(f'{states.count("passed")}/{len(states)} applicable local journeys passed')
        sys.exit(0 if all(row["pass"] for row in rows) and all(s == "passed" for s in states) else 1)
    sys.exit(0 if measure("--baseline" in sys.argv) else 1)
