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


def journey_rows(results):
    return [dict(label=label, scenario=scenario, states={
        family: results.get(f"{JOURNEYS}#{family}: {scenario}", "missing")
        for family in FAMILIES}) for label, scenario in SCENARIOS.items()]


def run_journeys():
    checks = {f"{JOURNEYS}#{family}: {scenario}" for family in FAMILIES for scenario in SCENARIOS.values()}
    with tempfile.TemporaryDirectory() as tmp:
        xml = Path(tmp) / "journeys.xml"
        proc = subprocess.run(["bun", "test", "--isolate", "--only-failures", "--reporter=junit",
                               "--reporter-outfile=" + str(xml), "./test/" + JOURNEYS],
                              cwd=acceptance.ROOT, timeout=300)
        results = acceptance.outcomes(xml, checks)
    if proc.returncode and "failed" not in results.values():
        raise RuntimeError("Journey runner failed outside the mapped scenarios")
    return journey_rows(results)

BASE = "f005bc1ccb597a6c803dd890af297bed6008501f"
HERE = acceptance.HERE
PROBES = {"BD": HERE / "boundaries.ts", "WR": HERE / "writers.ts",
          "EX": acceptance.ROOT / "test/architecture/execution.ts"}
EXPECTED = [f"DL{i}" for i in range(1, 5)] + [
    f"{prefix}{i:02}" for prefix, count in (("BD", 8), ("WR", 6), ("EX", 4))
    for i in range(1, count + 1)]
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


def measure(baseline=False):
    checkout = acceptance.checkout()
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
    ids = [row["id"] for row in rows]
    if ids != EXPECTED:
        raise ValueError(f"Incomplete architecture evidence: {ids}")
    journeys = [] if baseline else run_journeys()
    if checkout != acceptance.checkout():
        raise RuntimeError("Checkout changed during architecture measurement")
    revision = hashlib.sha256()
    for path in [HERE / "consolidation.py", *PROBES.values()]:
        revision.update(path.read_bytes())
    record = dict(tree=tree, rows=rows, journeys=journeys, sizes=sizes(tree), contract=revision.hexdigest()[:12],
                  measured=datetime.now(timezone.utc).isoformat(timespec="seconds"))
    acceptance.STORE.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=acceptance.STORE, mode="w", delete=False) as f:
        json.dump(record, f)
    os.replace(f.name, acceptance.STORE / (tree + ".architecture.json"))
    for row in rows:
        print(row["id"], "pass" if row["pass"] else "FAIL", row["label"], row["detail"][:120])
    print(tree[:12], record["sizes"])
    states = [status for row in journeys for status in row["states"].values()]
    if states:
        print(f'{states.count("passed")}/{len(states)} local lifecycle journeys passed')
    return all(row["pass"] for row in rows) and all(state == "passed" for state in states)


if __name__ == "__main__":
    sys.exit(0 if measure("--baseline" in sys.argv) else 1)
