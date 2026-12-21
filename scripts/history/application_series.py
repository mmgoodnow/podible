"""Backfill structural measurements only, never acceptance scores or proofs."""

import argparse
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import acceptance
import application
import consolidation

FIRST = "bd135b2ba0a08f3525c91968e52d9ab3fcda61ea"
CACHE = acceptance.STORE.parent / "application-series-v1.json"


def fingerprint():
    # Keep in sync with architecture.cjs, including the probe's toolchain.
    digest = hashlib.sha256(subprocess.check_output(["bun", "--version"]).strip())
    for name in ("application.py", "consolidation.py", "application-metrics.ts",
                 "boundaries.ts", "../../node_modules/typescript/package.json"):
        digest.update((acceptance.HERE / name).read_bytes())
    return digest.hexdigest()


def revisions():
    log = consolidation.git("log", "--first-parent", "--reverse", "--format=%H %T",
                            FIRST + "^.." + application.COMMIT)
    rows = [line.split() for line in log.splitlines()]
    if not rows or rows[0][0] != FIRST or rows[-1] != [application.COMMIT, application.TREE]:
        raise RuntimeError("Expected full first-parent history through the pinned application baseline")
    return {tree: sha for sha, tree in rows}


def load(path, version):
    try:
        data = json.loads(path.read_text(), object_pairs_hook=application.unique_object)
    except FileNotFoundError:
        return {}
    except ValueError as error:
        print(f"Ignoring invalid cache: {error}", file=sys.stderr)
        return {}
    if not isinstance(data, dict) or data.get("fingerprint") != version or not isinstance(data.get("trees"), dict):
        return {}
    trees = {}
    for tree, values in data["trees"].items():
        if not re.fullmatch("[0-9a-f]{40}", tree):
            continue
        try:
            application.validate_metrics(values, application.METRICS)
        except ValueError:
            continue
        if max(values.values()) < 2**53:
            trees[tree] = values
    return trees


def save(path, version, trees):
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=path.parent, mode="w", delete=False) as tmp:
        json.dump(dict(fingerprint=version, trees=trees), tmp)
    Path(tmp.name).replace(path)


def measure(tree):
    return application.metrics(tree, consolidation.sizes(tree))


def backfill(path, limit=None):
    version = fingerprint()
    commits = revisions()
    trees = load(path, version)
    pending = [tree for tree in list(commits)[:limit] if tree not in trees]
    print(f"{len(pending)} to measure, {len(trees)} cached: {path}", flush=True)
    skipped = consecutive = 0
    with ThreadPoolExecutor(max_workers=2) as pool:
        for i in range(0, len(pending), 2):
            batch = [(tree, pool.submit(measure, tree)) for tree in pending[i:i+2]]
            for tree, future in batch:
                try:
                    values = future.result()
                except subprocess.CalledProcessError as error:
                    # Bun reports the probe diagnostic on stderr. Never turn a
                    # failure into a zero or cache it as a completed measurement.
                    consecutive += 1
                    if error.cmd[0] != "bun" or tree == application.TREE or consecutive >= 3:
                        raise
                    skipped += 1
                    print(f"Skipping {commits[tree][:8]}: {error}", file=sys.stderr)
                    continue
                consecutive = 0
                if tree == application.TREE and values != application.contract()["baseline"]["metrics"]:
                    raise ValueError("Application baseline drift")
                if fingerprint() != version:
                    raise RuntimeError("Measurement tools changed; rerun the backfill")
                trees[tree] = values
                save(path, version, trees)
                print(f"{len(trees)}/{len(commits)} cached: {commits[tree][:8]}", flush=True)
    print(f"{len(trees)} cached, {skipped} skipped")
    if pending and skipped == len(pending):
        raise RuntimeError("All requested measurements failed")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--limit", type=int, help="Only consider the first N distinct trees")
    args = parser.parse_args()
    if args.limit is not None and args.limit < 1:
        parser.error("--limit must be positive")
    backfill(CACHE, args.limit)
