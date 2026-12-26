"""Reintroduce the old feed filter in disposable exports of the staged tree."""

import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[3]
TEST = "./test/architecture/lifecycle-feed-upgrades.test.ts"
NAME = "RSS movie evidence reaches the engine"
TARGETS = "src/runtime/persistence/engine-feed-targets.ts"
ROUTE = "src/runtime/persistence/engine-feed.ts"


def run(folder, expected=None):
    # No mutated observations may replace captures from the normal run.
    env = {key: val for key, val in os.environ.items() if key != "STAGE1_CAPTURE"}
    result = subprocess.run(["bun", "test", "--isolate", TEST, "-t", NAME],
                            cwd=folder, text=True, env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, timeout=90)
    log = result.stdout
    if expected is None:
        correct = result.returncode == 0 and "(pass) " + NAME in log
    else:
        correct = result.returncode == 1 and "(fail) " + NAME in log and expected in log
    if not correct:
        raise RuntimeError("Unexpected result for the discovery control\n" + log[-2500:])


def mutate(root, file, anchor, replacement):
    target = root / file
    source = target.read_text()
    if source.count(anchor) != 1:
        raise RuntimeError("Review the discovery mutation in " + file)
    target.write_text(source.replace(anchor, replacement))
    try:
        run(root, "No engine decision for RSS Equal")
    finally:
        target.write_text(source)


def main():
    tree = subprocess.check_output(["git", "write-tree"], cwd=ROOT, text=True).strip()
    print("Testing discovery at staged tree", tree, flush=True)
    (ROOT / "tmp").mkdir(exist_ok=True)
    with tempfile.TemporaryDirectory(dir=ROOT / "tmp", prefix="discovery-control-") as scratch:
        folder = Path(scratch)
        subprocess.run(["git", "checkout-index", "--all", "--prefix=" + scratch + "/"],
                       cwd=ROOT, check=True)
        # Keep local workspace links relative to the copy being exercised.
        for modules in [ROOT / "node_modules", *ROOT.glob("packages/*/node_modules")]:
            dest = folder / modules.parent.relative_to(ROOT)
            if dest.is_dir():
                subprocess.run(["cp", "-a", modules, dest], check=True)
        run(folder)
        print("Clean movie upgrade passed", flush=True)
        # The original 2B defect, including the exception for audiobooks.
        where = "WHERE i.format=${media} AND d.withdrawn_at IS NULL"
        mutate(folder, TARGETS, where, where + """
          AND (i.format='audio' OR NOT EXISTS (SELECT 1 FROM lifecycle_publications p
              WHERE p.item_id=i.id AND p.status='active'))""")
        print("Blocked the old SQL availability filter", flush=True)
        # No extra imports, writes, or SQL. The paired test must observe the
        # omission even though the effects of ignoring a tie look correct.
        call = "const decision = step(state, input);"
        mutate(folder, ROUTE, call, "if (state.items.some(row => row.active)) continue;\n    " + call)
        print("Blocked a silent early return before the decision", flush=True)


if __name__ == "__main__":
    main()
