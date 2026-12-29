"""Exercise deliberate decision and journal bypasses in a disposable staged export."""

import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[3]
JOBLESS = ("./test/architecture/lifecycle-library-events.test.ts", "A movie survives a lost add reply")
MOVIE = ("./test/architecture/lifecycle-feed-upgrades.test.ts", "RSS movie evidence reaches the engine")
MIXED = ("./test/architecture/lifecycle-library-events.test.ts", "one RSS page records every arrival")
TARGETS = "src/runtime/persistence/engine-feed-targets.ts"
ROUTE = "src/runtime/persistence/engine-feed.ts"
INTAKE = "src/runtime/persistence/engine-intake.ts"
GATEWAY = "packages/lifecycle/engine-decision.ts"
JOURNAL = "packages/lifecycle/engine-journal.ts"


def run(folder, case, expected=None):
    # No mutated observations may replace captures from the normal run.
    env = {key: val for key, val in os.environ.items() if key != "STAGE1_CAPTURE"}
    test, name = case
    result = subprocess.run(["bun", "test", "--isolate", test, "-t", name],
                            cwd=folder, text=True, env=env, stdout=subprocess.PIPE,
                            stderr=subprocess.STDOUT, timeout=90)
    log = result.stdout
    if expected is None:
        correct = result.returncode == 0 and "(pass) " + name in log
    else:
        correct = result.returncode == 1 and "(fail) " + name in log and expected in log
    if not correct:
        raise RuntimeError("Unexpected result for the discovery control\n" + log[-2500:])


def mutate(root, file, anchor, replacement, case=MOVIE, expected="No engine decision for RSS Equal"):
    target = root / file
    source = target.read_text()
    if source.count(anchor) != 1:
        raise RuntimeError("Review the discovery mutation in " + file)
    target.write_text(source.replace(anchor, replacement))
    try:
        run(root, case, expected)
    finally:
        target.write_text(source)


def main():
    tree = subprocess.check_output(["git", "write-tree"], cwd=ROOT, text=True).strip()
    print("Testing discovery at staged tree", tree, flush=True)
    # Keep intentionally broken copies outside normal test discovery.
    with tempfile.TemporaryDirectory(prefix="discovery-control-") as scratch:
        folder = Path(scratch)
        subprocess.run(["git", "checkout-index", "--all", "--prefix=" + scratch + "/"],
                       cwd=ROOT, check=True)
        # Keep local workspace links relative to the copy being exercised.
        for modules in [ROOT / "node_modules", *ROOT.glob("packages/*/node_modules")]:
            dest = folder / modules.parent.relative_to(ROOT)
            if dest.is_dir():
                subprocess.run(["cp", "-a", modules, dest], check=True)
        run(folder, JOBLESS)
        schedule = "attempts.start({id,reason,createdAt:at,itemIds,authority,requiredRequest});"
        mutate(folder, "src/db/lifecycle/admission.ts", schedule,
               'try { db.run("INSERT INTO operations(kind) VALUES (\'movie_acquire\')"); } catch (e) { console.error(e); throw e; }' + schedule,
               JOBLESS, "This movie must be acquired without a job")
        print("Blocked reintroducing an acquisition job", flush=True)
        run(folder, MOVIE)
        run(folder, MIXED)
        print("Clean movie upgrade and mixed page passed", flush=True)
        # The original 2B defect, including the exception for audiobooks.
        where = "WHERE i.format=${media} AND i.work_id IN (SELECT value FROM json_each(${JSON.stringify(works)}))"
        mutate(folder, TARGETS, where, where + """
          AND (i.format='audio' OR NOT EXISTS (SELECT 1 FROM lifecycle_publications p
              WHERE p.item_id=i.id AND p.status='active'))""")
        print("Blocked the old SQL availability filter", flush=True)
        # No extra imports, writes, or SQL. The paired test must observe the
        # omission even though the effects of ignoring a tie look correct.
        call = "const decision=readGroup("
        mutate(folder, ROUTE, call, "if (claims.some(c=>readActive(db,c.item))) continue;\n      " + call)
        print("Blocked a silent early return before the decision", flush=True)
        mutate(folder, INTAKE, "revision,listings:index};", "revision,listings:index.slice(1)};",
               MIXED, "Every inbox row must reach the reducer")
        print("Blocked dropping the unmatched listing", flush=True)
        anchor = 'if (!db.inTransaction) throw Error("Unfenced engine observation");'
        mutate(folder, JOURNAL, anchor, anchor + """
          if (input.event.kind==="arrived") turn={acquisitionId:db.query("SELECT id FROM lifecycle_acquisitions ORDER BY id LIMIT 1").get().id,turn:999};""",
               MIXED, "An arrival has no acquisition job")
        print("Blocked forcing acquisition ownership onto an arrival", flush=True)
        call = "const { decision, next } = evaluate(state, input);"
        mutate(folder, GATEWAY, call, """
          if (input.event.kind==="arrived")
            db.run("UPDATE lifecycle_engine_events SET decision=? WHERE event_id=?",
              [JSON.stringify({effects:[{action:{kind:"lookup",page:input.event.page.id}}]}),input.id]);
          """ + call, MIXED, "Intake cannot authorize an effect before step")
        print("Blocked writing an effect before the reducer ran", flush=True)


if __name__ == "__main__":
    main()
