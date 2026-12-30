# Architectural acceptance

Run `bun scripts/stage-0b/architecture/check.ts` at the repository root.
Use `--verbose` for every finding and `--static-gate` to fail on structural
blockers. A failed control or scan always fails the command. The default
report allows us to review the old code while the replacement is absent.

## What runs now

- Build the server, worker and container entry points in memory. Check
  which named exported function declarations in the engine, worker and
  transfer modules survive bundling. A test or type reference alone cannot
  keep a function alive. This check does not cover methods, arrow functions
  or branches inside a retained function. Exercise those through the worker.

- Resolve imports across production source, including erased imports,
  re-exports, relative paths and computed loads, with History’s application
  graph. Reuse its application boundary, runtime cycle and WR01–WR10 checks.
  An otherwise clean writer scan can coexist with a family choosing the
  next action through a legitimate shared store.
- Report 20 candidate modules and three old callback declarations on the
  starting tree. A module is counted once. The callback count is separate.
  Use the [deletion plan](../../../docs/engine-adoption.md) to review retained
  helpers, the lifecycle branches in `imports.ts`, and code moved elsewhere.
  A path disappearing alone cannot establish deletion.
- In `structure.ts`, bind the reviewed production value, composition and
  reader files or directories when they exist. The three missing assignments
  block the static gate today. Every import from the engine or one reader
  must stay within that owner or reach the dependency-free values. Only the
  composition root may link the readers. The tiny temporary import graph
  exercises valid dependencies, a type-only re-export, SQLite access and a
  worker shortcut. A separate in-memory SQL mutation must trigger WR02.
- Run positive and deliberately broken inputs through the observation
  assertions. They reject hidden callbacks and getters, missing alternatives,
  unchanged experiments, forbidden model work, a different worker, a bypass
  and a late or duplicate add. These inputs never enter adoption totals.

## Evidence before admission

The [Stage 2C checks](../../../docs/engine-stage-2c.md) cover an earlier
failure than an unauthorized write. A release could disappear before the
engine saw it. The discovery checks use the resolved dependency graph to
keep matching free of imports, limit the demand lookup to database and
identity interfaces, and prevent direct imports of private ranking code.
The static gate also rejects reintroducing retired handlers, bypassing
reservation or reading publication state while enumerating feed targets.
It exercises bad dependencies and decision shortcuts in memory.

Run `bun run acceptance:mutate-discovery` with the intended tree staged.
This runs the movie worker test against a disposable checkout of the index.
It then tries two separate changes. The old query omits available movies.
An early return drops the same evidence without changing any imports.
Each run must fail on the missing decision for an equal copy. A missing
dependency, an unrelated test failure or a timeout fails the control.
Both this command and the static gate run in CI. The production files in
the caller's checkout stay untouched.

## What still needs the replacement worker

Use the real server, settings, dispatcher, worker, SQLite stores, read model
and publisher with temporary files and recording external clients. Start with
the retired workflows physically absent. Submit authenticated requests through
the normal endpoints. Capture reads before policy, raw decision inputs and
outputs **before serialization**, committed writes, calls at the external
boundary, and independently observed playback. Never insert a preselected
winner. Record tree, format, scenario, event IDs, process IDs and database
origin for every pair. Keep missing captures unproven.

| Experiment | Intervention and evidence |
|---|---|
| Decision ownership, each real format | Use two eligible offers A and B with distinct quality tiers. Save both prospects in SQLite before the first file-list decision. Run once with readers loaded. Clone the checkpoint and restart without any concrete readers, with model and family hooks trapped. Feed the same event and observed time. `assertSelection` compares the full decision and the actual metadata call. Continue replaying subsequent recorded observations through activation and retirement. New raw evidence can request a fresh read. |
| Change only one input | On separate restarts reverse the two tiers, change the format ID, and enumerate offers B then A. Reversing tiers alone switches the next call to B. Reject B under that same reversed profile and require A even with an advisory hint for B. Record the actual profile, rejection set, offer order and format ID. Normalize opaque IDs through a reversible mapping for comparison. Keep guards, member order, effects, reasons and wakes intact. The saved evidence checkpoint identifies the original snapshot before each perturbation. |
| Models disabled, same host | Trap model I/O from startup. Run a fresh download through verified playback for audiobook, ebook, movie, TV and the fictional album. `assertSharedHost` compares observed core implementation paths and registered jobs, checks required actions, rejects even a queued assistance call and checks the playable version against its proof. Add the test family between existing registrations using only declarations, reader, catalog and provider fixtures. Review the production diff and run F06 including a shared file, missing track, restart and retirement. |
| Disable the decision step | Pair each eligible request, upgrade, feed, import, rescan, recovery, defect, reuse, publication and cleanup path with a run that traps the next step before it returns a decision. Start with no previously authorized work in flight. Drain through the same deadline. `assertStopped` requires a live control and a trap hit, with zero new lifecycle writes or effects on the blocked side. Count direct file, client, destination and notification calls too. Intake receipts and diagnostic logging are separate. |
| Prompt TV acquisition | Run S02 with both push and RSS. Hold another work’s model request and the next feed poll open. Send a clear wanted episode while enrichment is queued. Require the client to accept it before releasing either barrier, then redeliver and drain. `assertPromptEpisode` checks the ordered milestones. Capture every accept including duplicates. Use a deadlock watchdog and report receipt-to-acceptance latency separately from discovery and playback. |

`observations.ts` supplies assertions for these comparisons. The production
capture adapter, process isolation, intervention hooks, case enumeration and
evidence storage remain integration work. A real runner must fail on missing
variants, reject non-data values via `assertData` alongside schema validation,
and preserve failed examples. A static pass cannot authorize cutover.
