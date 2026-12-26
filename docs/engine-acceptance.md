# Stage 0B · How we will judge the replacement

**Approved at Stage 0B.** This is the original acceptance plan. The isolated integration tree covers [initial requests](engine-stage-1.md), [assembly](engine-stage-2a.md) and [incremental discovery](engine-stage-2b.md). Production is unchanged.

[Agreed interfaces](engine-contract/README.md) · [Worked examples](engine-contract/WALKTHROUGHS.md) · [Entry points and owners](engine-entry-points.md) · [Adoption stages](engine-adoption.md)

## First demonstration after approval

On an isolated checkout with the old decision paths physically absent, request **one audiobook, one ebook, a movie and a TV batch** through the real server. Use the same worker and SQLite stores. Keep models disabled. Kill the worker after the client accepts a download and before the reply is saved. Restart with the original database and client. The request must finish with one registration, the right playable files and one eligible notification per requester. An older working copy must stay usable until its replacement is proven.

Then perform two interventions on copies of the same starting state.

1. **Remove all readers after interpretation.** Replay the saved evidence. The engine must make the same decisions for all four formats. Reverse a quality preference and watch the selected offer change. Reject that offer and observe the eligible alternative win. No search, model call or family callback can supply the answer again.
2. **Stop the decision step.** Trigger each lifecycle route that succeeded in the control run. The request may be recorded, but no new transfer, activation, notification, ownership change or deletion may follow. A route that never reaches the stopped step fails this experiment too.

**Stop after the demonstration for review.** Bring back the four traces, the restart evidence, the results of both interventions, the removed decision paths and the first failing mixed workload. Leave the replacement off the deployment branch. Partial results stay visible.

## Discovery before acquisition

[Stage 2C](engine-stage-2c.md) tests whether relevant evidence gets to the
engine when an item already plays. For matching movie and TV releases,
record the attempt to run the engine and the number of acquisitions before
the decision. Check ties and downgrades even when silence would look correct.
Run the same evidence against a waiting request and reverse the preferences
during replay. The old availability filter and an early return must both
fail the worker test for a missing decision. Keep these checks alongside the
existing upgrade, repair and conversion requirements.

## Product decisions that are easy to lose

| Case | Evidence we require |
|---|---|
| A new episode appears by push or RSS | Hold the next poll, another indexer and optional model work open. With the scheduler clock frozen, the client accepts the clear eligible episode before those waits finish. Restart and deliver it again under another provider ID. Exactly one registration remains. |
| Unknown audiobook ending | Verified parts 1–3 play if no gap is known. Deliver part 4 twice after restart. Fetch it once, keep 1–3 available until verification, preserve listening position and send no second notice. Repeat with 5 arriving before 4 and with a known missing ending. |
| Anime without an installed Sonarr | A run-specific title can make local 01 episode 13. If two tables disagree on 51, keep it unresolved even when only one answer is wanted. A second consistent label resolves it. Reject samples, archives and incompatible labels. |
| A misleading release or an opaque anthology title | Save alternatives, check one file list at a time, keep a contradicted release out of the client and respect the inspection budget across restarts. A model hint never overrides exclusions. |
| An authorized exact-copy report | Repair the affected part automatically, preserving good parts and newer fixes. No reviewer, quality gain or second opinion is required. |
| A shared pack, a missing book part, a movie upgrade and a shared seed collide | Lose the add reply, return demand during cleanup, withdraw one viewer and restart. Reconcile once, keep the remaining owner's files and let the movie switch only after its own proof. |

For episodes, measure announcement to receipt separately from receipt to client acceptance. Use a real elapsed clock for the latter. The frozen scheduler catches intentional delays even on a fast machine. A watchdog catches deadlocks. No numeric download-start target was specified. The separate O04 targets are **12 seconds for a movie and 20 seconds for a TV batch**, measured from client completion through exact availability. Record overruns for review.

## Stage 0B baseline

From the repository root with the pinned Bun version and frozen dependencies, run `bun run acceptance:plan`. It checks the declarations, the agreement between the [51 product outcomes](lifecycle-requirements.md) and History, the current entry points, the scenario assertions and the architecture checks. Deliberately bad examples must fail. The command can succeed while the application still fails the replacement criteria.

| Review area | Baseline and interpretation |
|---|---|
| Contract | Four format registrations across three families. Strict TypeScript examples and invalid combinations check the public boundary. Runtime validation still needs the host. |
| Entry points | 28 job kinds, two independent operations, 62 distinct RPC writes and 154 lifecycle or execution writes in 23 modules at `29d9b4ea`. Check non-RPC entry paths separately. |
| Behavior | 97 scenarios expand to 608 planned runs and 1,146 checkpoints. Each applicable case runs with fresh and converted data. **No replacement run is credited yet.** |
| Architecture | The original writer checks could pass while 20 old modules, three callback declarations and three missing production boundaries still blocked adoption. Run `bun scripts/stage-0b/architecture/check.ts --static-gate --verbose` to check the current tree. |
| Existing safeguards | `bun run acceptance` still measures the exact staged tree against the existing application. F02 and S02 retain earlier checks and explicitly record the missing new proof. Any old passing result describes the previous design. |

### How coverage is counted

There are 204 possible pairs of a product requirement and a production format. **180 apply**. The 24 exclusions below are explicit. F06 uses a fictional album instead of a fifth production format. TV includes anime. Each row can require several scenarios for one format.

| Requirements | Where they apply | Why |
|---|---|---|
| D02 | Movie and TV | Seerr supplies video requests. |
| D03, F04, F05, R05 | TV | Episode overlap, numbering, packs and their seeding rule need a series. |
| F02 | Audiobook | An ordered recording can have an unknown ending. |
| F03 | Movie | Separate cuts and a second 4K copy are movie requests. |
| F06 | Test album only | Proves extensibility with ordered tracks, including a shared file and a missing track. |
| Other 43 | All four production formats | Exercise the common lifecycle, including access, restart, recovery, reuse and cleanup. |

The [scenario guide](../scripts/stage-0b/behavior/README.md) explains the assertions and how to inspect the plan. The [architecture guide](../scripts/stage-0b/architecture/README.md) explains the paired experiments and their deliberate counterexamples.

## What will count as evidence

**The full scenario matrix still needs an application driver.** The scenario runner exports setup and action descriptions keyed by case ID, with no expected results. Its assertions can check captured observations today. Stage 1 exercises the authenticated server and real dispatcher for the first demonstration. A record manufactured from the expected values demonstrates nothing about Podible.

- Use disposable directories and separate databases. For conversion, create conditions through the prior build and migrate a copy. Keep the original pair for restoration. Simulate only external systems. Preserve the external client log across worker deaths. No production library, credentials, tracker requests or paid calls.
- Record the Git tree, build, database origin, format, request and event IDs, decisions before serialization, committed changes, actual external calls, current file ownership and user-visible playback. Keep expected answers out of the driver. An independent reviewer should be able to reconstruct a decision from the capture.
- Inject failures before dispatch, after external success before receipt and after commit before acknowledgment. Race withdrawal and a new owner during waits. Include late receipts, lost publication replies, missing mounts and uncertain deletion. These additional interventions must be evidenced separately wherever the fixed scenarios do not already cover them.
- Missing, duplicate, stale or unexplained observations block credit. Classify discrepancies as a regression, a corrected legacy bug, a check tied to the old implementation, or an unresolved product decision. Keep existing protections until an equivalent or stronger outcome is demonstrated.

## Review checkpoints

| Before moving on | Evidence to bring back |
|---|---|
| Stage 1, shared acquisition | The first demonstration above. Report any surviving old authority or alternative dispatch path. |
| Stage 2, harder cases | Complete the scenario matrix, repeat the no-model and unplugged-reader checks, exercise optional assistance with recorded responses, and run the fictional album through the same path without a central code change. |
| Stage 3, deletion and recovery | Resolve every listed entry point and writer. Require clean dependency and ownership checks, no independent lifecycle decisions, successful failure and restore drills, no new runtime cycles and a net reduction from the 93,081-line application baseline at `055561a4`. |
| Stage 4, separate release decision | Rehearse conversion and restoration before any switch. Only an authorized rollout can provide live evidence. Keep outstanding obligations and missing observations visible. |

Report these results separately for the integration tree, the merged code and the running build. No plan check, mock trace, or existing History score can substitute for those observations.
