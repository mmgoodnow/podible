# Replace the workflow, not its wrapper

**Stage 0B is approved.** The [approved contract](engine-contract/README.md)
defines the interfaces. The [acceptance plan](engine-acceptance.md) describes
how to prove adoption. The [Stage 1 demonstration](engine-stage-1.md),
[Stage 2A assembly results](engine-stage-2a.md),
[Stage 2B discovery results](engine-stage-2b.md) and
[Stage 2C discovery decisions](engine-stage-2c.md) are isolated for review.
Wider integration and deployment remain pending.
The [first clean-sheet checkpoint](library-engine-proposal.md) gives
each decision its own event ID. Jobs still transport work. The approved
product requirements and release gates remain in force.
Keep one service, SQLite and statically linked workspaces. The measurement
baseline is `055561a4`.

**First proof: run without the old code.** Remove the book, video and
ordered workflows from a disposable integration tree. With those files absent,
request an audiobook, an ebook, a movie and a season through the real server.
Show the same worker getting each to a verified, usable copy. Kill it after
the client accepts a download and show it recovering without a second add.
Until that works, the headline is **not integrated**, regardless of how many
unit tests pass. Do not start by improving the current adapters.

## Why we are here again

The last rewrite really did share storage, leases, observation and much of
the retry loop. But we tested whether families went **through** one loop,
not whether that loop could **run without their workflows**.

In the baseline the [worker bindings](engine-entry-points.md) select four projections
for books, movies, TV and ordered items. The shared worker receives an object
containing functions for review, transfers, failure and checkpoints. Book
selection can save attempts and decide what to retry. Video selection makes
its own pack decisions. The test family assembles yet another set of functions.
Passing that test says little about the other three families.

**After interpretation, unplug the family.** Given the saved
facts and the same subsequent observations, a fresh process without any
family code must make the same lifecycle decisions. If new, uninterpreted
evidence arrives, it can ask for a reading, not for a workflow to resume.

## What replaces it

```text
   host keeps the catalog, discovery history and file observations
                  |                              |
           readListings(batch)           readFiles(one release)
                  |                              |
          prospects and leads             ordered file bundles
                  +--------------+---------------+
                                 |
                saved readings + policy + event
                                 |
               step → changes, intents, wakes, reasons
                                 |
                      apply → next state
                                 |
                 SQLite commit → host executes one intent
                                 |
                         observation → step
```

### What families interpret

Register four formats across the book, movie and TV families.
Supply field declarations, default profiles and two pure methods. Give
`readListings` neighboring titles and their query history before filtering
by title. Preserve every row, including leads that claim no coverage.
Give `readFiles` one declared or observed file list, the catalog and any
relevant title context. Return every supported bundle, unresolved possibility
and precisely scoped conflict. Preserve alternatives even if current policy
would reject them. Keep ranking, credentials, callbacks and I/O out of both
methods. Validate their outputs against closed data schemas at runtime.

### What the catalog preserves

Attach names to a work, run or edition. Keep each provider's
number table and revision. Map labels to stable subjects, including those
outside current demand. Allow multiple readings of a number and intersect
independent labels for one episode. Preserve disagreements and distinguish
explicit ranges. A TV installation can use cached public mappings and an
aired roster without a local Sonarr instance.

### What the engine decides

One pure `step` takes a bounded projection of saved facts and
a timestamped event. It returns guarded changes, individual effect intents,
wakes and reasons. `apply` folds that decision without rereading media.
Rank compatible sets by authorized coverage, current policy and work saved.
Count distinct positions and distinct transfers separately. Choose one
release to inspect, reconsider on contradiction and preserve useful partial
progress. A listing never establishes verified coverage. Allow a verified
audiobook from part 1 through every known part to play when its end is
unknown. Persist the known extent separately from the playable version.
New evidence of more parts for a wanted recording triggers automatic
acquisition of missing positions. Preserve playback and progress until
the gap-free extension is verified at the destination. Recheck demand,
ownership and the current winner before costly or irreversible actions.
An exact authorized defect report can confirm that mapping for automatic
repair. Run deterministic checks eagerly for every copy.

### What the host executes

Authenticate, build revisioned catalog and evidence inputs, load
settings, persist decisions atomically, execute one action and report the
outcome. A read or optional model call is an explicit intent. The reader
and model have no authority to issue effects. A publisher proves access to
the exact selected files. The engine decides when to retry, switch or notify.
Expose client progress through a separate authorized view. Persist lifecycle
milestones and schedule explicit recovery polls. Keep playback, chapters,
transcripts, listener feeds, thumbnails and SMTP delivery outside selection.

### What storage preserves

Keep the shared work, item, demand, acquisition, origin,
transfer, file, version and publication relationships. An acquisition can
use several transfers; a transfer can serve many items; several versions
can reference the same file. Keep each relationship explicit. Extend the
existing typed stores only for missing facts. Do not put the prototype's
whole in-memory snapshot in a database blob or add another source of truth.
Family tables may describe an edition or episode, not decide whether it is
in flight, active, replaceable or safe to delete.

**Enforce the direction of imports.** Put the value types in a small
dependency-free workspace. Both the readers and `@podible/engine` import
those types, never each other. Only the composition root links concrete
readers. The worker drives the engine and owns effect dispatch;
`@podible/lifecycle` and the SQLite adapters persist the result. Neither
the engine nor a reader imports the worker, storage, a provider or a model
SDK. Check resolved imports, including relative paths and re-exports.

## Delivery order

### 0. Freeze the test before changing the answer

Use the pinned [contract and examples](engine-contract/README.md) and the
[acceptance plan](engine-acceptance.md). Keep private samples out of Git.
Preserve the public book replay as a reference. Identify the specific
reducer, reader and ranking code to promote, and the lab-only host, test
providers and single-writer assumptions to discard. Do not ship a second
copy of the engine. Capture the baseline from the checked-out commit.

Keep the [entry point and writer map](engine-entry-points.md) up to date.
Each current job, route and writer needs a named owner and a disposition
as a command, observation, independent service or removal. Include feeds,
local imports, failure reports, periodic maintenance and admin retries.
An unclassified entry blocks the switch. Preserve public clients and
authorization, not old internal job names.

Use the [51 product requirements](lifecycle-requirements.md) as the oracle.
For each applicable format, specify starting state, event, visible outcome,
required and forbidden effects. Capture current failures as counterexamples,
not expected behavior. Keep earlier tests unless their coupling to old code
is replaced by equal or stronger outcome checks in the same change.

### Integration branch policy

Commit and push intermediate checkpoints to `mg-stage-1-integration` even
when checks fail or entire subsystems are absent. Keep the previous revision
runnable separately. Pushes run CI. Only `main` can publish a deployment.

Before each commit, stage the intended tree and run `bun run acceptance`
without changing the checkout during the run. Record the measured tree,
results, missing checks and any runner failure in the commit. If the tree
changes, stage and measure it again. Keep CI and the reviewed checks intact.
Claim replacement proof only on the shared production path.

Keep incomplete work off `main`. Before merging, require passing acceptance
and CI, the pre-release evidence below, and a release hold for the production
handoff. Keep live verification separate from the pre-merge results.

### 1. Delete first, then make all four formats work

Use the isolated integration checkout. Record missing imports and failing
journeys after deletion as the implementation backlog. Do not restore old
interfaces just to keep intermediate builds running. No runtime switch,
dual writer or automatic fallback.

| Remove as a decision maker (paths relative to the repo) | What survives |
| --- | --- |
| `src/worker/book-{input,selection,progress,registration,recovery}.ts`, lifecycle branches in `imports.ts` | Book facts, media probes, asset writing and reader verification |
| `src/worker/video-{input,attempt,selection,transfer,settlement,import,publication}.ts` | Episode numbering, file facts, naming and Plex protocol |
| `src/worker/ordered-*.ts`, ordered-only services and job machinery | A fixture using the identical registration and host as real formats |
| `src/worker/bindings/{books,video,ordered,families}.ts` as workflow factories, `Projection`, executable `Intent` and callback-based `AcquisitionPlan` | One static format registry, one dispatcher and narrow effect clients |
| Family-specific matching passes, attempt ledgers, recovery and cleanup decisions elsewhere in the graph | Catalog ingestion, destination-specific evidence and shared storage primitives |

Remove the old control flow inside `packages/engine/acquisition.ts`
too. Port a useful invariant once, not the old program under a new name.
An import error in a consumer is not permission to recreate a compatibility
facade. Prove the first demonstration on real SQLite and temporary files,
faking only external systems. Use the real settings, request, dispatcher,
read model and publisher boundaries. No direct insertion of already matched
offers, ready versions or successful receipts as a substitute.

Prove control in both directions. First make the decision step refuse to
run: no route may acquire or publish anyway. Then use a test policy that
reverses the preference between two eligible copies. Keep both raw offers,
the same saved readings and a recording of the commands. All four formats
must switch winners without invoking a reader, model or family hook again.
Change the selected copy to a known bad one: all four must refuse it even
if a model hint supports it. Make CI fail if a provider preselects the winner.

### 2. Make the difficult cases the design test

Run these through that same entry point, not through a parallel harness.

| Pressure test | Required result |
| --- | --- |
| An audiobook in three transfers; a separate ebook and requested dramatization | One ordered recording with no known gaps, no mixed performance, independent availability and no competing replacements |
| Two viewers request overlapping episodes; one pack contains a double episode and misses another | Share covered files, seek only missing episodes, never pause another viewer's pack |
| Regular and 4K movies; two upgrades race an old copy | Keep both requested items, compare against the latest winner, switch only after exact verification |
| Search, RSS, existing files and saved alternatives describe the same content | Preserve source identities and query provenance. Reuse exact bindings and saved alternatives without searching again |
| Reverse a batch or restart midway through it | Equivalent offers do not change the chosen transfer set for the same facts; prefer one sufficient transfer over redundant ones. Explain any real tradeoff |
| A part-specific anime name, paired episode numbers, two conflicting series maps and a sample | Keep aliases scoped, intersect independent labels, withhold ambiguous matches and exclude extras even with a confident model hint |
| A five-part pack, five individual releases, a duplicate and a run with no stated end | Count positions separately from transfers. Preserve unknown endings and known gaps. Publish verified parts 1 through the highest supported position when the end is unknown. Hold known gaps and missing endings |
| A matching part 4 surfaces after 1–3 were published, or 5 appears before 4 | Acquire only the missing parts, keep the earlier recording playable and extend it once without duplicate notices or loss of progress |
| An eligible episode arrives while additional feed results and optional model work are pending | Start checks on receipt, then dispatch the eligible add without waiting for a batch. Measure first receipt to client acceptance and prevent duplicate adds on redelivery |
| An opaque anthology title, a misleading first hit and a saved second hit | Inspect one release at a time, retain the fallback and charge attempts to the same acquisition |
| A report against an old copy or one part of the current copy | Keep a newer fix. For the current version repair only the affected mapping and retain compatible parts |
| Cross-seeding, lost add reply, device pressure and new demand during cleanup | Reconcile first; never repair into shared data or eagerly rehash it. Honor actual tracker obligations and check owners again before removal |
| Add a test-only family between existing registrations | Only declarations, a reader, test catalog and provider data change. No new central case, job, persistence writer, policy callback or worker |

Model assistance is optional. Always save a deterministic reading. With
assistance enabled, a bounded batch can receive one call even when local
rules find no uncertainty. A hint can cite spans, a supplied title group,
a number table, an edition relationship or a property. Bind it to the exact
evidence, catalog, reader, schema, model and prompt revisions. Run the same
pure method again with validated hints. Preserve independent conflicts and
alternatives. An invalid, stale or missing reply leaves the baseline usable.
Unresolved mappings can wait for new evidence or yield to the next lead.
A profile change alone needs no new inference.

Keep the real failures in the gate: three numbered M4B sets where the largest
file alone was recorded; a story confused with another author's similarly
named story; and numeric ebook filenames with insufficient identity evidence.
Require corroboration or abstention. A plausible opinion is not proof. Replay
recorded answers offline in CI, including bad ones. Score live evaluations
separately; no private exports by default. Repair existing incomplete books
as a separate, verified operation, not a side effect of migration.

### 3. Prove one writer and remove the escape routes

One short SQLite transaction checks the lease and relevant revisions, saves
the decision and reserves a stable command ID. Perform I/O outside it. A
second fenced transaction records the receipt and advances the work. A
timeout is unknown, not a failed effect. Reconcile using the original client,
identity and destination before retrying. Reject stale replies without losing
track of externally accepted operations.

Inject failure before dispatch, after external acceptance but before saving
the reply, and after commit but before acknowledgement. Race a second worker,
withdrawal and a new request at each wait. Repeat on a fresh install and
converted data. Verify visible results, exact file ownership, notices,
retries and the absence of duplicate effects, not just journal entries.

Move feed matching, recovery, reuse, eviction and publication reads onto the
same facts. Delete superseded writers, payloads, stages and shims. Update
the existing surface guard in `test/architecture/application-surface.test.ts`
with an explicit old-job-to-new-event mapping and conversion tests, not a
smaller expected count. Preserve historical activity without dispatching
obsolete payloads.

### 4. Cut over once, then prove it on Cyprus

Preserve the book library, playback identities and URLs, reader progress and
active book work. Old non-book selections, playback views and acquisition
history can be discarded. Across all media, account for in-flight effects
and client registrations and protect seeding obligations before retiring
anything. Keep anything whose ownership or obligations are uncertain.

Cyprus is the only deployment. Inventory its actual schema, queued work,
in-flight effects, active versions and seed commitments before designing a
one-time conversion. Rehearse against an isolated snapshot with integrations
disabled. Drain or map every pending operation, including uncertain adds.
Compare book identities, memberships, reader URLs and progress, plus all
cross-seeds and obligations, row by row. Stop on unknowns. Test restoring
the old image and its matching database. No permanent compatibility readers.

Treat the production switch as a separate release decision **before any
push that can activate it**. Use normal CD. Fence intake and writers, take
a final consistent backup, repeat the verified handoff, start one new writer
and verify its build and schema. If release automation cannot hold that
fence, fix it first. Roll back as a pair with writers stopped; reconcile
post-backup client, filesystem and publication effects before resuming.
Disable destructive cleanup until reconciliation passes.

Record a trace from a real request through the deployed binary to a verified
reader or Plex result for audio, ebook, movie and a TV batch. Verify a real
upgrade with the previous copy still usable, a saved-alternative cross-seed,
a restart with work outstanding, and normal test cleanup respecting seed
time. Use approved test requests. Never shorten the minimum for a test.
Record missing live events as pending. A browse check, dry run or local
fixture is not live evidence. Check the 12 s movie / 20 s TV goals separately.

## How we know it is done

Show these rows as a commit series in History. Start each at **unproven**.
Show the exact tree, numerator, denominator, failing examples and net lines
added/removed. Report integration, merged code and deployed proof separately.
No weighted percentage. No credit for passing through a common function.

| Gate | Evidence required |
| --- | --- |
| Real adoption | 4/4 format traces with old modules absent. Block the new decision step and every exercised lifecycle route must stop before its next effect |
| Decision ownership | Replay saved facts without readers. The shared rule change moves all four winners. Rename format IDs and permute equivalent offers: normalized commands stay the same. No executable values cross the data boundary |
| Product behavior | 51/51 outcomes on replacement paths, all applicable format cells, mixed workloads, negative and restart cases. Prior application safeguards still pass or have reviewed equivalent proofs |
| Deletion | Zero old workflow implementations, bypass writers or unclassified entry points. Static dependency rules plus deliberately failing examples: hidden callback, direct write, family-specific retry, test-only shortcut |
| Extensibility | Test family passes the same host, SQLite, failure and retirement suite without editing central production code |
| Simplicity | Net application reduction against 93,081 lines; report removed decision owners and dependencies too. No new runtime cycles. No credit for relocating code or compacting lines |
| Release | Successful handoff and restore rehearsal, running build verified, all live journeys above evidenced. Outstanding seed waits stay visible |

Baseline: History's `consolidation.sizes` at `055561a4` counts 93,081 app and
103,298 test lines. `bun scripts/history/application-metrics.ts 055561a4`
reports 21 modules in cycles including type imports and zero in runtime
cycles. A narrower physical count is 5,262 lines across 17 files:
the book, video and ordered rows above excluding the three input files,
including `imports.ts`, plus the three family binding files excluding
`families.ts`. This is a review surface, not a deletion forecast.

**Operating rule:** the architect owns the contract, executable gates,
integration tree, deletion review and release evidence. Delegate by
responsibility: decision engine; transaction and effect host; readers and
catalog facts; provider clients; independent scenario verification. Never
assign three teams to build three end-to-end workflows. Integrate against
one failing mixed journey. Each checkpoint reports what now works end to
end, what old authority disappeared, and the next blocking observation.
Review blocks on product risk or a violated boundary, not unrelated polish.
