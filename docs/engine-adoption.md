# Replace the workflow, not its wrapper

**Proposed, not started.** Baseline: `055561a4`. This is the execution plan
for replacing Podible's media lifecycle. It does not authorize a deployment.
Keep one service, SQLite and statically linked workspaces. Rewrite the part
that decides what happens next, not the whole application.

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

Today [bindings](../src/worker/bindings/families.ts) select four projections:
book, movie, TV and ordered. [The shared worker](../src/worker/acquisition.ts)
receives an object containing functions for review, transfers, failure,
checkpoints and more. [Book selection](../src/worker/book-selection.ts) can
save attempts and decide what to retry. [Video selection](../src/worker/video-selection.ts)
prepares its own pack decisions. The [test family's path](../src/worker/ordered-input.ts)
assembles a different set of functions. Calling these objects evidence
does not make them data. A synthetic fourth family using its own path proves
very little about the first three.

The new test: **after interpretation, unplug the family**. Given the saved
facts and the same subsequent observations, a fresh process without any
family code must make the same lifecycle decisions. If new, uninterpreted
evidence arrives, it can ask for a reading, not for a workflow to resume.

## What replaces it

```text
Requests, Seerr, search, feeds, rescan, manual import, recovery
              | authenticated commands and observations
              v
     Catalog + inventory --> family.read --> facts or uncertainty
                                                |
                      optional model opinion -->| validate
                                                v
           saved facts + current policy + event
                           |
                  ONE decision engine
                           |
            state changes + commands + reasons
                           |
         SQLite transaction -> worker -> one external action
                  ^                            |
                  +-------- observation -------+
```

**Family:** each of the four formats supplies property declarations, default
quality profiles and one pure `read(catalog, manifest)` method. The catalog
describes the work and its independently requestable items. The manifest
describes one offered inventory. A reading maps items to file indexes,
order, part counts, edition facts and quality tags, or explains uncertainty.
For example, TV can recognize that one file contains two episodes. It cannot
choose whether to buy the pack, start a transfer or mark either episode ready.
No credentials, clocks, I/O, callbacks inside data, database handles or
family-specific executable policy. Validate at runtime, not just in TypeScript.

**Engine:** a deterministic step takes a bounded slice of persisted state
and an event; it returns changes, commands and reasons. It owns demand,
eligibility, ranking, selecting a set of offers, reuse, retries, waking,
activation, repair and retirement. A request for another cut or narrator
creates a distinct item; a new quality preference re-ranks saved facts.
Initial acquisition, upgrade and repair differ in what they must improve
or replace, not which program runs. Cross-seeding uses the same inventories
and transfers, but cannot replace the active edition.

**Host:** authenticate, translate catalog records and provider results,
load settings, execute one command and report the result. Integrations can
know the protocol, not the next lifecycle step. One publisher might prove
an exact Plex path and another a playable reader asset. Neither decides
when to retry, replace or notify. Keep chapter analysis, transcripts,
podcast feeds, streaming, reader progress, covers and SMTP outside the
engine. They consume stable version IDs and events. Chapters and thumbnails
do not delay availability; SMTP failure cannot restart acquisition.

**Storage:** keep the shared work, item, demand, acquisition, origin,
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

Bring the standalone prototype's contract, examples and public book replay
into the repo as a pinned reference. Keep private samples out of Git. Identify
the specific reducer, reader and ranking code to promote, and the lab-only
host, test providers and single-writer assumptions to discard. Do not ship
a second copy of the engine. Capture the baseline from the checked-out
commit, not a moving dashboard or a chat transcript.

For every entry in [job policy](../src/job-types.ts), every request route
and every writer of lifecycle state, record its current owner and disposition:
new command, observation, non-lifecycle service or delete. Include feeds,
local imports, failure reports, periodic maintenance and admin retries.
An unclassified entry blocks the switch. Preserve public clients and
authorization, not old internal job names.

Use the [51 product requirements](lifecycle-requirements.md) as the oracle.
For each applicable format, specify starting state, event, visible outcome,
required and forbidden effects. Capture current failures as counterexamples,
not expected behavior. Keep earlier tests unless their coupling to old code
is replaced by equal or stronger outcome checks in the same change.

### 1. Delete first, then make all four formats work

Use an isolated, non-deploying integration checkout for the deliberately
broken interval. Keep the previous revision runnable separately for
comparison. No broken pushes, runtime switch, dual writer or automatic
fallback. Record the missing imports and failing journeys after deletion.
That list is the implementation backlog, not a reason to put the files back.
While the tree cannot pass acceptance, publish local measurements keyed by
tree, not fake green commits. Once it passes, use the repo's normal staged
acceptance and commit rules. Arrange a release hold before merging any
replacement code that would otherwise go live on push.

| Remove as a decision maker (paths relative to the repo) | What survives |
| --- | --- |
| `src/worker/book-{input,selection,progress,registration,recovery}.ts`, lifecycle branches in `imports.ts` | Book facts, media probes, asset writing and reader verification |
| `src/worker/video-{input,attempt,selection,transfer,settlement,import,publication}.ts` | Episode numbering, file facts, naming and Plex protocol |
| `src/worker/ordered-*.ts`, ordered-only services and job machinery | A fixture using the identical registration and host as real formats |
| `src/worker/bindings/{books,video,ordered,families}.ts` as workflow factories, `Projection`, executable `Intent` and callback-based `AcquisitionPlan` | One static format registry, one dispatcher and narrow effect clients |
| Family-specific matching passes, attempt ledgers, recovery and cleanup decisions elsewhere in the graph | Catalog ingestion, destination-specific evidence and shared storage primitives |

Remove the old control flow inside [the engine itself](../packages/engine/acquisition.ts)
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
if a model recommends it. Make CI fail if a provider preselects the winner.

### 2. Make the difficult cases the design test

Run these through that same entry point, not through a parallel harness.

| Pressure test | Required result |
| --- | --- |
| An audiobook in three transfers; a separate ebook and requested dramatization | One ordered complete recording, no mixed performance, independent availability and no competing replacements |
| Two viewers request overlapping episodes; one pack contains a double episode and misses another | Share covered files, seek only missing episodes, never pause another viewer's pack |
| Regular and 4K movies; two upgrades race an old copy | Keep both requested items, compare against the latest winner, switch only after exact verification |
| Search, RSS, existing files and saved alternatives describe the same content | One identity with provenance, one inspection decision per evidence revision; reuse alternatives without searching again |
| Reverse a batch or restart midway through it | Equivalent offers do not change the chosen transfer set for the same facts; prefer one sufficient transfer over redundant ones. Explain any real tradeoff |
| Seed-only reuse, lost add reply, device pressure and new demand during cleanup | Reconcile first; never repair into shared data or eagerly rehash it. Honor actual tracker obligations and check owners again before removal |
| Add a test-only family between existing registrations | Only declarations, a reader, test catalog and provider data change. No new central case, job, persistence writer, policy callback or worker |

Model assistance is an **evidence command**, not a second planner. Try
deterministic interpretation first. For uncertainty, send readable, bounded
metadata via the configured provider; validate returned indexes, exact
identity, coverage and order. A contradiction or unresolved ambiguity goes
to review. The model cannot choose the next action. Record evidence revision,
model and prompt version. A profile change alone does not repeat inference.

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
the [existing surface guard](../test/architecture/application-surface.test.ts)
with an explicit old-job-to-new-event mapping and conversion tests, not a
smaller expected count. Preserve historical activity without dispatching
obsolete payloads.

### 4. Cut over once, then prove it on Cyprus

Cyprus is the only deployment. Inventory its actual schema, queued work,
in-flight effects, active versions and seed commitments before designing a
one-time conversion. Rehearse against an isolated snapshot with integrations
disabled. Drain or map every pending operation, including uncertain adds.
Compare identities, memberships, reader URLs, progress, cross-seeds and
obligations row by row. Stop on unknowns. Test restoring the old image and
its matching database. No permanent compatibility readers.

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
