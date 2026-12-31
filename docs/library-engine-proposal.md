# A library that can make a decision before a download exists

**Approved direction.** Start from the [51 product requirements](lifecycle-requirements.md).
The [2C checkpoint](engine-stage-2c.md) at `149ef887` is our comparison.
The first checkpoint runs only on the integration branch. The wider design
below describes the target, including parts that have yet to move to the engine.

## The first decision belongs to the library

Suppose an indexer announces a 1080p movie. Nobody has asked for it yet.
Podible records the arrival, finds no current reason to act and stops.
Tomorrow Alice requests it. Podible can use yesterday's evidence, check
whether the offer is still valid and inspect one torrent. **The request
and the release can arrive in either order.** Neither needs a job to
exist first.

I would build one service around one SQLite database, one pure decision
function and a small set of clients that carry out its instructions. The
unit of history is a decision about an event. An acquisition remembers
a particular goal, its items, attempts and remaining budget. It can start,
finish and disappear from active work while the same library links,
files, requests and seed obligations live on.

### What crosses the boundary

The signatures below illustrate the proposal. The names inside the
unions stand for closed data types. No callbacks or database handles enter
the two pure functions.

```ts
type Input = { id: EventId, at: Instant, event: Event }
type Decision = {
  guards: readonly RevisionCheck[]
  changes: readonly Change[]
  effects: readonly Intent[]
  wakes: readonly Wake[]
  reasons: readonly Reason[]
}

load(tx: Snapshot, input: Input): Facts
step(facts: Facts, input: Input): Decision
apply(facts: Facts, decision: Decision): Facts
execute(intent: Intent): Promise<Observation>
```

1. **Receive.** Authenticate and validate. Store each accepted lifecycle
   event once, with its origin, stable ID, time and immutable evidence
   references. Commit a feed cursor with its arrivals. Each accepted event
   stays pending until the decision commits. For a request,
   commit the demand and its first decision together before acknowledging.
   A retried command returns the original result.
2. **Decide.** Load the facts named by the event and their relationships.
   Record the observation, find affected items and resources, then evaluate
   the same eligibility, coverage, ownership and preference rules for each.
   Reserve compatible actions in stable order. A pending add blocks another
   add for that need. It leaves independent episodes free to proceed.
3. **Commit.** Check the revisions used, including absence, the full set of
   owners and any resource reservation. Save the decision, changed rows,
   pending actions and timers atomically. On conflict, reload and decide
   again. `apply` folds the changes for replay and comparison with the rows
   written. It never decides which action should come next.
4. **Act.** Claim a committed instruction, recheck its authority, execute
   that one operation and return its observation through the same input
   path. A timer becoming due is also an event. No worker holds a SQLite
   transaction while waiting for a reader, a model, a network call or Plex.

The reducer can have many helpers. A helper that evaluates competing copies
returns a comparison. A helper that checks part coverage returns positions
and gaps. Neither owns a second decision type, retry loop or persistence path.

### The smallest useful trace

Here is how I would represent a release arriving first. Each row is one
committed decision. The letters in the example are stable references.

| Event | Changes | Instruction | Reason |
|---|---|---|---|
| 1. Page P contains release R | Record P and R | Look up references for P | New evidence |
| 2. Lookup links R to movie M | Link R to M | None | No current demand or reusable files |
| 3. Alice requests M | Save her demand, open acquisition A | Read R with its neighbors | Existing evidence |
| 4. Reading supports M | Save reading, reserve attempt for A | Fetch R's declared files | Best eligible candidate |
| 5. The file list arrives | Save the exact list and revision | Read R's files | Check the proposed mapping |
| 6. File reading contradicts M | Reject this mapping, keep A open | Search a permitted source | No saved alternative |

The first two decisions have no acquisition ID. For the opposite order,
the request may have already started a search. Arrival of R can advance A
while that search is still waiting. Both orders converge on the same
candidate comparison. A late search response contributes evidence without
creating a second attempt for R.

### What does the state contain?

Load a bounded view of these relationships. The current rows are
authoritative. Keep the event, input revisions, decision and receipts for
explanation and replay. Restart reads pending work directly.

An acquisition has one checkpoint at its last committed turn. The original
request and discovery evidence accompany the decision. Each fact collection
is stored separately, so a transfer poll leaves the file lists and readings
alone. An input can be durable one turn ahead of the checkpoint. On restart
the worker processes that input exactly once under the current lease. An add
with no recorded answer is reconciled with the client before another write.

Settled instructions and replies stay in history. Registration grants,
failed reuse checks, missing layouts and repair counts survive as current
facts. The worker rechecks demand, file ownership and catalog revisions
before acting. Only diagnostics and the one-time upgrade from earlier
installations fold historical acquisition decisions.

| Facts | Example of why they have separate lifetimes |
|---|---|
| Work, subjects, requestable items, preferences and demands by actor, source and generation | A movie's 4K copy can coexist with 1080p. Dropping one of two requests leaves the other intact. |
| Arrivals, source release revisions, catalog revisions, readings and known extent | Part 5 can prove a gap while parts 1–3 still play. A listing may precede its catalog entry. |
| Acquisitions, item claims, attempts and remaining limits | Two viewers can share an open claim. A failed attempt spends its own budget once across restarts. |
| Client registrations, placements, files, exact bindings, writers and seed commitments | Three torrents can supply one book. One torrent can supply ten episodes. Two registrations can seed the same bytes. |
| Versions, destination proofs, active links, defects, progress and notices | An old proof or defect names one version. It cannot silently apply to its successor. |
| Events, decisions, instructions, receipts and wakes | A scan can discover a missing file and a tracker can delist a torrent long after acquisition finished. |

An empty set of acquisitions is ordinary state. An absent catalog is valid for
an unscoped arrival. Distinguish an unloaded relationship from a verified
empty set. If a necessary fact is missing, ask for it or wait. In particular,
an unread owner list never authorizes deletion.

## How every release gets in

The hardest choice is where to narrow the search. Running a reader per
title per release means a million pairs for 100 releases and 10,000 titles.
Filtering for missing items in SQL is cheap but hides upgrades and reuse.
I would let the engine request a **local lookup** after it records a raw
batch. A fixed, indexed query returns possible references and the evidence
for each association.
It can run immediately in the same process. This costs an extra recorded
step per batch. In return, an empty answer is visible and replayable.
The first call to `load` only needs the incoming page. The second loads
the records referenced by the result, even when several works match.
The host has no `shouldGiveToEngine` decision.

| Input to the same `step` | Changes and instructions it can return |
|---|---|
| RSS page, push, search result or rescan arrives | Save origin and revision. Ask for related catalog, prior offer and holding references. No acquisition required. |
| Lookup returns no reference | Keep the evidence and record the miss. No automatic broad search or torrent fetch. Revisit on a relevant catalog change, nearby listing or later request. |
| Lookup returns possible works | Ask the registered reader to interpret each affected group with neighboring titles, query context and the relevant catalog. Include conflicting and unrequested alternatives. |
| Reading arrives | Save it. Compare eligible contributions with the current copy, requests, pins and open claims. Consider safe reuse independently. |
| Declared files or observations arrive | Recheck the chosen mapping. Keep good contributions, reject contradictions narrowly and try an eligible saved alternative within budget. |

Use explicit IDs, source links, scoped aliases and indexed title terms as
evidence for lookup. Preserve collisions. Page broad results with stable
cursors. Storage must never filter on availability, quality, existing work
or who wants an item. A new request looks back through the same evidence.
An unrecognized abbreviation can still be missed. Retain unassigned rows
for bounded reconsideration with new context. Compare lookup against an
exhaustive reader on the small reviewed corpus before trusting the index.
Measure misses, candidates per page and time to the first eligible add.

**A clear episode proceeds on receipt.** Read the available group now, even
if it contains a single listing. Reserve dispatch capacity for new arrivals
and follow-up checks. Keep additional pages, ambiguous neighbors, optional
assistance and unrelated searches independent. No debounce timer. Only the
selected release incurs a file-list request.

The two pure family methods remain `readListings` and `readFiles`. Readers
interpret evidence. The engine owns comparisons, budgets and actions.
Optional assistance can propose cited interpretations for a whole group.
Validate them against that exact input, preserve contradictory evidence and
keep the deterministic path usable with assistance disabled. A request for
episode 13 cannot resolve a numbering conflict between 1 and 13.

### One listing, five decisions

Assume the reader identified the movie and an eligible 1080p release.
These are alternative starting states for the same reading.

| Library before the event | Decision |
|---|---|
| No demand or reusable files | Keep evidence only |
| A request is waiting for a copy | Attach the candidate to that acquisition and inspect its file list |
| A wanted 720p copy plays and there is no open claim | Open an upgrade and inspect the file list |
| Another source already supplies the upgrade in progress | Keep the alternative and preserve the pending transfer |
| An equal or better version plays | Record why the offer lost |

The first possible add comes later, after verifying identity, file coverage,
approval, space and current authority. A lookup, reading or acquisition by
itself grants no permission to download.

## Where the design could fail

| Pressure test | Required behavior |
|---|---|
| Part 5 arrives while the destination is confirming parts 1–4 | Increase the known extent. A late proof for 1–4 cannot replace the playing 1–3. Fetch the missing contribution and switch only when the longer version is verified. Keep progress and the original link. |
| Two movie upgrades finish in reverse order | Compare each proof with the **current** active version in the commit. The weaker late arrival cannot undo the stronger winner. A routine upgrade sends no second notice. |
| One episode finishes while others in the request remain missing | Publish exactly the proven items. Keep the remaining item claims and their budgets. A worker never creates another job to rediscover the gap. |
| A user reports the wrong audio in one part | An authorized exact-version report confirms that defect. Repair that part automatically. Preserve unaffected parts and ignore stale reports against newer versions. |
| A file vanishes after the acquisition ends | Find every binding. Rebuild a missing view locally if bytes survive. On uncertain mount health, wait. On confirmed loss, suppress false availability and repair only where authorized. |
| A client accepts an add and the worker dies | Persist exact client, torrent identity, placement and access mode before sending. On restart reconcile the uncertain instruction. Block competing adds until the outcome is known. |
| A second tracker offers the same files | Prove exact reusable bindings and enforce read-only access before registering. Each registration has its own identity and obligations. A mismatch stops only the affected managed registration. |
| Cleanup races a returning requester | Reserve the device and exact file revision. Recheck all owners, writers, protections, actual seed time and demand immediately before unlink. Invalidate the removal if any changed. After an uncertain result inspect the path and measure free space again. |

External calls and SQLite cannot commit together. Use stable instruction
identities, exclusive claims and a generation check before dispatch. A timed
out worker loses authority. Keep a late receipt as evidence. Never assume a
timeout proves the outside action failed. If the result cannot be established,
protect the affected resources and explain the wait. Unrelated work proceeds.

High-frequency speed and ETA samples can go directly to an authorized live
view. Lifecycle observations such as completion, a stall or lost protection
enter the reducer. Persist explicit polling deadlines for facts the client
cannot reliably push. Playback and version-bound enrichment stay independent.

### What still needs a queue?

Three indexed queries suffice for the first experiment. Find accepted
events without a decision, runnable instructions without a settled result,
and due timers. A single commit can enqueue several independent actions.
Each has a stable ID derived from the event and action, its own resource
claim, a retry limit and a deadline. Two different events can still race.
Enforce uniqueness for a live item claim and each client registration
target in SQLite. If a second plan loses that race, reload the actual
owner and evaluate again. A retry or a change of plan requires
another decision. The executor can limit concurrency but cannot substitute
an action. This is the only scheduling machinery I would build initially.

## What the current implementation earns

In the [2C captures](engine-stage-2c.md), **7 of 10 comparable handoffs**
produced the same reading under a different batch ID. The other three
gained neighbors. The sample comes from the eight detailed decision logs
on tree `0cc644e1f1cf`. The six other runs lack paired readings.

To reproduce, use the `rss-*/decisions.jsonl` captures. Follow each
`consider` with `open` or `deliver` through the next `batch` and
`listings-read` receipt. Compare the full reading after dropping only
`key.input.batch`. Five opens and two deliveries match. Three deliveries
expanded from one title to two or three. Live traffic may differ.

**Key a reading by its evidence.** Include work, catalog, format, reader,
schema, exact ordered listing and context revisions, and validated hint
revision. Keep delivery IDs as provenance. Reuse on identical inputs.
Reread when neighbors change. Rerank saved facts when only preferences change.

| Disposition | Boundary in the current tree |
|---|---|
| Keep | Public API and authorization, catalog facts, stable IDs, clients, file probes, playback and exact destination checks. Retain the acceptance cases and real-worker captures. |
| Keep under test | Pure family readers, ranking and coverage helpers, validated evidence, typed SQLite primitives. Require identical replay with readers unplugged and a changed winner when policy reverses. |
| Replace | The job-keyed journal, per-job session reconstruction, separate feed decision table, feed reservations and job admission. Use one event identity and one commit path. |
| Delete from lifecycle control | The `FeedState` and `FeedDecision` overload, `consider` as an independent decision maker, worker-selected feed routing and TV remainder admission. Keep the facts and invariant checks each protected. |
| Leave independent | Authentication, asset generation, chapter analysis, live telemetry and protocol transport. Any observation affecting the library re-enters through the same boundary. |

## First checkpoint on the integration branch

Start by removing the parallel feed contract and the requirement for a job
key on a decision. Keep unrelated services running. Do not introduce an
adapter that fabricates an empty job. Run one mixed sequence through the real
server, SQLite and worker with external systems simulated.

1. Accept a page with an unrecognized title, a movie already playing at 720p
   and a clear wanted episode. Hold another source and optional assistance
   open. Require a recorded decision for the page, including the unmatched
   row, and prompt episode acceptance with the scheduler clock frozen.
2. Replay an equal movie offer, then a better one. Require a recorded reason
   for the tie, one upgrade, no duplicate reading on unchanged evidence and
   a new reading when a neighbor arrives. Kill the worker after the add.
   Reconcile once and retain the old playback until exact verification.
3. Introduce a late request that identifies the first row. Reconsider the
   retained evidence without waiting for another RSS cycle. Then start with
   zero open acquisitions and remove a view. Require a local repair without
   a replacement download.
4. Stop the reducer before input handling. Require durable intake and zero
   unauthorized actions. Deliberately drop unmatched rows, prefilter available
   items, require a job ID or write an effect outside the commit. Each change
   must fail a specific assertion. Deny host imports of ranking rules and
   lifecycle writes outside the commit boundary. Compare replay with the
   actual stored rows after each turn.

The [97 reviewed scenarios](engine-acceptance.md)
still govern release, including conversions, access control, the fictional
album, mixed ownership and restoration. Rehearse migration on a copy, carrying
forward requests, IDs, evidence, playback links, uncertain actions and seed
obligations. Reconcile against the real external identities before resuming.
Preserve the old application and database together for rollback. No parallel
writers or deployment during the experiment.
