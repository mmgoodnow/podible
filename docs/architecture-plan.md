# Podible architecture plan

Make the shared media engine responsible for shared behavior. Keep one self-hosted service. Replace replay with small, explicit operations in the application database, without sacrificing crash recovery or seeding obligations.

## Active decision: replace the family-specific lifecycle

The previous plan shared a loop but left three different stores and several
independent definitions of demand. **That is not consolidation.** This decision
supersedes the plans below. The destination is one SQLite database, a single
service, and statically linked private workspaces. No runtime plugins. Accept
breaking internal changes; do not compromise rollback or seed obligations.

The test of completion is deletion: adding an album must not require new
acquisition, transfer, ownership, publication, scheduling or retention tables,
or new conditionals in their owners. A passing isolated album test is evidence
for one layer, not for integration with the server.

### Attack plan (2026-12-16, local main)

**The remaining problem is who directs the work.** Shared storage and
the acquisition loop are real. But an adapter can still run an entire
workflow. Adding a family means deciding how to put those pieces together
again. This order supersedes earlier next steps and percentage estimates.

```text
Today: request -> dispatcher -> shared lease and waits
                                  | movie     -> assemble stages -> acquire
                                  | TV        -> assemble stages -> acquire
                                  | book      -> acquire -> separate download/import jobs
                                  | item      -> assemble stages -> acquire (album test)

Goal:  request -> dispatcher -> one persisted acquisition -> verified versions
                                    |          |
                              family rules   client, storage and publisher I/O
```

Evidence: [five handler entries](../src/worker/media-adapters.ts) share
[a claim wrapper](../src/worker/acquisition-operation.ts), but its run
callback can return the next transition. [Movies](../src/movies/acquisition.ts),
[TV](../src/tv/acquisition.ts), [books](../src/worker/acquire.ts) and
[items](../src/worker/item-operation.ts) each configure
[acquire](../packages/engine/acquisition.ts). [Book downloads](../src/worker/downloads.ts)
can resume separately. The [album test](../test/integration/album-lifecycle.test.ts)
injects the item registry and services into the actual server and dispatcher.
It proves the extension works, not that normal requests use that implementation.

**Boundary:** job types identify existing work, not different algorithms.
The worker loads the persisted choice, covered items, transfer parts and
publication evidence under the claim. The engine picks the next action,
records intent before writes and reconciles uncertain results on restart.
Families interpret offers, coverage, preferences and file contents. Providers
perform effects and report evidence. Neither schedules the next step.
Keep the existing engine; don't promote the item worker to a parallel platform.

| Order | Change and deletion | Evidence required to move on |
|---|---|---|
| 1. Movie + album | Put normal movie requests and the synthetic family through one stage builder and restart path. Remove their independent orchestration for initial acquisition and upgrade. Keep existing request and job IDs. | Through the server and dispatcher, interrupt registration and publication separately. Both resume without a second write; failed verification leaves the old version active. The test adds a family and fake external services, not a workflow. |
| 2. Packs + multipart | Move TV and books onto that path. One acquisition owns many items and many transfers. Preserve existing producer IDs as evidence, not independent control loops. Delete delegated vs inline progression and family acquisition runners. | One pack covers several episodes; several parts form one edition. Restart with one part missing, withdraw one requester, then finish. No duplicate add, incomplete publication, stopped shared pack or substitution of an explicit performance. |
| 3. Reuse + repair | Use the same choice, inventory and registration history for reuse and replacement. Delete independent receipt-based recovery decisions. Keep seed-only registration incapable of downloading repair bytes. | Lose a client reply, report a defect during registration, restart. Account for the actual client registration even if commit was refused. No second add or silent orphan. |
| 4. Withdrawal through retirement | Remove the item worker's private retirement sequence and parallel cleanup decisions. Drive grace, eviction, restoration and seed review from shared demand and ownership. | Run the same interrupted cleanup scenarios across all four families. Returning demand, unknown ownership, shared files and unmet seed time must each prevent unsafe removal. |
| 5. Enforce and release | Restrict workflow entry points and writes to their owners. Remove remaining bypasses. Check activity, diagnostics and metrics against the same decisions. | Mixed workloads on fresh and converted copies; unknown family rejected before effects; lease stalls bounded; full acceptance, independent review of demonstrated risks, parity and previous-image restore. |

**How to pick the next change:** start at the first unmet row. Follow one
real request across a restart and identify the production code that will
disappear. A helper extraction, test count or file move is not a milestone.
Report which paths converged, what was deleted, what was exercised and
what still diverges. Interrupt for reproducible safety failures, not
speculative review suggestions. No new general migration framework for one
installation. The revision 35 release gate below is separate from local work.

### Production handoff (2026-12-15 Pacific)

Cyprus switched to revision 31 on CD build `2dd217dc`. No automatic
conversion on startup. Removing the old runtime paths does not depend on
worker consolidation. Do not maintain dual writes. Keep the previous image
and closed original for rollback, not a converter in each release. The new application
refuses databases without an installation marker before switching journal
mode. Tests use an [empty schema 74 fixture](../test/fixtures/pre-cutover.sql)
instead of shipping the historical installer. Use the pinned old image with the original closed database
for rollback rehearsal, not the new binary on unconverted storage.

**Revision 35: local only, coordinated cutover required before pushing.**
Cyprus is the only deployment. New installations start at 35. The old
primary key could only represent one transfer per acquisition per version.
The file, transfer and release now carry a part number. Staging two parts
records one acquisition, not a second synthetic acquisition just to store
the remaining files. Existing contributions keep their IDs at position zero
within each historical acquisition. Delegated book jobs still have their
own producer identity; this does not merge the two execution paths.

Do not send this build through CD against an unprepared database. With
explicit approval, drain and stop writes, keep the prior image and closed
original, and use a self-contained SQLite backup (`VACUUM INTO`).
`bun run scripts/prepare-multipart.ts BACKUP NEW_FILE` accepts revisions
31 through 34, expands the keys only on a private copy, checks the rows,
integrity and foreign keys, checkpoints it and refuses to overwrite a file.
Compare with the original and rehearse the previous image before switching
the database and releasing via CD. Before new writes roll back by pairing
the old image and original; later writes require reconciliation.
Startup refuses an unprepared schema. Never rebuild lost writer grants or
multipart choices on restart.

Local evidence: the actual 34 build (`3c88b816`) staged two parts; the copy
resumed, activated, reused all three files and nominated both transfers
after withdrawal. The prior build reopened the original. The real dispatcher
album test checks one acquisition, two correct file bindings, restart after
a lost add reply and seed-gated removal. Independent in-memory review
confirmed misindexed files or a lost second part blocked both nomination
and retirement authorization for both transfers. No live rehearsal or switch.
The [local rehearsal](../scripts/check-worker-upgrade.ts) now repeats the
34 multipart scenario and uses `2dd217dc`
to create a mixed library. It compares the prior rows after upgrade, exercises
a queued book writer and reopens a separate restore with that same build.
It also tests four interruptions with the previous dual worker. This replaces
the old Reflow database-pair rehearsal and the matrix of development builds;
it is not evidence of a second live cutover.

- Restored a closed backup using the previous `0876077b` image twice in
  isolation. Compared book selections, users, sessions and operation states
  with a separately converted copy. Tested the staging command in `e187308b`.
- After the supervisor confirmed a clean drain, staged the final database
  separately. Compared all 24 old relations and seed history, verified
  access and job parity, and reopened the result. The operator wrapper
  missed a SQLite import for the final journal check; completed that check
  separately before switching. Retained the closed original and atomically
  replaced the database. Rechecked revision, foreign keys, no work in flight
  and counts before resuming: 9,960 operations, 20 users, 61 sessions,
  1,959 active publications, 374 versions, 2,609 files, 479 transfers and
  663 seed history records. No unresolved origin holds.
- After resume: HTTP 200, one server and one daemon, no old relations,
  69 book selections readable and 2,463 distinct active files present at
  their expected sizes (not a playback test). Fresh telemetry for 478
  registrations; one unchanged unknown observation. The 116 transfers
  without file links already existed in rehearsal: 107 on finished attempts
  and nine unattached. They do not authorize deletion. No automatic cleanup
  or restore of the old database after effects resume.

### Application cleanup after handoff

- The running application has one schema. Removed pre-conversion reads,
  writes, layout branches and the alternate generated database type.
  [Boundary tests](../test/unit/media-boundaries.test.ts) guard against
  bringing those branches back. Only the cutover fixtures reconstruct
  old book outputs, multipart choices and recovery decisions. Fresh installs
  create the operation marker atomically, without fabricating a migration
  history. A missing marker blocks startup even with an empty queue.
- The two-database Reflow importer was retired after the only deployment
  switched. Archived job results remain readable and retryable. Keep the
  closed backup with its matching build. The staging CLI is retired; the
  old schema and conversion entry points are now test fixtures only.
  This does not affect Sonarr/Radarr library import.
- Independent review reproduced a held movie source that blocked file
  reuse but not republication. The [publication gate](../src/media/release-health.ts)
  now checks the same [denial evidence](../src/db/lifecycle/origins.ts)
  as file reuse. A hold cannot authorize replacement or retirement.
  [Regression](../test/integration/release-health.test.ts) failed before the fix.
- [Shared origin proof](../packages/lifecycle/inventory.ts) checks the whole
  version before selecting one file. Video repair and season retirement use
  the imported release, not the registration's first listing. Local tests
  reproduced retirement without a release pin and partial-file acceptance.
  The [album test](../test/integration/album-lifecycle.test.ts) verifies a
  missing pin prevents registration and restoring it permits retry.
- Ordered choices and writer grants now belong to the shared schema.
  Publication, reuse and retirement check the selected transfers, releases,
  writer assignments and file membership together. Contributor IDs are opaque,
  not a way to infer part order. Local book, TV and album tests broke these
  links after publication: neither the library nor the original download
  could authorize another seed. Independently adopted files remained usable.
  This does not yet unify scheduling of delegated and inline writers.
- Build `45587fc9` passed [CD](https://github.com/mmgoodnow/podible/actions/runs/49707091630),
  including the real Transmission lab, browser suites and Watchtower trigger.
  This is not an independent read of the running container.

### Restarting a publication (local verification)

The [activation engine](../packages/engine/activation.ts) checks the input
inventory separately from the subset still wanted. A changed file or source
blocks promotion even if the publisher acknowledges the same paths. The
[waiting operation](../src/worker/publication-wait.ts) keeps the fingerprint
through wake, failure and manual retry. A retry renews time, not evidence.
Only pre-existing v1 waits can lack the fingerprint.

- [Movie restart](../test/integration/movie-maintenance.test.ts) cannot recreate
  a missing source from instructions. A replacement file at the same path
  and size also fails. The file check uses filesystem metadata, not a read
  of the media payload.
- [TV restart](../test/integration/tv-acquisition.test.ts) can finish a normal
  sealed publication with Transmission offline. Changing the adopted path
  blocks promotion. Both cases make zero transfer reads after restart. Old
  unsealed attempts still check their source; a season upgrade additionally
  proves the complete pack and roster before replacing episodes.
- [Album verification](../test/integration/album-lifecycle.test.ts) uses the
  same inventory gate and still needs exact publisher receipts. Withdrawal
  can retract obsolete submissions without granting permission to promote.
  Books verify local files at import and recover committed outputs; the
  separate producer checkpoints and publication cleanup paths remain open.

### Worker capacity (local verification)

The [operations package](../packages/operations/admission.ts) gives foreground
acquisition, download and import jobs one four-slot budget within the eight
worker slots. Previously books could start one search, movies and TV two
each, and a new family had its own quota. Per-item locks still apply. A
waiting transfer releases its slot. Reuse has a separate background limit.

- [Two SQLite connections](../test/integration/movie-maintenance.test.ts)
  admitted one movie, series, book and synthetic album together. Another
  movie waited until the album parked. A second writer for the original
  movie still had to wait for that movie.
- [Dispatcher tests](../test/unit/operation-dispatcher.test.ts) admitted
  four independent books, not two: local handlers and their live leases
  count only once. After cancellation, a replacement dispatcher sharing
  the worker's lock set still waits for the old I/O to settle. A separate
  process sees live leases only, not cancelled I/O. Keep one daemon.

### Inspection handoff (local verification)

Books and video share the [inspection checkpoint](../src/worker/transfer-wait.ts).
Movies and TV now use one [probe and adoption path](../src/worker/video-import.ts).
The [movie restart tests](../test/integration/movie-maintenance.test.ts) interrupt
after review and reopen SQLite. An unchanged source needs no new search,
transfer poll, probe or review. File listings and physical identities are
still checked. Replacing the file during review or restart, or changing the
transfer receipt, prevents publication. Books still select files separately.

### Cross-seeding and backfill (local verification)

The dispatcher, integration tests and Transmission lab now enter the same
[seed operation](../src/media/cross-seed.ts) and
[backfill operation](../src/worker/backfill-operation.ts). Removed the
replay drivers and their sleeps. A new seed and a restarted seed both
verify the saved layout before starting; neither recreates it to verify it.

- [Seed interruption](../test/integration/cross-seed.test.ts): abort the
  registration write after reserving the torrent. Retry verifies the existing
  reservation; one add and one resume, not a second add.
- [Backfill interruption](../test/integration/cross-seed-backfill.test.ts):
  abort the next-round checkpoint after recording progress. One provider
  search, one child job, one count. A failed provider can be retried without
  expanding the original inventory.
- This retires two alternate execution paths, not all replay helpers.
  Feed matching, acquisition and import still have separate paths to reconcile.

### Feed dispatch (local verification)

Books, movies and TV now give [one engine](../packages/engine/feed.ts)
their release coverage and enqueue actions. The engine drops handled
offers before checking overlap, waits only for busy work and commits all
batches with their receipts per scope. Rematching changing episode coverage
stays outside SQLite writes. [Movie redelivery](../test/integration/indexer-feeds.test.ts)
no longer waits for its own acquisition. Matcher inputs are isolated from
the authoritative rows. The change removes 130 net backend code lines.
Feed dispatch does not yet unify the acquisition jobs it starts.

### Transfer observation (local verification)

The [engine](../packages/engine/observation.ts) uses a clock per transfer
for books, movies, TV and general item jobs. A group shares one network
probe, not one progress deadline. [Album tests](../test/integration/album-lifecycle.test.ts)
reproduced a missed sibling wake and an indefinitely stalled part before
the change. All members now subscribe before one snapshot. After restart,
the same writer waits through an outage, then replaces the choice once for
the stalled part. A rechecking client cannot authorize retirement.
Book parts still have separate writers; the observer cannot act under a
sibling's lease.

**Revision 33:** [All subscriptions](../src/worker/transfer-wait.ts) use
ordered members and one wake query. The first read runs under the original
lease instead of scheduling an extra turn for books, movies and TV. The
[group test](../test/integration/transfer-group.test.ts) reproduced a missed
completion on first enrollment. Peers now subscribe before the first read
and remain due if the observer crashes. A concurrent signal invalidates the
observer's snapshot of the peer, including across restart.

Local evidence: [operation tests](../test/unit/operations.test.ts) interrupt
the checkpoint upgrade from 31 and 32 and retry without losing clock, owner
or attachment. Separately, build `f5c9c5a1` wrote a sleeping transfer to a
scratch database. Its upgraded copy retained the deadline, attachment,
offline state and byte count and accepted a wake; the old build reopened
and woke the untouched original. No live database was used.

### Exact release and transfer links (revision 34, local evidence)

Two valid transfers and two valid releases do not authorize four combinations.
The engine records the actual pairs in `lifecycle_source_pairs` when attaching
sources. Selection, book writers, version provenance and reuse check those
links instead of combining independent lists or replaying event history.
Review caught a gap for book writers without an edition: losing the link
could turn a torrent-backed import into a local import. All four revision
fixtures reproduced this. Enqueue and execution now distinguish no transfer
from a transfer with missing proof.

The isolated revision 31 mixed-library upgrade and previous-worker restore
passed. A separate local two-track database made with `ae77b85a` (33) kept
both real pairs on upgrade, rejected both crossed pairs and passed SQLite
integrity and foreign-key checks. The old build reopened the untouched
original. This does not verify the running Cyprus revision or unify the
separate inline and delegated workers.

Book output checks, item publication and video repair now read the same
verified contributions from [inventory](../packages/lifecycle/inventory.ts).
Two tracks may share a file, but not assign it to different parts of the
same version. A two-track regression reproduced reuse accepting conflicting
assignments even with an internally consistent manifest. The version-wide
check now blocks publication, reuse and retirement before filtering by item.
Revision 35 supersedes the separate contributor writes for new inline jobs.

**Superseded by 35:** the writer grant importer, checkpoint conversion and
source backfill now run only in the [offline tool](../scripts/prepare-multipart.ts),
not in the shipped service. Startup rejects 31 through 34 before changing
journal mode. The architecture check forbids ALTER and DROP TABLE throughout
the runtime database modules. Retain the old image with its matching backup.

### Pinning local publication evidence (local only)

Requested audiobook publication used to read the files, check the request,
then read a second set of bindings. A path change between those reads let
the first files verify the second selection. A regression reproduced a
successful return with a nonexistent replacement path.

[activateSelection](../packages/engine/activation.ts) now takes the evidence
and identities from one read, verifies those files, then compares against the
current bindings under the commit lock. Requested editions, initial book
selection, repairs, upgrades and committed book/video recovery share that
decision. [Directed import tests](../test/integration/directed-book-parts.test.ts)
cover a path change both before verification and at commit. This does not
merge job scheduling or replace external publisher receipts with local file
checks.

### Code size checkpoint

Count committed code, not additions, with `cloc --git --quiet --by-file --json --skip-uniqueness --include-ext=ts,tsx,sql,css,swift REV`
(cloc 2.08). Sum the code field for each path. Backend means src/ and
packages/, including SQL, generated declarations and offline migrations.
It is not a count of code reachable from the running server.

| Code lines | Dec 1 (83b6bde0) | Dec 15 (reuse cleanup) | Change |
|---|---:|---:|---:|
| src/db/, src/db.ts and src/repo.ts | 3,835 | 8,486 | +4,651 |
| packages/ | 0 | 3,817 | +3,817 |
| src/media/ | 15,617 | 18,094 | +2,477 |
| src/worker/ | 2,538 | 4,885 | +2,347 |
| src/library/, src/movies/ and src/tv/ | 24,626 | 25,052 | +426 |
| Remaining src/ | 10,993 | 11,139 | +146 |
| **Backend** | **57,609** | **71,473** | **+13,864** |
| test/ (separate) | 59,164 | 79,445 | +20,281 |

The backend grew from 59,792 on Dec 13 (23e6f3b7) to 65,057 on Dec 14
(51849756) and 71,996 at cutover (2dd217dc). The single-schema change
(45587fc9) removed 791 net backend code lines in that commit alone.
After the table above, shared feed dispatch reduced the backend to 71,343
(`2571d50a`). Removing startup upgrades for development builds reduced
it to 71,059 (`de7525c2`). Removing the old installer and obsolete schema
definitions brought it to **69,342**, down 2,654 from cutover but still
11,733 above Dec 1. After the origin checks, shared transfer timing and
Reflow cleanup: **69,291** (+11,682 since Dec 1). Six offline conversion
modules (application, convert, acquisitions, versions, import-parts and
import-recovery under src/db/lifecycle) account for 845 of those lines;
this excludes conversion helpers in mixed modules. Neither the removed
scripts nor the test-only schema 74 snapshot count as backend lines.
The migration deletions do not count as unifying worker behavior.

After the multipart checks (`12daadb4`), the backend was 69,313 lines.
Retiring the staging CLI removed 147 script code lines. The backend count
fell to **68,404**, still 10,795 above Dec 1. Of the 909-line drop, 889
were seven modules moved to test fixtures, not deleted. Tests still exercise
converted data.

After removing the separate example album worker (`c60be702`): 68,414
backend lines and 79,289 test lines. Separating the remaining table rebuilds
and historical receipt readers leaves **67,819** backend lines (+10,210
since Dec 1, -4,177 from cutover) and 79,815 test lines. That last step
is a net reduction of 69 lines across both, not 595. The
[fixtures](../test/fixtures/cutover/application.ts) exercise the original
handoff; they are not another supported upgrade path. New databases create
the current tables directly. The in-place upgrade path ended with revision 34.

Revision 34 adds 44 net backend code lines (67,863), including the one-time
source backfill. Revision 35 leaves 67,723 backend code lines. Most of
the decrease is moving conversion logic outside the image, not deletion or
worker consolidation.

Moving implementations into a
package is not a reduction. For consolidation, compare the combined old
and new paths and identify what was deleted. Account separately for newly
implemented safety checks. Do not cut restore tools or tests to hit a size goal.

### Progress against acceptance (post-handoff estimate, 2026-12-15)

**About 80% overall.** These are weighted engineering estimates of how
much of the design is in place, not test pass rates or a prediction of
time remaining. The largest weight is for deleting duplicate decisions.
No score substitutes for authorization or a successful restore.

| Acceptance area | Weight | Estimate | What still needs to be true |
|---|---:|---:|---|
| One model | 20% | 95% | Fresh and converted databases have none of the 24 old relations. Single-schema CD passed. Keep conversion code out of ordinary reads and writes and verify the running revision at the next authorized production check. |
| One engine | 30% | 65% | Assignment, capacity, group reads, submission, resumption, lost add replies, publisher waits, recovery of committed files, withdrawal commands and retirement inventory share behavior. Converge delegated and inline producers, publication recovery and cleanup. Keep only format and service rules in the families. |
| Ownership and safety | 15% | 80% | Require the same explicit file origins and holds everywhere, including repairs and reuse. An operation receipt must not substitute for ownership. |
| Durable operations | 10% | 90% | Leases, waits, stalls and restart are shared. Prove the remaining publisher and cleanup effects end to end under interruption. |
| Fourth family | 15% | 70% | The album uses the real RPC, dispatcher and verification gate. Eliminate the separate recovery and retirement paths before treating this as the recipe for a fourth family. |
| Migration and rollback | 10% | 95% | Cyprus was converted after two isolated restores with the previous image. Preserve the closed original and monitor the new build. A rollback after new writes requires reconciliation, not an automatic restore. |

### Reuse of defective files (local verification)

Safety evidence, local only: the dispatcher previously accepted a healthy
mirror backed by a confirmed defective source. Reuse now checks the actual
file's pinned release and transfer at selection and commit. Tests cover
reports before and during registration, restart, an unrelated superseded
version and a healthy sibling part. If the client already accepted a write,
refusing the receipt does not undo that external registration. This is not
evidence of automated replacement or cleanup.

### Which decisions still have multiple owners?

The next unit of work is a decision, not a family. Keep one durable record
of what happened, one transition that acts on it and one set of tests that
replays the same situation across families. Delete the old decision paths.

| Situation | What to consolidate | What should stay different |
|---|---|---|
| A choice needs multiple transfers | [Assignment and snapshot validation](../packages/engine/parts.ts), [part ownership](../src/db/lifecycle/parts.ts), [settling lost replies](../src/worker/settle-add.ts) and [whether to try another choice](../packages/engine/acquisition.ts) are shared. A [group read](../src/worker/transfer-group.ts) can now advance independent book importers. Their producer IDs and checkpoints are still separate, unlike the inline item worker. | Which parts together constitute one complete edition, episode coverage and explicit user choices. |
| A job restarts during publication | The [engine](../packages/engine/activation.ts) pins the same evidence across verification and commit for new and recovered output. [Active items](../packages/lifecycle/versions.ts) record the publishing acquisition separately from file sources, including [book editions](../src/db/lifecycle/book-outputs.ts) assembled by several jobs. A [writer assignment](../src/db/lifecycle/writer-destinations.ts) survives loss of the command. | Plex proves paths and catalog IDs, a book proves local files, and an independent publisher reports each submitted item. A failed proof is not an indexing delay. |
| The last requester leaves, or returns | [The engine](../packages/engine/demand.ts) plans stops, observer wakes, publisher recovery and review. [One transaction](../src/db/lifecycle/withdrawal.ts) applies the commands. Replace the distinction between delegated and inline observation when the worker paths converge. Reconcile views promptly; evaluate retirement only after grace. | A request can cover one format, a whole season or an exact performance. Withdrawal does not authorize file deletion. |
| Cleanup is interrupted | [Movies and TV share file removal and restoration](../packages/engine/eviction.ts). [One inventory](../packages/lifecycle/retirement.ts) checks nominations from the catalog and the item worker. [Registration retirement](../packages/engine/retirement.ts) orders pending work, gates removal and confirms absence. [One journal](../packages/lifecycle/registration.ts) validates the claim, receipt and transition. | Which files are indivisible, what is eligible for eviction, and how the publishing service confirms removal. Removing a torrent registration is not deleting files. |

### Implementation evidence

| Owner | What it owns | Current evidence / remaining gate |
|---|---|---|
| [Lifecycle storage](../packages/lifecycle/schema.ts) | Work, item, demand, release, attempt, transfer, file, version, publication and the links between them | Fresh and [converted application databases](../test/fixtures/cutover/application.ts) use all nine shared records. Catalog keys preserve numeric IDs. None of the 24 old relations remain as tables or views on these installations. **Startup does not convert production.** |
| Engine | Shared selection loop and lifecycle decisions. A request is not ownership, and an eviction is not a withdrawal. | All three families use the same [request](../packages/lifecycle/demand.ts) and [acquisition](../packages/lifecycle/attempts.ts) writers on converted databases. The engine bounds discovery and recovery. Withdrawal acts on the actual reservation, not a count of requests for the work. The maintenance sweep and item commands still nominate work separately. |
| [Operations](../packages/operations/store.ts) | Fair admission, leases, cancellation, progress, checkpoints, retry and recovery | Shared transitions run through the app's typed SQLite adapter. Cooperative inactivity abort keeps the lease until the handler settles. Stall count, current stalls and runnable queue age are exported. |
| Transfer and storage | One registration per client identity, provenance, physical safety, publication and retirement | [Shared inventory](../packages/lifecycle/inventory.ts) records [version origins](../src/db/lifecycle/origins.ts) separately from seed obligations. The same seed records supply release-feed ordering and block unsafe retirement. Cross-seed jobs still have separate operation receipts; defective release handling still needs shared recovery. |
| Discovery, policy and families | Catalog identity, release interpretation, coverage, quality, inspection and presentation | Adapters must expose typed capabilities. Derive routing from the static composition root. Keep provider clients independent of lifecycle decisions. |
| Server and clients | Compose dependencies, authenticate, expose commands and read models | Consume the same decision history for activity, operator diagnostics and metrics. No family fallback for an unknown key. |

**Fresh installs:** [server and worker startup](../src/db.ts) create the
shared tables and [application schema](../src/db/catalog.sql) in one SQLite
write transaction, only when the schema is empty. They do not build and
discard family tables. [Structural parity](../test/integration/lifecycle-startup.test.ts)
checks every table, view, trigger and explicit index against a separately
converted database. The album and mixed catalog tests exercise both paths.
Cyprus no longer needs the old writers. An inventory copy is never an
application installation.

**Release choices:** [Activity and operator diagnostics](../src/rpc/admin-web-router.ts)
show up to eight recent choices per job. A stopped transfer with no replacement
can leave the queue immediately; Activity also shows up to ten recent such
jobs from the last day. The authenticated `podible_acquisition_decisions_24h`
gauge reads the [same recorded decisions](../src/db/lifecycle/decisions.ts)
by outcome and reason. Selection is not proof of a successful import.
One choice affecting eight episodes counts once. New writes have a decision
ID; older identical evidence at the same timestamp counts as one choice.
Neither projection exposes provider payloads. Pre-cutover databases omit
this history rather than reporting measured zeroes.

New [job handoffs](../src/db/lifecycle/job-links.ts) record the overlapping
items and event boundary inside the transaction creating the successor.
This grants no permission to acquire or delete. A wrong-file review follows
the exact asset producer, not the newest download. Joined work, ambiguous
receipts and old jobs without a recorded handoff do not invent ancestry.
[Regression tests](../test/integration/decision-history.test.ts) cover
separate formats, same-acquisition reviews, malformed records, cancellation,
fan-out and both installation paths. In a local synthetic 64-item shrinking
pack chain, reading 30 histories took 39-46 ms instead of 256-260 ms after
looking up each predecessor by job and item and reading its events once.
These are in-memory SQLite measurements, not production timings.

**Admission and activity:** Movie and TV requests, feeds and withdrawal use
the [same open attempts](../src/db/lifecycle/video-attempts.ts) and the
[execution link](../src/db/lifecycle/job-links.ts) used for books and the
synthetic family. The allocator separates shared items from new work.
A stalled pack fallback reserves only the remainder. An approved promotion
cannot shrink, and a feed waits before writing a whole-batch receipt.
[Local tests](../test/unit/video-attempts.test.ts) assert both video acquisition
views are absent before exercising admission, Activity reads and withdrawal. They also
check a missing reservation and two viewers with different scopes.
The [RSS tests](../test/unit/tv-feed.test.ts) exercise partial overlap.
Unscoped old TV jobs stay with the originating request.

Removing an execution link during a local admission check used to allow
a second movie job. Startup and reservation reads now validate the same
[execution identity](../src/db/execution-link.ts). Missing links, altered
inputs and stale generations block admission for books, movies and TV.
The [book worker crash suite](../test/integration/media-execution-crash.test.ts)
runs all nine scenarios against both pre-cutover and fresh shared SQLite
databases. The worker suspends itself at the file-read boundary outside the
write transaction, not on an arbitrary timer tick during a database write.

**Reuse discovery (local):** Feed, acquisition search and library scans
share [one admission decision](../src/media/cross-seed.ts). The offer and
inventory identify the work, not the job that discovered it. A later feed
can link to a saved search copy without rewriting its origin. A new scan
can retry a terminal non-match. Explicit commands retain their own IDs.
The [inventory](../src/media/file-inventory.ts) uses the same complete
version membership for presence, candidate files and retry decisions.
The [local tests](../test/integration/cross-seed-backfill.test.ts) cover
both arrival orders, changed paths and broken membership across formats.
Independent review found that an in-flight search without an inbox ID
could still be queued twice after upgrading. The [offer index](../src/db/reuse-offers.ts)
uses stored search or inbox evidence, leaving job IDs and command hashes
alone. Both paths reopen old receipts and verify one Release Feed action.
The [season promotion test](../test/integration/tv-acquisition.test.ts)
interrupts publication after approval and reopens the database. The
acquisition is finished and its independent follow-up runs once. Failing
the queue write instead rolls back approval and exposes no shared matches.
The inventory test changes the library between pages of a 501-file read;
the next scan sees the new files, not the current scan.
This does not retire the operation receipts, legacy storage readers or
family-specific publication orchestration.

**Withdrawal during registration (local):** An accepted add can outlive
its request. [Withdrawal](../src/db/job-store.ts) closes the acquisition
and redirects the outstanding operation, including a failed one, to
[observation only](../src/worker/settle-add.ts). It keeps its generation,
revokes the old lease, and holds the registration lock through the commit.
An observed video transfer is bound and its matching admission released
atomically with cancellation. Explicit absence releases the admission;
uncertainty retries the check, not the download. Transmission checks
the pinned file names and sizes, not the media contents. The synthetic
family cannot claim file ownership merely from observing a registration.

[Video tests](../test/integration/withdrawn-registration.test.ts) reopen both
storage layouts after withdrawal. [Album tests](../test/integration/album-lifecycle.test.ts)
cover a shared request, a late reply, returning demand and changed evidence.
Books retain their existing multipart checkpoint. Movie adds retain the
decision receipt the previous worker needs on rollback. An old binary
cannot process an outstanding `settle-add` operation: drain it first or
restore the pre-upgrade backup, never discard it to force startup.

**Shared revision 25 (local):** A torrent's client and native ID belong to
the transfer. Its local path, ownership tag and last observation belong to
the [registration](../src/db/lifecycle/transfers.ts). The old
`media_torrents` view is gone. [Reservations](../test/unit/lifecycle-transfers.test.ts)
cannot adopt a transfer with a missing local key even if its ID is next in
line. [Startup](../test/integration/lifecycle-startup.test.ts) rolls back
an interrupted view removal and refuses to drop a physical table.

The [previous-worker rehearsal](../scripts/check-worker-upgrade.ts) passed
on isolated fixtures for revision 18 (seed history) and 20 through 25
(mixed libraries). The new worker read the original movie transfer and
promoted both pending publications on the upgraded copy. The corresponding
previous worker read the restored pre-upgrade state, including the transfer.

Independent review caught two regressions. [Test cleanup](../test/integration/test-requests.test.ts)
now looks up only the item's registrations by index and stops even if
just one of them is missing. [Transfer metrics](../test/integration/transfer-metrics.test.ts)
count only registrations the collector can actually observe. An external
transfer no longer makes all the seed totals look stale.

The offline conversion requires an explicit comparison for every old
relation, checks row counts and differences in both directions, and rejects
leftover relations. This removes the last compatibility view on shared
installations, **not** the pre-cutover database paths. Those still need
an authorized offline migration before their writers can be deleted.

**Shared revision 24 (local):** The old movie and TV policy and active
episode views are gone. A policy is a catalog fact, not a second copy of
what is available. [Availability](../src/db/lifecycle/publication-reads.ts)
comes from the shared publications and scope revisions. Cleanup no longer
builds a pretend copy of the old movie tables. It checks other publications
against the same version, including ones missing a catalog key.

An empty screen is not permission to overwrite or remove something.
[Replacement tests](../test/unit/lifecycle-video-versions.test.ts) lose a
movie version key or one episode mapping while retaining a valid active
publication. Replacement stops without changing the revision. An unrelated
policy still works. The [movie](../test/integration/retention-execution.test.ts)
and [season](../test/integration/tv-retention.test.ts) tests add an unmapped
publication after cleanup was queued and check that the action never runs.
[Startup](../test/integration/lifecycle-startup.test.ts) rolls back the view
removal if a real table is found. The [old-worker rehearsal](../scripts/check-worker-upgrade.ts)
now includes revision 23 with two pending publications. The new worker
promotes them on the copy. The previous worker reads the original state
from a restored backup. No production access or live conversion.

Independent review found a lost movie link during reconciliation, false
restoration after eviction, invalid first selections and a single-show
query scanning the library. Selection writes now validate the resulting
links before commit. Renderers check raw publications before interpreting
missing rows as removed files. [Regression tests](../test/integration/retention-execution.test.ts)
check the actual symlink and the unfinished eviction, not just the error.
The [query plan test](../test/unit/lifecycle-video-versions.test.ts) checks
that both single-show lookups seek by entry and then by policy.

**Shared revision 23 (local):** Shared databases no longer expose
`managed_content_files` or `releases`. Paths and sizes come from inventory;
book offers identify a release, and the acquisition records its outcome.
The [offline conversion](../test/fixtures/cutover/application.ts) compares both
old relations in both directions before committing. The [worker rehearsal](../scripts/check-worker-upgrade.ts)
upgrades copies from revisions 20, 21 and 22 and reopens restored copies
with the corresponding old workers. Pre-cutover databases are unchanged.

The [shared version check](../packages/lifecycle/versions.ts) now resolves
each file against inventory. Missing inventory cannot turn a pack into a
smaller valid version. Movie and TV cleanup check the recorded set again
at execution, including [damage after queuing](../test/integration/tv-retention.test.ts).
Independent review reproduced three problems despite clean foreign keys.
[TV checks](../test/unit/lifecycle-video-versions.test.ts) reject incomplete
episode mappings and let a failed staged version be cancelled without
mistaking a hidden active publication for an unused one. [Book transfer
migration](../test/unit/book-torrent-migration.test.ts) requires the original
release link, including immediately before stopping the source and when
committing the new binding.

This step left four projections, removed in revisions 24 and 25.
No production conversion was run as part of this step.

**Shared revision 22 (local):** Book file paths and byte counts come from
the same inventory as video. The book catalog keeps part order, timing and
source paths. No `asset_files` view is installed. The [conversion](../test/fixtures/cutover/application.ts)
compares every file row in both directions. [Retention](../src/db/lifecycle/files.ts)
checks both sides of each file mapping and protects current, original
and seed paths. An interrupted view removal [rolls back](../test/unit/lifecycle-files.test.ts).
The [previous-worker rehearsal](../scripts/check-worker-upgrade.ts) now
checks revisions 20 and 21 against a relocated recording and two pending
video publications. The new worker reads and moves the recording again
without changing its identity. Each old worker can reopen its own restored
backup. This is not a live cutover.

The [type generator](../scripts/generate-db-types.ts) now uses the actual
fresh installation. Converted and fresh databases must produce the same
storage types. Views are not writable tables. SQLite-generated IDs cannot
be assigned. Five remaining pre-cutover tables have a separate SQL compiler
which refuses shared installations. There are no handwritten Kysely table
overrides. [Retention](../test/unit/retention-repo.test.ts) validates
stored state before acting. Raw SQL still needs independent coverage.

Independent review found one inventory scan per file in a pack, and a
transcript migration that could not retry after an interrupted insert.
Path checks now take a batch. Against 10,000 synthetic book files, checking
20 absent paths together took 6 ms vs 121-129 ms individually on the
development machine. [Transcript retries](../test/unit/transcript-scripts.test.ts)
accept identical files only and never overwrite another artifact.

**Shared revision 21 (local):** Movie and TV no longer have version tables
or views on fresh and converted installations. [Catalog keys](../src/db/lifecycle/video-versions.ts)
store media facts; the version's acquisition and creation time come from
the shared record. The offline conversion still compares both complete
sets of old version rows before committing. The pre-cutover app continues
to read its original tables; startup does not convert that installation.

The [previous-worker rehearsal](../scripts/check-worker-upgrade.ts) stages
one movie and a two-episode pack using revision 20. Both have numeric
version ID 1. On a copy, revision 21 resolves both jobs, verifies the
files and promotes both publications. A separately restored backup
reopens under revision 20 with both publications still pending. SQLite
integrity and foreign keys pass. No production database is involved.
Independent review found that a movie without an attributable download
could still be selected. [Regression tests](../test/unit/lifecycle-video-versions.test.ts)
reject missing, foreign or conflicting recording evidence for both
publication and reuse, without requiring the receiving policy to own the
original download. They also check indexed lookups in both families.
The historical paired-database rehearsal (at `2571d50a`) checked the
installation revision separately from the unchanged ownership records.
File, target, release and transfer projections remain to be removed.

**Shared revision 20 (local):** [Authorization](../packages/lifecycle/attempts.ts)
belongs to an acquisition, not a job payload. A deliberate choice can join
request-backed work without erasing either reason to finish. Unknown intent
does not grant independent execution or permission to pause. The reservation
and [transfer consumer set](../packages/lifecycle/inventory.ts) have separate
integrity checks. Adding a consumer cannot certify a previously damaged set.
Only an intentional detach can make a previously occupied transfer an orphan.

The [conversion](../test/fixtures/cutover/authority.ts) uses original catalog
membership during offline import. Upgrading an already shared installation
cannot reconstruct every historical TV request from the series key. Where
original membership is unknown, an active viewer can veto cancellation but
does not gain a new episode request. Transfers predating consumer evidence
remain readable; automatic pauses, rechecks, reassignment and retirement
require positive proof. Review these holds before cutover. No automatic
conversion of a legacy installation or live cutover is authorized.

**Shared revision 19 (local):** The shared installation no longer has a
`cross_seed_file_history` table. The [seed writer](../packages/lifecycle/inventory.ts)
records which files a registration depends on before checking the client's
first result. Only a confirmed result earns a [feed ordinal](../src/media/release-feed-history.ts).
A pending file protects the registration but does not count as known content.
Adoption resolves the exact inventory key, never a similar path or size.
An acquisition's independent reuse obligations survive a failed registration.

[Conversion](../test/fixtures/cutover/origins.ts) compares the old history in
both directions, preserves independent links, and imports active registrations
that predate confirmation or were interrupted during removal. Historical
results without a registration remain visible without creating a transfer.
The [upgrade test](../test/integration/lifecycle-startup.test.ts) interrupts
the schema change, retries and compares against fresh install. The
[previous-worker rehearsal](../scripts/check-worker-upgrade.ts) exercises four
crash points in each direction and separately creates a revision 18 database,
upgrades a copy and reopens a restored backup with the old code.

Independent review reproduced missed source holds, conflicting producer
admissions, unplanned file IDs and premature release of files on a mismatch.
The [registration journal](../packages/lifecycle/registration.ts) now reserves
exclusive removal until the client confirms absence. [Restart tests](../test/integration/cross-seed-monitor.test.ts)
interrupt the stop and then lose the removal reply. They observe one removal
and keep the seed links until confirmation. These are isolated local fixtures,
not live client verification. Legacy startup does not run this conversion.

**Shared revision 18 (local):** A version records the transfer and release
that supplied each contribution together. An edited decision or a second
download cannot change those links. Books can change edition membership,
but even an existing contributor must pass the retirement check again.
Video imports distinguish the selected offer from the first listing of a
torrent. Contradictory TV evidence does not authorize reuse.

[Conversion](../test/fixtures/cutover/origins.ts) reads historical claims once.
When the exact registration is known but not yet attached, save the expected
transfer and offer. Only that attachment can clear the hold. Unknown claims
remain unresolved. [Local tests](../test/unit/lifecycle-file-proofs.test.ts)
interrupt the revision 17 schema upgrade, retry it and attach after the old
receipt disappears. [The latency report](../scripts/report-plex-latency.ts)
uses recorded sources on shared snapshots. This does not convert a legacy
installation or remove the remaining compatibility views.

**Shared revision 17 (local):** The movie and TV version-file views and
TV episode-file view are gone on fresh, converted and upgraded installations.
[Catalog reads](../src/db/lifecycle/video-members.ts) follow item membership
once, retaining file order and all episodes without counting shared bytes
twice. Repeating an acquisition with conflicting files, coverage or facts
is rejected for both catalogs. Older unconverted installations still need
their original tables; startup does not convert them.

[Recovery](../test/integration/recovery.test.ts) now checks all active and
staged publications of a missing file before invalidating it. Tests add a
synthetic album after preview and confirm neither video selection can then
record the loss alone. The [revision 16 interruption test](../test/unit/lifecycle-retirement.test.ts)
rolls back the view removal and checks that retry preserves a pending
registration and its proof without replaying the revision 15 import.

Independent review exposed four cases: a second policy's valid membership
confused the original TV read; losing one item link let a retry shrink the
pack; a non-catalog publication for the same show escaped invalidation; and
a staged batch missing a row escaped the loss check. [Version tests](../test/unit/lifecycle-video-versions.test.ts)
exercise policy sharing and damaged membership before replay, staging and
promotion. Recovery compares exact clearable selections and checks pending
batches even when their publication rows are missing. This is local
evidence, not a production cutover.

**Shared revision 15 (local):** [Retirement](../packages/lifecycle/retirement.ts)
now follows the same registration, version, file and seed links for item
retirement, displaced versions and test cleanup. Only the nominated old
version and acquisition, or the withdrawn request's own history, can remain.
Do not infer identity from the number of links. Test cleanup checks the whole
withdrawal footprint before and inside the transaction. A shared book
publication also blocks direct catalog deletion.

[Version writes](../packages/lifecycle/versions.ts) record an ordered
membership manifest, not file contents or hashes. It can veto retirement,
never supply a missing link. Offline conversion records it while the old
file lists are available. [Upgrading an already shared database](../src/db/lifecycle/upgrade.ts)
leaves historical manifests unknown: those versions cannot authorize
retirement until independently verified. There is no automatic repair from
surviving links. [Startup tests](../test/integration/lifecycle-startup.test.ts)
cover revision 14 and fresh/converted schema parity.

Independent review reproduced two-file movies with a missing origin or
dropped final member, a test book sharing an unbound publication with a
track, and a repeat request from the same administrator during inspection.
[Regression cases](../test/integration/test-request-retirement.test.ts)
include a valid two-file control. The [pack test](../test/integration/tv-pack-retirement.test.ts)
also covers a published file without a second transfer link and a live
writer after 104 finished jobs. No production conversion or removal.

**Record-only retirement (local):** [One decision](../packages/engine/retirement.ts)
checks client record identity, the tracker set, and nonregressing seed time
before removal and on retry. The 30-day minimum applies to test requests,
displaced episodes and ordinary withdrawals. Only an unused orphan with
three independent confirmations from every tracker, including backups,
can use the existing early exception. A mismatched pending registration
stays fenced. Confirmed absence can settle an earlier dispatch without
issuing another command. No path here authorizes deleting files.

[Fresh and converted album tests](../test/integration/album-lifecycle.test.ts)
reopen the database after a failed removal, change the record under the
same hash, change trackers and regress seed time above the minimum.
[Storage tests](../test/unit/lifecycle-retirement.test.ts) withhold proof
from one pack member. [Pack](../test/integration/tv-pack-retirement.test.ts),
[test-request](../test/integration/test-request-retirement.test.ts) and
[orphan](../test/unit/torrent-retirement.test.ts) tests use simulated clients.
Independent review reproduced three dispatch failures. The Transmission
adapter now records its final read before sending: after 90 seconds at
planning and 120 seconds at dispatch, a retry at 110 stays fenced. An older
report from even one tracker also blocks replay. A refusal before the first
send releases the claim, unlike a lost response. Regression tests run the
real adapter against mocked RPC, including changed tracker and mode.
No live retirement or conversion was exercised.

**Shared revision 16 (local):** [One registration journal](../packages/lifecycle/registration.ts)
arbitrates producers and removal for both item jobs and maintenance, even
before an item or transfer exists. Recovery queries actual claims via a
SQLite index, not a second list of pending IDs. Revision 15 item history
is imported transactionally; conflicting producers abort the upgrade.
Incomplete proof can settle confirmed absence but cannot authorize a retry.

Independent review found that a busy producer could permanently skip
withdrawal, a missing list could let demand through, and item claims
could crowd out maintenance. [Album restart](../test/integration/album-lifecycle.test.ts)
now waits for the producer. [Journal](../test/unit/lifecycle-retirement.test.ts)
and [maintenance](../test/unit/torrent-retirement.test.ts) tests cover
concurrent connections, lost replies, rollback and separate recovery budgets.

**Ranked recovery (local):** The [engine](../packages/engine/acquisition.ts)
stops after the first accepted edition, not after starting every alternative.
[Ranking](../packages/engine/choices.ts) deduplicates offers and transfers.
An explicitly requested performance or manual choice stays fixed. A possible
cross-seed is separate evidence, not a backup. Switching requires a rejection,
not just an interrupted operation. Recheck quality, demand and release health.

The [movie](../test/integration/movie-acquisition.test.ts) and
[TV](../test/integration/tv-acquisition.test.ts) dispatcher tests exercise
reviewed replacements without reranking, including a restart and changed
evidence. An independent review reproduced four problems with book handoff.
[SQLite regressions](../test/integration/book-quality.test.ts) now check that
a failed release without a live download cannot consume the ranking; sibling
failures share a recovery even after a catalog correction; a changed backup
is rejected and changed preferences require a new review; and exhausted
backups fall through to a fresh search excluding failed choices.
These use local clients and model fixtures.

[Private rankings](../src/worker/selection.ts) now use the same immutable
SQLite record for books, movies, TV and the synthetic album. It contains the
acquisition, comparison baseline, absolute position and complete ordered
alternatives. Only a digest crosses into shared decision history. Book parts
use that same reference for recovery after discovery ends. Video cross-seed
copies no longer carry the review or its backups. Older in-flight operations
can still read their inline evidence; do not discard those readers until the
conversion rehearsal accounts for pending work. [Album restart tests](../test/integration/album-lifecycle.test.ts)
remove or alter the ranking after a lost add response on fresh and converted
copies. Neither case submits a second add. This is not a production rehearsal.

The engine allows three distinct search positions after deduplication.
A child continues at the next position even when the previous ranking had
no backups. The book dispatcher test stalls the first transfer, rejects
the next edition in review, stalls the third and checks there is no new
acquisition. Independent review also caught a parent racing a failed part,
two recovery keys across an upgrade, inconsistent video source hashes and
an off-by-one rejection event. Local tests reproduced all four. Recovery
now retains the submitted part's key and the original worker defers to its
child's recovery job after reconciling outstanding adds. The item event
names the rejected position while the resume record points at the next one.

**Transfers across restarts (local):** [Dispatcher tests](../test/integration/tv-acquisition.test.ts)
reproduced a second batch searching past a matching download in SQLite
even though a simulated worker waited. The second batch now attaches without
adding the torrent. It supplies episode coverage, not a separate wait loop.
Cancellation during matching invalidates the join. A confirmed missing pack or
stall permits another choice; a client error does not prove a missing pack.
Two batches sharing a canonical download across database reopen exercise
the follower waking before the writer, one start, one seal and both episodes
published. The daemon and Plex are fixtures. The [worker tests](../test/unit/operations.test.ts)
use separate SQLite connections to exercise a wake during observation.
These checks do not retire pre-cutover writers or complete shared selection.

**Withdrawal and handoff (local):** an empty request history and a history
of ended requests are different. Library intake with no requester still has
library intent. Withdrawing the last reader does not manufacture that intent
or remove the book. Pre-conversion migration 74 stores the withdrawal date
instead of deleting the request. [Conversion](../test/fixtures/cutover/application.ts)
preserves the ID and date, then drops the legacy lifetime columns. Older
snapshots cannot recover withdrawals already deleted. Do not infer them.
Restore the pre-upgrade backup rather than running an old binary against
new withdrawals it cannot interpret.

[Discovery](../src/worker/acquire.ts) checks the same reserved item membership
used for video. It settles a pending add even after demand ends. An explicit
one-time search after withdrawal does not re-subscribe the reader. A repair
or targeted performance has its own authorization. [Recovery decisions](../packages/engine/acquisition.ts)
for books, movies, TV and the test family now read substitution permission
inside the transaction that records the outcome.

Independent review identified three races. The [worker tests](../test/integration/book-quality.test.ts)
interrupt the intent write, withdraw during an add, lose the add response,
and renew after discovery observes an empty reservation but before it closes.
Admission and the intent commit together. Client start belongs to the
download job, after its binding commits. A returning reader can retain the
original job without spending a retry. [Bundle tests](../test/unit/service.test.ts)
exercise two observers and a lost start acknowledgement. The [stall tests](../test/unit/book-torrents.test.ts)
verify that a stalled transfer no longer authorizes a replacement on its own.

**Withdrawal at the client (local):** movie and TV maintenance use one
[transfer check](../src/db/lifecycle/transfer-links.ts). It requires ended
claims for every reserved member, not the absence of a current viewer in
one catalog. A missing link, unknown consumer or seed blocks intervention.
[TV restart tests](../test/integration/tv-acquisition.test.ts) exercise
an abandoned batch, a late viewer, an overlapping request, an unrelated
episode, an unproven scope and a seed-only registration. Reconciliation
pauses incomplete downloads only; it does not retire files or records.

New automatic book downloads carry the request requirement through handoff.
Withdrawal wakes the observer. Before inspection it can cancel the job,
retaining the registration for reuse. The same client control checks all
consumers again after reading the torrent. Once inspection has committed,
finish reconciling that import. Do not infer cancellation authority for
old jobs, explicit choices or repairs from a lack of current demand.

An independent review led to five local [regression cases](../test/unit/service.test.ts):
a manual choice joining automatic work, withdrawal during a client check,
renewal partway through multipart cancellation, an unknown consumer, and
retry of a retained registration. [Worker tests](../test/integration/book-quality.test.ts)
also cover lost pause acknowledgement and renewal during reconciliation.
Revision 20 supersedes the payload flag on fresh and converted installations.
Independent review also reproduced a damaged pack being re-certified, missing
consumer and viewer links, ambiguous historical jobs executing without demand,
and a manual join preventing the other parts of a book from resuming.
[Upgrade](../test/unit/video-attempts.test.ts), [handoff](../test/unit/service.test.ts)
and [retirement](../test/unit/lifecycle-retirement.test.ts) tests exercise
these cases locally. Book observers and video maintenance still schedule
the check separately. The legacy installation still uses the old job payload.

**Eviction writers (local):** Movie and TV previews and the transactional
checks around file changes now use the same [engine rule](../packages/engine/retention.ts)
and [database snapshot](../src/db/lifecycle/retention-claims.ts). An item
can have a writer without a catalog attempt key. A search can also own a
work before its exact coverage is known. Count conflicting attempts once,
not every past search, and check the live execution even on closed attempts.
[Season](../test/integration/tv-retention.test.ts) and
[movie](../test/integration/retention-execution.test.ts) tests exercise
105 and 5,001 completed attempts respectively, a returning job, a broken
execution link, an independent item claim and a view rebuild after queuing.
Independent review found two false holds. The tests now distinguish
historical evidence from a reservation and a terminal failure from its
live retry. An open attempt without an execution owner remains a hold.
File and seed evidence limits still apply. This does not enable eviction
for families without a safe removal policy.

**Demand during eviction (local):** The [demand store](../packages/lifecycle/demand.ts)
reads current item claims, including requests with no catalog key. Extending
an old request adds grace only for the added items. Movie cleanup checks
against both the plan date and the current time. When demand returns after
queuing, cancel that exact pending eviction and restore only files still
proven present. The [restart test](../test/integration/retention-execution.test.ts)
uses a 45-day-old plan and a 40-day-old request. Both movie and TV tests
use isolated SQLite copies and local files, not a live deletion. The older
layout has no item-level extension history. Its catalog timestamps remain
the only available evidence until conversion.

**Shared revision 13:** one torrent can supply an audiobook and an ebook
of the same book. Each has its own acquisition and publication. The
[acquisition links](../src/db/lifecycle/transfer-links.ts) replace the
single-consumer book binding view. Count the transfer once, invalidate
stale observations when consumers change, and block retirement if any
acquisition cannot be accounted for. The [upgrade](../src/db/lifecycle/upgrade.ts)
applies to shared installations only. Pre-conversion installations still
refuse a second format on the same transfer.

**Shared revision 12:** book playback, availability, feeds, chapter jobs,
upgrade comparisons, activity and counts now use the
[active edition](../src/db/lifecycle/book-editions.ts). Ranking decides what
to publish when writing a version, not what a reader should see. A recording
selected explicitly can differ from the default. File ownership here means
database evidence, not a guarantee that the device is online or bytes are intact.
The old `manifestations` view is gone. The upgrade repairs broken active
selections, not unpublished items. Legacy installations still need the
authorized offline conversion.

[Local regressions](../test/integration/book-publication-reads.test.ts)
cover a fileless favorite, missing recording parts, a missing version link,
an unsupported ebook, a saved lower-ranked selection, no active selection
and transactional rollback. Independent review exposed additional problems:
a failed alternate could overwrite the default, an invalidated requested
recording could remain ready, and a replacement could retain the original's
size and quality facts. [Failure tests](../test/integration/book-quality.test.ts)
and [edition tests](../test/integration/book-audio-editions.test.ts) cover those
paths. A [worker test](../test/integration/chapter-execution.test.ts) exercises
explicit alternate transcription and an EPUB replacement between enqueue
and execution, with fake transcription. Browser checks cover range playback
and PDF download. None of this verifies a live conversion.

**Shared revision 14 (local):** the job publishing a version may not be
the job that downloaded it. A second movie quality policy can use the
first policy's file. The [batch](../packages/lifecycle/versions.ts) now
records the publishing acquisition separately. [Admission](../src/worker/locks.ts)
gives it priority for movies and TV. Enqueuing a replacement never
discards another job's work.

[One recovery path](../src/worker/video-maintenance.ts) leaves live jobs
alone, clears abandoned unselected batches before contacting Plex, and
rechecks selected paths without selecting again. The final ownership check
and acknowledgement share one write transaction. Broken links, incomplete
packs and ambiguous old publishers hold the affected scope. For older
records, only the [conversion fixture](../test/fixtures/cutover/publishers.ts)
distinguishes cancelled reuse attempts from a single remaining live publisher.
At runtime, an unbound intent in a scope with attempts blocks admission and
recovery. A decision mentioning a version cannot restore a lost writer.
An independent publication without any attempts still needs no writer.
No automatic conversion of a pre-cutover database.

Independent review found repeated reuse could block startup and admission,
a retry could race cleanup, and Plex failure could strand unrelated
aborts. [Movie](../test/integration/movie-maintenance.test.ts),
[TV](../test/integration/tv-publication-admission.test.ts) and
[batch](../test/unit/lifecycle-video-versions.test.ts) regressions cover
those cases locally. Book publication does not use Plex. Removing the
old writers and sharing the rest of publication across consumers remain open.

**Shared revision 11:** a pending publication names its version, item count
and expected revision. Each staged movie or episode belongs to that batch.
Activity, cleanup and recovery read the pending intent, not an inference
from the files that happen to remain. Neither movie nor TV publication
views remain. [Batch tests](../test/unit/lifecycle-video-versions.test.ts)
cover independent policies staging the same version, an incomplete pack
blocking promotion and drain, and rollback of a revision 10 upgrade with
an orphaned intent. Older shared installations can recover only the
membership they actually recorded, not a missing episode's prior intent.

[Promotion](../packages/lifecycle/versions.ts) checks the staged set for
movie, TV and generic item jobs inside the write transaction. Generic jobs
can activate the verified subset still wanted; video keeps the whole
staged group until acknowledgement. A [Plex race test](../test/unit/tv-publication.test.ts)
replaces one episode with another from the same pack during reconciliation
and during verification. The first worker must neither activate nor discard
the replacement. Independent review also showed why season promotion must
check the full approved roster after an upgrade from revision 10. A partial
old selection is valid for an ordinary request, never for a season promotion.

[Restart recovery](../test/integration/movie-maintenance.test.ts) finishes
unrelated batches and scans the library before reporting damaged scopes.
The [retirement gate](../test/unit/lifecycle-retirement.test.ts) keeps the
source and sibling seeds while a batch references their version, even if
the staged rows are gone or another policy requested publication. The
Plex recovery paths were subsequently unified in revision 14.
These are local checks, not live migration evidence.

**Shared revision 10:** book, movie and TV request history and TV episode
membership now read [shared requests](../src/db/lifecycle/request-reads.ts)
without four compatibility views. Catalog keys still identify the original
request. They do not decide who can cancel a shared download.

An unscoped search or a season promotion needs its original viewer's approval.
Once a normal batch reserves specific items, another viewer can keep it alive.
The [attempt store](../packages/lifecycle/attempts.ts) computes which jobs
lost demand inside the withdrawal transaction. [Tests](../test/unit/video-attempts.test.ts)
exercise three viewers on fresh shared storage, a revision 9 upgrade and
offline conversion. Independent review found two incomplete-data cases:
withdrawal now rolls back for missing TV reservations or unresolved viewers,
and [missing book demand](../test/integration/shared-demand-books.test.ts)
raises an error rather than silently treating a library import as unwanted.
TV feed checks read active versions and retention together to stay within
the same query budget on both layouts. These checks are local only.

**Shared revision 9:** fresh and converted catalogs no longer create movie
or TV acquisition or download views. Already shared installations remove
those four views in their upgrade transaction. Readers use catalog keys
for metadata and shared history for job state and [transfer bindings](../src/db/lifecycle/transfer-links.ts).
Cross-seed removal checks all acquisition bindings before client removal
and again in the commit transaction, even when no family key exists.
[Transfer tests](../test/unit/lifecycle-transfers.test.ts) cover that case.
Independent review caught an immutable backup regression. The [report test](../test/unit/report-plex-latency.test.ts)
now exercises revision 8 without upgrading it. Only a disposable rehearsal
copy may run startup upgrades. This does not authorize a production migration.

**Shared revision 8:** a book search now reserves its requested formats
before a release is chosen. [Admission](../src/db/lifecycle/discovery.ts)
uses the shared item and job links for ordinary requests and feed checks.
A reader asking for both formats can join the existing audio job and start
only an ebook search. An RSS shortlist, explicit performance, repair or
operator override is not a substitute for a full search. A transfer takes
over its format at the saved handoff, even if the other format is waiting.
Offline conversion and upgrades of already shared databases retain job IDs.

Independent review exposed overlapping retries, invisible transfer retries,
stale reservations after partial handoff and duplicate formats in history.
[Local regressions](../test/integration/lifecycle-startup.test.ts) cover
both retry orders, rollback on a failed reservation write, partial progress
across conversion and repeated startup. Reservations are not proof of file
ownership. The pre-cutover feed reader still uses its old job scan.

**Shared revision 7:** [attempt membership](../packages/lifecycle/attempts.ts)
distinguishes reserved items from additional file evidence. Only a reservation
can absorb a new request. Both still count for ownership checks. Offline
conversion and the transactional upgrade from shared revisions 5 and 6
use the saved TV batch, not the whole request or every file in a pack.
The [worker tests](../test/integration/tv-acquisition.test.ts) exercise
overlapping batches, restart and withdrawal during Plex verification: verify
the remaining episodes again, keep all file evidence, and never split a
combined file. Last withdrawal revokes the worker lease and queues view
cleanup. [RSS](../test/unit/tv-feed.test.ts) and direct requests use the
same item allocation rule as the album. Explicit promotion consent still
belongs to the approving request. Historical unscoped jobs
and the parallel family execution paths remain separate gates.

Independent review found three failures reproduced in the local worker:
late viewers joining a search that had dropped their episode, an interrupted
finish rejecting its own promoted episode on restart, and an indivisible file
blocking a separate episode. Reservations now narrow before discovery.
Restart accepts only this attempt's own promoted coverage. Recovery publishes
whole eligible files and hands off uncovered items to the remaining viewers.

**Shared revision 6:** eviction is live intent, not a flag copied at import.
The engine reads current retention decisions, including individual episode
exclusions. [Season cleanup](../test/integration/tv-retention.test.ts)
preserves claims and other seasons. Explicit re-requests can restore presence
without a duplicate claim or job. Standalone exports translate catalog intent
into item keys because they do not ship the catalog.

Independent review reproduced two order-dependent ownership failures. The
[provenance tests](../test/integration/lifecycle-provenance.test.ts) exercise
seed receipts arriving before file adoption and two offers for the same
registration. A version now records its contributing release per acquisition.
Recovery reads that link, not a TV receipt or the first offer on a torrent.
Existing revision 5 installs [repair the links](../src/db/lifecycle/upgrade.ts)
and switch the presence read in one transaction. Unknown origin holds stay
in place. This is not the offline migration for pre-cutover libraries.

**Proved locally:** the [mixed catalog](../test/integration/lifecycle-versions.test.ts)
reopens without any of the 24 former relations. Existing
numeric IDs, policy and decision data remain in catalog tables. On converted
copies [job ownership](../src/db/lifecycle/job-links.ts) is an indexed foreign
key from jobs to acquisitions. A book download and its import can share an
attempt. The rehearsal rejects ambiguous links rather than guessing.
The app writes each request lifetime once and attaches items separately.
Worker fixtures exercise [ebook upgrades](../test/integration/book-quality.test.ts),
[TV pack promotion and revocation](../test/integration/tv-acquisition.test.ts)
and [movie upgrades interrupted before and after conversion](../test/integration/movie-upgrade-acceptance.test.ts).
The [mixed request test](../test/integration/shared-demand-tv.test.ts) uses the
dispatcher for movie and TV downloads alongside a directly imported ebook.
It joins demand to publication, file source and release for all three and
removes the book without retiring either video.

[Version storage](../packages/lifecycle/versions.ts) owns coverage, ordered files,
file sources, staged and active selections, and revision checks. A pack has
one revision fence but can publish several items. Selecting the same movie
under another policy shares files, not the active selection. Books still
choose among editions using the library's format-specific selectors.
The restart test rejects stale promotions and checks that retrying a promotion
before acknowledgment advances the revision only once. Converted worker
tests also cover partial pack loss, eviction rollback and returning demand.

An attempt can try several transfers. Only a matching source or reuse receipt
links files to a transfer. A link alone does not prove an independent seed
copy or permit deletion. [Cross-seed tests](../test/integration/cross-seed.test.ts)
cover both registration and rejection. Extra seeds block removal of their
source, while deleting a book preserves its orphaned torrent ownership record.

On converted installations, each version can identify one producing
transfer per contributing acquisition. A separate seed registration remains
a consumer even if it is also a source. Unresolved references are holds, not
permission to retire. [Retirement](../test/integration/tv-pack-retirement.test.ts)
checks both the displaced episode and the replacement pack against stored
origins, and still checks the current daemon, physical files, Plex and seed time.
The [ownership regression suite](../test/unit/lifecycle-file-proofs.test.ts)
covers the independent review findings: unbound movie receipts and pins,
malformed identity or truncated evidence, retries of rejected alternatives,
and imported history removal overlapping a completed reuse. A partial pack
source map cannot justify retiring the old episodes.

[Worker recovery](../test/unit/operation-recovery.test.ts) covers process
death and lease expiry. The [dispatcher](../test/unit/operation-safety.test.ts)
aborts after five minutes without progress. A heartbeat doesn't count as
progress. I/O that ignores abort stays fenced until settlement instead of
starting a second writer. The [metrics route](../test/integration/operation-metrics.test.ts)
exposes this distinction without per-job labels.

**Fourth-family evidence (local only):** the [album acceptance suite](../test/integration/album-lifecycle.test.ts)
uses authenticated JSON-RPC requests, [shared job admission](../src/db/lifecycle/item-jobs.ts),
the normal operation dispatcher and a converted on-disk database. The only
album code lives in the test. Catalog, indexer, torrent client and publisher
are fixtures, not live services. A shared disc can upgrade, seed from two
more registrations, survive a lost acknowledgement and retire client records
without deleting files. [Retirement](../packages/lifecycle/retirement.ts)
requires explicit provenance, no unresolved ownership and no conflicting
demand. The worker rechecks file identity, mode, grace and actual seed time.

Independent review reproduced partial withdrawal stranding a shared pack,
repeat publication after a lost response, changed registration mode and
an inconsistent job link. Regression tests now cover those cases, altered
transfer checkpoints and a request returning during publication. Complete
pack provenance stays intact; publication and activation require current
demand. After an interrupted batch, reconcile each unconfirmed item with
the publisher before retrying. Index visibility is not a submission receipt.
Publishers must also be idempotent by version and item. The generic
[publication worker](../src/worker/item-publication.ts) reconciles the
staged roster with the publisher even after the last request leaves. It
retracts only abandoned staged bindings, confirms absence before cancellation
and rechecks source health before submission and activation. Album tests
exercise lost publish and retraction acknowledgements, returning demand,
ineffective cleanup and a defect reported during verification. This does
not establish equivalent behavior in the native publishers.

The [acquisition engine](../packages/engine/acquisition.ts) now checks for
publication recovery before restoring registration, transfer or inspection.
Movie, TV and generic item operations return typed evidence to this loop.
Only a confirmed rejection with an unambiguous position in a stable attempt
list can advance to another release. Dynamic discovery cannot run during
reconciliation. A book download now checkpoints inspection and continues to
import in the same operation, rather than scheduling a second job. Standalone
imports remain for manual operations, repairs and already queued work.
All four [book import choices](../src/worker/imports.ts) and manual imports
now [commit the file claim, release status and copy dispatch](../src/library/importer.ts)
in the same transaction. Previously a blocked status write left a claimed
file, marked the release failed and started a replacement search. The
[interruption tests](../test/unit/importer.test.ts) block that write on both
layouts, then lose the acknowledgment after a successful commit. Reopening
without the original download verifies the saved files and finishes the
view without repeating selection. Changed parts stop recovery. In a local
filesystem check, a regular file blocking the author directory survived
untouched; retry after clearing the conflict kept one publication and no
replacement job. Filesystem changes are not part of the SQLite transaction.
Maintenance fills only missing handoffs, never replacing a terminal import
with a job that lost its file selections. Explicit retry keeps the failed
source hidden until verification succeeds. A [manual import](../test/unit/rpc.test.ts)
with a blocked library folder now reports the committed edition and queues
folder repair instead of asking the operator to import again.
The engine now decides whether a confirmed rejection may advance to another
release. The book adapter still creates a new search job while video
advances within a bounded attempt. This is not a product requirement.
Use the [behavior audit](lifecycle-behavior-audit.md) when moving the
remaining decisions. Identical evidence should produce identical actions;
retain a difference only if it protects a specific product requirement.

**Candidate decisions:** a family's ranking is not approval to replace a copy.
The item dispatcher checks each member against its current version before
registering a release and again against the inspected files. It checkpoints
the ordered options and position with the selection or rejection event.
[Restart tests on both layouts](../test/integration/album-lifecycle.test.ts)
interrupt registration, reject a complete disc for one inferior track, and
interrupt the next selection. They verify that no rediscovery or repeat add
occurs, only the winning transfer supplies the version, and a changed
incumbent stops publication. These are local fixtures, not proof that the
existing families all use the same durable selection path. A rejected
registration without proven file ownership must not be retired automatically.

**TV coverage:** manual and feed acquisition now use the private
`@podible/tv/episodes` rules. A feed receipt covers all relevant batches,
not just the first season or first 64 episodes. Numbering hints route offers,
never prove coverage. A whole-season promotion still requires its exact
roster. Local tests on both layouts cover 66 episodes across two seasons,
ambiguous and alternate numbering, and replay without duplicate jobs.

**Independent follow-up:** a confirmed defect can veto a new add, not
discard the record of one already issued. The shared video registration
path checks eligibility under the lock, records a successful add before
rejecting a newly blocked release, and reconciles a blocked pinned retry
by inspecting the exact registration without adding it. Local tests cover
binding rollback, changed directory, TV restart with a newly blocked source,
and multi-episode feed titles across a batch boundary. The item worker also
rechecks eligibility at registration, reuse, staging and publication.

Book publication checks [the same evidence](../src/db/lifecycle/release-evidence.ts)
inside the transaction that changes the selected edition, including indirect
changes through fallback or retry. All parts of a newly selected edition
must qualify. A bad part does not disqualify an unrelated file for seeding.
[Regression tests](../test/integration/book-quality.test.ts) cover both
database layouts, including multipart repairs, requested performances,
manual additions and a report arriving during upgrade review.

**Acquisition decisions (local):** the [attempt store](../packages/lifecycle/attempts.ts)
writes a choice to each reserved item's history. Movie, TV and book discovery
now use the [same exclusions](../packages/engine/choices.ts) on shared
storage. A rejection follows the acquisition, not the whole library. Review
an edition as a group, not as a veto on every contributing file. Explicit
movie choices stop; automatic searches may substitute. An interrupted
registration must be accounted for before the engine can advance.

Independent review identified restart and admission gaps. Local dispatcher
tests cover an interrupted [movie search](../test/integration/movie-acquisition.test.ts),
two interruptions around a [TV inspection](../test/integration/tv-acquisition.test.ts),
and an [ebook search](../test/integration/book-quality.test.ts) that queues
one edition before rejecting another. A [conversion regression](../test/integration/blocked-registration.test.ts)
exercises an unbatched pending TV add and a second interruption after proven
absence. On shared storage both video workers resume the exact reviewed
offer before fetching metainfo, without another indexer or model call.
The [checkpoint](../src/worker/selection.ts) links a search position to
private review evidence without putting provider URLs or review text in
item history. A changed size limit triggers a new search; altered review
evidence fails closed. Matching copies are not approved substitutes.

Book discovery uses that checkpoint for each approved group of ordered
parts. A successful handoff advances the format's position without releasing
the reservation for later groups. Local dispatch tests interrupt both the
first and second adds. Each run uses one search decision and two quality
reviews, with no extra review or re-submission of a handed-off edition.
These are mock client and model results, not a measurement of live costs.
Cancellation starts a new generation with no previous approval. All 20
kill, takeover and cancellation cases passed on the two layouts, including
cancellation just after approval. A resumed automatic video search can recover a 403/404/410 by
refreshing just the URL of the exact listing. The expired-link test
recovers without a new review and refuses a changed torrent hash. Pinned
registrations always use their saved descriptor, never a refreshed listing.

**Lost acknowledgements (local):** independent review found that a book
worker could change course without accounting for a transfer already
accepted by the client. [Book registration](../src/worker/book-registration.ts)
now checkpoints each part before submission and uses the [same inspection](../src/media/transfer-manager.ts)
as video on restart. Only confirmed absence permits another add. Changed
ownership or location stops recovery. If a new hold or defect intervenes,
record the transfer without starting a download job. A later eligible request
can take up a held registration after checking it, without adding it again.
The release, child job and part checkpoint commit together.

[Offline dispatcher tests](../test/integration/book-quality.test.ts) cover
a replaced provider listing, changed directory, newly blocked release,
manual hold and a second-part interruption with the indexer offline. The last
case queues two jobs with one edition review. These results cover a resumed
operation, not adoption of uncertain effects after cancellation.

**Bundle sharing (local):** [dispatcher tests](../test/unit/service.test.ts)
use synthetic audio and PDF files, including concurrent requests and restart.
One add and one resume supply two versions. Missing files or a changed
location block a join. A failed sibling does not invalidate the other
version. Two readers can share a book and one can withdraw. That is not a
test of independent format withdrawal or of sharing between different books.

Review exposed three gaps: a late join after sealing, an unknown acquisition
hidden from [retirement](../test/unit/torrent-retirement.test.ts), and a crash
between saving the job and releasing the registration lock. A late reader
now requires both a sealed manifest and fresh client completion before
reading seed-only files. Unknown consumers veto removal and reassignment:
the [same query](../src/db/lifecycle/transfer-links.ts) distinguishes a
genuine orphan from a transfer with missing catalog evidence. Local binding, job
and admission release commit together. A concurrent retry after a lost
reply inspects the prior reservation instead of submitting another add.
These are local tests, not live client or playback evidence.

**Discovery (local):** books, movies and TV use the [same search loop](../packages/engine/choices.ts).
A partial result can win. A miss waits for deferred sources, including
additional searches during review. Don't review an empty incomplete batch
or share it as a completed TV search. The movie outage fixture went from
six selector calls to one; the TV dispatcher made a fresh search when it
woke instead of reusing the cooldown for up to 30 minutes.

The [engine](../packages/engine/acquisition.ts) builds the search window
for all four adapters. It counts whole releases, not individual parts or
reuse of a local pack. A fixed choice cannot advance on a skip. An in-flight
registration has to resume at its exact saved position, even if that
position is no longer available for a fresh search. A [book continuation](../test/integration/book-quality.test.ts)
can spend only the remaining positions on a new ranking. Reusing the same
index in that new ranking no longer rejects an unrelated edition.

[Movie and TV selection](../src/worker/video-selection.ts) now share
provider waits, saved approvals, feed scope and backup choices.
[TV tests](../test/integration/tv-acquisition.test.ts) reproduced a new
title search after a feed miss and after a failed download that still had
another usable feed choice. Both now make zero title searches. A failed
download with no usable feed choice makes one. A season promotion stays
within the approved feed batch. A review can choose a listing, not rewrite
its download identity.

Independent review found two other ways to escape the feed. After reopening
a converted database, an old ranking could promote an out-of-batch backup
even though the first release was rejected before download. A rejected
local pack could also count as a failed download. The search now checks
saved choices against the same scope and requires a failed download from
this feed before widening. Both cases failed locally before the fix.

Books can still hand recovery to a new acquisition while video advances
within its attempt. Move that remaining orchestration into the engine.
The old layout has no shared decision history. Keep the explicit conversion
gate until equivalent recovery is demonstrated for in-flight work.

**Recovery after an interruption (local):** prior exclusions and failures
of the current attempt are separate inputs to [candidate history](../packages/engine/choices.ts).
The engine derives disk-space blocks, failed downloads and the decision to
split a stalled group from the rejection record, not the last transfer or
mutable flags on a worker. Only still-missing items from a splittable batch
can split, once. Neither a fixed selection nor a disk-space failure allows
that fan-out. TV still supplies the requested episode scope and routes each
result to the live claims. A capacity rejection doesn't prevent a smaller
candidate in the current search from winning.

Before the change, [two dispatcher restarts](../test/integration/tv-acquisition.test.ts)
produced opposite errors. A stall followed by a disk-space block spawned two
new searches. A stall followed by invalid files spawned none. Reopening
the converted database now gives zero and two respectively, without adding
those torrents again. [Movie recovery](../test/integration/movie-acquisition.test.ts)
and Activity distinguish a disk-space block from waiting for a new release.
These restart guarantees require persisted choices, not the pre-cutover path.

Independent review reproduced an automatic movie search after a fixed choice
had already stopped. Completion had committed before the operation acknowledged
it. Both video adapters now treat a finished acquisition as terminal. A manual
movie choice has no alternate search positions, even if it needs to settle a
previously pinned transfer. [Movie tests](../test/integration/movie-acquisition.test.ts)
check the acknowledgement gap on both layouts. Automatic searches exclude
prior transfers by hash as well as listing, without blocking an explicit
choice or an authorized missing-content repair. Do not infer production
recovery from these fixtures: pre-cutover storage cannot recover the complete
set of rejection reasons across a restart.

**Next merge gate:** make the real family routes use this same engine, not
a fourth parallel workflow. Move real catalog and release rules behind the
typed family contract, replace family job, recovery and retirement decisions,
and exercise all three through the same dispatcher. Convert remaining readers
to explicit provenance and shared history. Delete the temporary schema
selector, legacy writers and projections before selecting the new schema as
the only startup path. No dual writes or indefinite compatibility mode.

**Acquisition operation boundary (local):** [the dispatcher](../src/worker/operation-dispatcher.ts)
binds book selection, child downloads, movies, TV and the synthetic album to
[one operation handler](../src/worker/acquisition-operation.ts). The handler
checks the route, isolates a withdrawn add from normal acquisition and owns
the decision to yield. Adapters supply registration evidence; they no longer
run a lease or release it to wait. The registration lock still spans the
final cancellation write. A pending add is not permission to download again.

Previously a transfer wait made a job runnable while the first reader was
still unwinding. A provider wait also released its lease before cleanup.
[Two SQLite connections](../test/unit/operations.test.ts) reproduced both.
Now the wait is a proposed transition until the handler returns. The album
subscribes by registration identity before reading instead of relying only
on a timer. On both fresh and converted databases a completion that races a
stale read survives [restart](../test/integration/album-lifecycle.test.ts):
the dispatcher verifies and publishes without forcing a deadline or adding
the torrent again. Isolated previous-worker restore checks passed for
revisions 18 and 20 through 25. No live rehearsal or cutover.

Independent review caught two regressions in this change. The [movie
configuration](../test/integration/movie-acquisition.test.ts) now identifies
the actual client registering the transfer, not a second lookup. A withdrawal
during observation must fence the previous worker even when its last read
would have put it to sleep. Only explicit cancellation by the worker's own
recovery transaction can acknowledge a cancelled operation. Both cases
failed locally before the fix.

**Publication (local):** [One engine gate](../packages/engine/activation.ts)
captures the exact items and ordered files before verification and rechecks
them in the transaction that selects the version. No publisher call holds
the transaction open. Book imports, repairs and upgrades, Plex and the test
album use the gate. The album also saves a fingerprint of the file mapping
and source at staging, not a hash of the media. An interrupted worker cannot
approve a changed mapping on restart. Staging and restart remain separate
from the verification and completion transaction.

Independent review reproduced three regressions. A rejected [book
selection](../test/unit/importer.test.ts) cannot fall back to a different
file. [Album tests](../test/integration/album-lifecycle.test.ts) reject a
blanket acknowledgement in place of verified item IDs and allow withdrawal
of abandoned submissions even if a changed file blocks activation. Partial
withdrawal keeps the still-wanted track. No live publisher was used.

**Restart after selection (local):** [The engine](../packages/engine/acquisition.ts)
decides which saved effect to resume before advancing the search. An add
with a lost reply must be reconciled even if the release is now blocked.
Movie, TV and album adapters supply evidence; book download jobs enter the
same transfer/inspection check after their multipart handoff. Disagreement
between members of a shared acquisition prevents resuming a different
choice. The engine does not grant a new search budget on restart.

Independent review reproduced two failures: a new retained TV pack could
inherit saved probes by position, and a queued audiobook replacement could
override a later manual choice. [TV](../test/integration/tv-acquisition.test.ts)
now carries probes only on the restored source. [Book tests](../test/integration/book-quality.test.ts)
cover a manual selection after interruption during transfer or inspection.
Withdrawal also cancels a job with unknown co-owners without stopping their
transfer. Local acceptance: 2,783 tests, typecheck, web build, generated
database types, runtime scripts and previous-worker upgrade/restore checks
for revisions 18 and 20 through 25 passed. No live rehearsal or cutover.

**Completing publication (local):** Previously a crash after selecting a
movie could repeat the scan and verify calls. A partial pack could become
available with no job for the missing episodes. The [engine](../packages/engine/activation.ts)
checks the batch scope, then selects, records availability, closes the
reservation and queues still-wanted gaps in the same SQLite transaction.
An indivisible group must be complete. A withdrawal can remove a staged
part without authorizing a new publication. This does not make filesystem
changes or external service calls transactional.

The [movie](../test/integration/movie-acquisition.test.ts) and
[partial TV](../test/integration/tv-acquisition.test.ts) dispatcher tests
interrupt the worker on both sides of that commit. A failed finish rolls
back selection. A lost acknowledgement after commit resumes without another
Plex scan, download or successor. A [repair reported immediately afterwards](../test/integration/release-health.test.ts)
gets its own job instead of joining the completed one.

Independent review reproduced two missing recovery paths. A restarted
worker now reconciles the live view if the committed version is still
selected, including after an obstruction prevented removal of the old link.
It does not submit or select again. An unbounded reservation on a pre-cutover
database can gain another member during verification. That member can join
the successor but never the already verified selection. Local checks:
2,793 tests, typecheck, web build, generated database types, runtime
scripts and the seven previous-worker restore rehearsals passed.

**Staged or reusable versions (local):** Families return version evidence,
not a separate routine that can publish or complete the job. Movie and TV
acquisitions run the same publisher on fresh and recovered versions.
Reusing an existing version cannot displace a pending transfer. With
[two movie policies](../test/integration/movie-maintenance.test.ts), staging
720p under one policy and upgrading the other to 1080p used to leave the
first publisher unable to proceed. The restarted worker verifies the
original paths or refuses to act if the saved publisher or version changed.
Independent review reproduced another case where a cached search snapshot
predated the committed import. The [replay test](../test/integration/movie-acquisition.test.ts)
interrupts one movie twice (after adding and after staging). The search
snapshot no longer supplies registration, transfer or publication authority.
This does not yet move multipart book coordination or the separate verify
operation for independently submitted items into that entry point.
Local acceptance: 2,794 tests, typecheck, web build, generated database
types, runtime entrypoints and seven previous-worker restore checks passed.

**Publisher waits (local):** Waiting for an index no longer occupies a
[worker slot](../src/worker/operation-runtime.ts) between checks. A negative
Plex read or an explicit indexing delay from an independent service yields
the operation. A missing file, unexpected item ID or provider error still
fails verification. [The engine](../packages/engine/activation.ts) sets the
window. [The worker](../src/worker/publication-wait.ts) records the version,
deadline and next permitted scan before reading. Events can accelerate a
read, not grant approval or another scan. A reconnect wakes Plex sections,
not unrelated publishers. A restart rechecks the original intent against
current demand. It does not repeat the download.

[Movie tests](../test/integration/movie-maintenance.test.ts) interrupt a
negative read with an event and reopen SQLite before verifying the same paths.
[TV](../test/integration/tv-acquisition.test.ts) and the [synthetic album](../test/integration/album-lifecycle.test.ts)
both lose one requester while waiting. Only the still-wanted members publish.
Independent review reproduced a credential change bypassing TV staging
rollback, and an explicit retry after provider errors inheriting an expired
window. The promotion guard now handles invalidated approval on the same
destination. Only explicit retry of a failed job renews the window, not
the version identity. Both regressions have local tests.

Local acceptance: 2,801 tests across 269 files, typecheck, web build,
generated database types, runtime scripts, eight cross-build interruption
runs and seven historical schema restores passed. The second review
confirmed both fixes. No live deployment or database was inspected.

**Multipart choices (local):** A choice may require multiple transfers but
uses one ranking position. [Ordered submission](../packages/engine/parts.ts)
stops at the first rejection. A lost reply is not a rejection. Reconcile
the specific pinned add before advancing, including after withdrawal.
Where the parts run in separate jobs, the first decision reserves the
remaining choices in the same transaction as rejection. A sibling can
record its failure but cannot start another replacement. Book-specific
checkpoints still describe how to recover an add. The item worker uses
one operation lease instead of independent child jobs.

[Book tests](../test/integration/book-quality.test.ts) run both parent-first
and child-first failures, including giving the replacement a turn before
the pending add settles, a finishing sibling, explicit narration and
withdrawal. [The album](../test/integration/album-lifecycle.test.ts) exercises
the server and dispatcher with a two-part choice and a single replacement.
Each staged file has its own [contributing source](../packages/lifecycle/inventory.ts).
Cleanup checks the whole version and the seed obligations of each transfer;
it removes only the client records, not files. Missing ownership blocks it.

Independent review reproduced a missing first transfer waiting indefinitely,
an ownership change during observation and a crossed release/transfer
pair at staging. Confirmed absence now rejects the choice; uncertain
ownership fails closed. A second sequential read only reversed the race.
Multipart inspection now requires a single consistent client snapshot.
[Staging tests](../test/unit/lifecycle-multipart.test.ts)
require the exact pair, not just two separate links to the same acquisition.

Review also identified two races reproduced in the book dispatcher. Withdrawal
during inspection must not turn a temporary lack of demand into a permanent
veto if the reader returns before the reservation closes. And volume one
must not become an incumbent that disqualifies its own second volume.
Initial multipart imports now use the same [verified publication](../src/library/quality-state.ts)
as upgrades, with no incumbent to beat and no extra model call. An incomplete
or truncated edition cannot win, nor can it displace a concurrent selection.

Local acceptance: 2,843 tests across 270 files, typecheck, web build,
generated database types, runtime entrypoints, eight interrupted worker
runs and seven previous-worker restores passed. The TV timer-only retry
test passed 16 consecutive runs without synthetic transfer wakes. Independent
rechecks found no remaining failures in the reproduced cases. This is
fixture evidence, not a rehearsal on a frozen deployment backup.

### Recovery after a publisher accepts a write

The publisher accepting files, an index showing them and Podible selecting
a version are three distinct facts. [Activation](../packages/engine/activation.ts)
checks authoritative receipts again after a positive index read. In the
[album dispatcher](../test/integration/album-lifecycle.test.ts), withdrawing
one receipt while the index still lists both tracks used to promote both.
Now neither is promoted and restart submits only the missing track.

After commit, books, movies and TV check the same ordered file membership
across the physical read and the acknowledgement transaction. Recovery can
repair the view, not select again. A [reused movie](../test/integration/movie-acquisition.test.ts)
used to skip that repair because the original download belonged to another
request. The current selection, not the original downloader, authorizes
restoring a link. It does **not** authorize invalidating shared bytes.

Independent review reproduced two more failures. [Manual recovery](../test/integration/recovery.test.ts)
now includes only the explicitly selected same-movie version from another
policy. [View reconciliation](../test/unit/library-view.test.ts) checks the
recorded size of every source it will link and rechecks its identity before
writing. It cannot silently relink a truncated neighbor. A normal import
checks its own links and changes, not every untouched volume. An interrupted
view journal still requires a full check.

Remaining boundary: the worker still locates a completed reuse from the
movie decision before validating today's selection. Separate job shapes
must not be the long-term index of what needs repair. No installation or
live database was used for this work.

Local acceptance: 2,858 tests across 270 files, typecheck, web build,
generated database types and runtime entrypoints passed. Eight interruption
cases and seven previous-worker restores passed with isolated fixtures.
Independent re-review found no additional blocker in the two repair fixes.

**Withdrawal, return and grace (local):** [Demand policy](../packages/engine/demand.ts)
now distinguishes shared or independently approved work, unknown authority,
withdrawn reservations and staged writes. SQLite supplies the exact membership
and records the withdrawal in the same transaction. [Grace](../packages/lifecycle/claims.ts)
starts at each item's last withdrawal. Review starts at the earliest eligible
item; removal of one client registration must wait for its last consumer.
The [retirement writer](../packages/lifecycle/retirement.ts) checks again under
the write lock, including a new withdrawal during the client read. This is
separate from the tracker's seed minimum. Files and active editions stay put.

Independent review reproduced a lost membership, a terminal publisher with
no runnable owner and demand changing on the final verification attempt.
[Album RPC and dispatcher tests](../test/integration/album-lifecycle.test.ts)
cover all three after restart, including partial withdrawal. Missing proof
blocks retraction. A valid change of scope rechecks the same version without
spending another failure or submitting another transfer. Independent tracks
can retire separately; a shared pack stays while either track is wanted.

[Book tests](../test/unit/service.test.ts) withdraw during inspection and
review. Import and promotion recheck demand under the write lock. A manual
choice and another reader both protect a download. [Returning multipart
requests](../test/integration/book-quality.test.ts) can finish a staged
edition after a partial import, but only with the same ordered offers and
verified ownership. Staging records the ordered offer keys before adding
anything. Even if the search ranking is gone, a lost add reply need not
split the edition. Completed imports can resume review without searching
again.

**Ordered ownership (local):** [The shared choice](../src/db/lifecycle/parts.ts)
records the selected offers in order before submission, then binds each slot
to a writer, release and transfer under the same lock as the handoff. Books
create a pending version first; inline item jobs link the version after
inspection. Neither a reservation nor a completed job proves file ownership.
Activation checks actual imported files and the exact assignments.

Independent review reproduced a stranded second part, concurrent retries
of a replaced edition, stale destinations and missing sibling links after
upgrade. [Return tests](../test/integration/book-quality.test.ts) cover both
orders of recovery and import after a lost registration reply. The
[one-time import](../test/fixtures/cutover/import-parts.ts) uses consistent
old job, version and transfer records, not the newest job for a release.
[Album tests](../test/integration/album-lifecycle.test.ts) reject missing
writers and prevent publishers changing the file order or track assignments
being verified. Unsealed old item receipts cannot authorize promotion.

Re-review found that two withdrawals of the same pair could split the
imports between editions. Reuse the exact choice on return. Only a proven
cancelled writer can yield its slot to a replacement. The conversion test
starts with two older writers and a partly withdrawn second edition. The
dispatcher test verifies both files publish together after two restarts
with no extra transfer registrations.

The [shared download watcher](../src/worker/media-completion.ts) gives a
controllable inactive transfer one bounded restart window within its original
deadline. [A lost pause reply](../test/integration/media-completion.test.ts)
followed by eleven minutes offline and a returning reader resumes the original
transfer. An observer without restart authority gets no extension.

Local acceptance: 2,908 tests across 271 files, typecheck, web build,
generated database types and runtime entrypoints passed. The cross-build
rehearsal passed eight interruption cases and seven previous-worker restores
with isolated fixtures. This does not verify the deployment backup or cutover.
One earlier full run failed to publish an already imported pair on return.
It did not recur in 40 isolated cases, 120 mixed inspection/withdrawal cases
or the full rerun. The test now checks the saved publication verdict too;
the cause of that intermittent failure is still unknown.

**Interrupted cleanup:** The [shared worker](../src/media/eviction.ts) now
records original file evidence before staging. The [filesystem adapter](../src/media/eviction-files.ts)
checks both paths, staging ownership and file identity at mutation time.
Only deletion requires the unchanged policy. A returning request can restore
verified survivors despite an unrelated configuration change, never on a
different mount. On restart after the database commit, original evidence
is mandatory before repairing links for selected survivors. A missing file
remains missing. A movie requested again can reuse its [proven original
transfer](../src/media/release-health.ts), not every transfer attempted.
That permission does not authorize modifying or deleting a seed.

Independent review found three gaps: creating a staging directory after
losing the lease, recording absence after a foreign file reappeared during
disk observation, and restoring a link for an unverified episode in a
different season. [Movie](../test/integration/retention-execution.test.ts)
and [TV](../test/integration/tv-retention.test.ts) regression tests reproduce
those cases and now pass. [Movie re-request tests](../test/integration/movie-acquisition.test.ts)
cover both database layouts and a rejected alternative. The retained torrent
was reused without adding, pausing, rechecking or removing it in the fixture.
Independent re-review confirmed all three fixes. Local acceptance: 2,936
tests across 272 files, typecheck, web build, generated database types,
runtime entrypoints, eight cross-build interruption tests and seven isolated
previous-worker restores passed. No deployment backup or live cutover was used.

**Returning requests (local):** [Admission](../packages/engine/demand.ts)
separates what the request needs from what restarting a job would affect.
An idle search can be replaced after failure. If a registration or a write
to a publisher remains unresolved, resume its exact checkpoint instead.
Never restart half a pack over another viewer's live episode. Never join an
incomplete edition on the strength of one volume. [Job control](../src/db/job-store.ts)
applies the resulting actions inside the request transaction, preserving
cooldowns and retry delays. Reading feed eligibility does not run the plan.

The [movie](../test/integration/movie-acquisition.test.ts),
[TV](../test/integration/tv-acquisition.test.ts), [multipart book](../test/integration/book-quality.test.ts)
and [album](../test/integration/album-lifecycle.test.ts) cases cover lost
replies, interrupted publishing and competing requests. A confirmed add is
bound without repeating it. A missing reply is not proof of absence.
[Revision 26](../src/db/lifecycle/upgrade.ts) restores reservations closed
by earlier shared workers despite a pending book add. It does not start
jobs. [Startup tests](../test/integration/lifecycle-startup.test.ts) cover
interruption, rollback, reopening and conversion. Before conversion an
unresolved book add holds off another search and requires explicit retry.

**Book proof correction:** The intermittent import failure noted above
reproduced under concurrent macOS hardlink lookups (5 failures in 8 runs).
[File proof](../src/media/file-inventory.ts) checks the canonical parent
and inspects the leaf without following a symlink, just as adoption does.
All 40 repeated imports and promotions passed despite 9 peer-name lookups.
[Proof tests](../test/unit/media-publication.test.ts) reject symlinked
parents, symlink leaves, and inheriting a replaced file's proof.

**Review and acceptance (local):** Independent review reproduced a failed
book search blocked by another format, loss of an unsettled add on older
databases and a TV upgrade that lost its settlement evidence. The book
worker now yields only an unstarted format to a proven owner. A refusal
after [registration](../src/media/transfer-manager.ts) carries the result
through [replay](../src/worker/attach-download.ts), including loss of reuse
eligibility or capacity. Re-review confirmed the book cases and replayed
the TV refusal with one inspection, zero adds and no outstanding claim.
2,972 tests across 273 files, typecheck, web build, generated database types,
runtime entrypoints, eight cross-build interruption cases and seven prior
worker restores passed. No deployment backup or live cutover was tested.

**Multipart replacement (local):** A saved ranking says which alternatives
were reviewed, not who is allowed to start them. A second search can keep
a live transfer but choose different backups. Before this change, stalling
both parts after that search registered both the obsolete and current backup.
The [choice record](../src/db/lifecycle/recovery.ts) now names the current
coordinator. The [engine](../packages/engine/acquisition.ts) commits one
decision with the rejection and any successor. The losing writer records its
own failure but cannot start another search. A stopped choice stays stopped.
The [one-time import](../test/fixtures/cutover/import-recovery.ts) preserves
existing decisions, including jobs queued before explicit handoffs.
Pre-conversion databases still use the old reservation keys.

[Book regressions](../test/integration/book-quality.test.ts) include a lost
first add, an inherited first part, a blocked second add, explicit retry,
and upgrading with the second add still in flight. The [album](../test/integration/album-lifecycle.test.ts)
records which part actually failed, independently of the part being watched.
After confirmed absence, [movies](../test/integration/movie-acquisition.test.ts)
and [TV](../test/integration/tv-acquisition.test.ts) consume the pending add
in the rejection transaction. Interrupting it leaves the original add for
reconciliation; interrupting after commit cannot resubmit that choice.

Independent review reproduced one more upgrade ordering: the inherited
part had already queued a successor using its original ranking while the
returning search still had an unresolved add. [Import](../test/fixtures/cutover/import-recovery.ts)
preserves that job and ties it to the current coordinator for the same item.
It waits for settlement and uses the current alternatives only if it has
not already begun its own selection. Re-review confirmed the seven book
regressions (160 assertions). Local acceptance passed: 2,989 tests across
274 files, typecheck, web build, generated database types, runtime entrypoints,
eight cross-build interruption cases and seven isolated previous-worker
restores. These are local fixtures, not evidence from a deployed database.

**Multipart publication (local):** Removing the second writer after staging
used to let both tracks publish. [Books](../src/library/book-parts.ts) and
the [item worker](../src/worker/item-publication.ts) now require the same
[proof](../packages/engine/parts.ts) before verification and again at commit:
every ordered part has its reserved writer, release and transfer, and every
file has the corresponding origin. Multiple items may share a file. Two
parts cannot both claim it. A partial manual or feed import stays unavailable.

Revision 27 of the shared store links book assets to their actual import
jobs and restores proven pending choices, not guesses based on the last
download. [Upgrade tests](../test/integration/directed-book-parts.test.ts)
cover failed and archived writers before and after saving output, older
import children and retained alternatives. [Album tests](../test/integration/album-lifecycle.test.ts)
change ownership during verification and across restart. Independent review
reproduced failed retry and exposure of unfinished alternates on upgrade;
re-review confirmed retry and preservation of legitimate alternates.
Local checks passed: 3,017 tests across 276 files, typecheck, web build,
generated database types, runtime entrypoints, eight cross-build interruption
cases and eight isolated previous-worker restores (18 and 20 through 26).
This is not an automatic conversion of pre-cutover installations or a test
against a deployed database.

**Multipart handoff and lost replies (local):** The [engine](../packages/engine/acquisition.ts)
now registers the selection before choosing whether to observe it directly
or hand off to other writers. The book-specific early exit is gone. If a
client accepted a transfer but the reply was lost, the worker must record
the exact client and transfer before releasing the reservation, even when
another part failed. If the last requester leaves, [settlement](../src/worker/settle-add.ts)
only observes existing transfers. It never launches a replacement. Each
unanswered add survives restart until its own outcome is known.

[Interrupted group tests](../test/integration/book-add-settlement.test.ts)
cover a lost second reply, a missing or disappearing registration, and a
first writer failing before or after committing its file. The [book service](../src/library/service.ts)
checks the producer, edition, release and position of committed output, not
whether the writer subsequently acknowledged success. Independent review
reproduced the extra backup download without that check. [Withdrawal tests](../test/integration/book-registration-withdrawal.test.ts)
cover either ordering of withdrawal and retry exhaustion; [returning requests](../test/integration/book-quality.test.ts)
reuse a retryable writer without starting another search.
Re-review confirmed the seven settlement regressions. Local acceptance:
3,033 tests across 278 files, typecheck, web build, generated database
types, runtime entrypoints, eight cross-build interruption cases and eight
isolated previous-worker restores passed. No deployment backup or production
cutover was tested.

**Resuming part groups (local):** [The engine](../packages/engine/parts.ts)
checks that the already assigned parts are consecutive, have distinct
transfers and still belong to the expected writers. A new coordinator
cannot take over an unassigned suffix from a live owner. Resubmission
checks the same reservation again after waiting on the client. Without that
check both [the album](../test/integration/album-lifecycle.test.ts) and
[a book](../test/integration/book-add-settlement.test.ts) attempted an add
after the first writer had been replaced. Joining a book now also requires
the first volume's actual producer output, not just a successful job.
All three regressions failed before the change. Local acceptance passed:
3,038 tests across 278 files, typecheck, web build, generated database types,
runtime entrypoints, eight interruption cases and eight previous-worker
restores on fixtures. Independent review of this change is still pending.

**Record-only retirement (local):** [Maintenance](../src/media/torrent-retirement-worker.ts)
and the [item worker](../src/worker/item-operation.ts) reconcile pending
removals before considering new ones. A pass considers each client and
native transfer ID once, and skips busy registrations. Item jobs schedule
the next review at the earliest deadline; maintenance uses its existing
periodic job and work budget.

The [shared removal operation](../packages/engine/retirement.ts) requires a
single synchronous authorization at dispatch, checks the observed proof
and the last saved proof, and confirms absence before finishing. An existing
dispatch can reconcile confirmed absence after restart. A client error is
not absence. [Fault injection](../test/unit/torrent-retirement.test.ts)
reproduced duplicate, skipped and late authorizations in the maintenance
path before the change. [Operation tests](../test/unit/registration-removal.test.ts)
cover conflicting claims, stale counters, lost lease, grace and duplicate
nominations. The Transmission adapter still checks its session and numeric
record identity. A pack replacement still requires its own Plex proof.
Neither adapter may delete files. Local acceptance passed: 3,050 tests
across 279 files, typecheck, web build, generated database types, runtime
entrypoints, eight interruption cases and eight isolated previous-worker
restores. Independent review of the new scheduling and dispatch rules is
pending; these runs did not access production.

**Withdrawal commands (local):** The engine distinguishes jobs that can
stop immediately from observers that must check the client under their own
lease. It wakes or retries every staged publisher, not just the first job
that could satisfy a new request. The request transaction applies those
commands, closes cancelled acquisitions, and schedules any view repair or
grace review together. The item worker uses a dated review. Existing
maintenance still checks book and video retirement periodically.

[Book tests](../test/integration/shared-demand-books.test.ts) reproduced
an unnecessary wake when a second reader remained and a wake of unrelated
jobs on renewal. Both now address the actual transfer writer, not a torrent
hash. A [movie test](../test/integration/shared-demand-movies.test.ts)
reproduced cancellation with a mismatched command. The transaction now
rejects that mismatch and an [album job](../test/integration/album-lifecycle.test.ts)
missing its acquisition link. Manual downloads keep their prior deadlines.
The pre-conversion layout still lacks those job bindings. Local acceptance:
3,054 tests across 279 files, typecheck, web build, generated database types,
runtime entrypoints, eight interruption cases and eight isolated restores.
Independent review is pending; no production verification.

**Recovering retirement (local):** [The journal](../packages/lifecycle/registration.ts)
owns the removal record, pending lookup, ownership checks and conditional
writes. Both adapters use the same phases and proof schema. The existing
record keys and extra evidence are retained: work, transfer and item IDs
for the item worker; client session, library binding and any required
Plex replacement evidence for maintenance. No startup rewrite is required.

Changing the saved binding or configuration used to let the [item worker](../test/unit/lifecycle-retirement.test.ts)
finish a removal. [Maintenance](../test/unit/torrent-retirement.test.ts)
listed both and a changed consumer revision as resumable. All six restart
cases now keep the registration locked. A separate test changed the receipt
between the last client read and dispatch. With identical counters in the
same field order the simulated client received one removal before the
stale receipt was noticed. The final transaction now compares the saved
receipt on every send and the client receives zero commands.
Local acceptance: 3,062 tests across 279 files, typecheck, web build,
generated database types, runtime entrypoints, eight interruption cases
and eight isolated previous-worker restores. Independent review remains
pending; no production database or client was used.

**Dispatch and acknowledgement (local):** [One assignment rule](../packages/engine/parts.ts)
now governs both saving an assignment and accepting a successful handoff.
Only the current position may change. A replacement must keep the original
release and transfer, and the database must prove cancellation of the old
writer. The coordinator checks the actual assigned workers before releasing
its reservation, in the same transaction as its checkpoint. A partial
group remains valid while later parts are still being registered.

The [book worker](../test/integration/book-add-settlement.test.ts) used to
report success when the first writer changed during the final handoff or
just before acknowledgement. Both cases now stop, and after restoring the
binding a restart finishes without a new search, job or client add.
A stalled book part also used to queue a new search after losing a sibling.
The [album worker](../test/integration/album-lifecycle.test.ts) registered a
replacement when a writer was replaced during a check for a missing part.
Both now require current group ownership to authorize recovery.
Local acceptance: 3,074 tests across 279 files, typecheck, web build,
generated database types, runtime entrypoints, eight interruption cases
and eight isolated previous-worker restores passed. Independent review
is pending. No production data or services were used.

**Multipart observation (local):** The [dispatcher test](../test/integration/transfer-group.test.ts)
starts three volumes through the normal registration path. One admitted
writer subscribes the eligible parts before reading. One Transmission
request observes all three, matching by hash rather than response order.
Progress and deadlines are independent. A completed sibling can proceed to
inspection after restart under its original job ID. A missing or paused
part, stall, retry or client error still requires its own worker. A wake,
new lease or withdrawal during the read cannot be overwritten. Returning
the wrong identity for the last part advances none of the group.

This shares observation, not the import jobs. It does not combine old
leases, retroactively change producer IDs, or infer that a partial edition
is ready. Clients without group reads keep individual observation.
Local acceptance: 3,082 tests across 280 files, typecheck, web build,
generated database types, runtime entrypoints, eight interruption cases
and eight isolated previous-worker restores passed. Independent review
then reproduced one moved torrent exhausting a healthy writer's attempts.
After a failed group read the retry checks only its own torrent. After
restart the healthy writer can import, the moved writer stays blocked,
and the incomplete edition cannot publish.

**Retirement inventory (local):** An item, a catalog page or an old
acquisition can nominate a registration. On shared databases the
[inventory](../packages/lifecycle/retirement.ts) checks the exact identity,
consumer membership, origins, seeds and unresolved holds. A hold on one
side of a shared file used to leave the other side eligible. Both now
wait. The [maintenance preview](../test/unit/torrent-retirement.test.ts)
used to propose a pending or completed removal again if a secondary lookup
was missing. It now reads the same journal as the dispatcher. The old
lookup still protects existing maintenance claims.

Eligibility is not recovery. After a lost reply, a hold must prevent a
second send, not obscure the mode of the registration or prevent the
original worker confirming absence. The [album restart tests](../test/integration/album-lifecycle.test.ts)
cover both outcomes. These changes do not authorize new kinds of cleanup.

Independent review found two restart gaps when a secondary lookup was
lost. While removal is pending, only the original claim can restore the
lookup at settlement. Conflicting entries still block settlement. After
settlement, [test request cleanup](../test/integration/test-request-retirement.test.ts)
uses the same client and hash as preview. It finishes on the first pass
without another client read or command. Independent rechecks confirmed
all three fixes. Local acceptance: 3,090 tests across 280 files,
typechecking, web build, database types, runtime entrypoints, eight
interruption tests and eight isolated previous-worker restores passed.
No production client or data was used.

**Single and multipart publication (local):** A saved upgrade could pass
review after losing its producer, its transfer or its destination if it
had only one part. Now the [same proof](../src/db/lifecycle/parts.ts)
checks the job and version, complete file membership, release, transfer,
client and native ID before review and again inside the activation
transaction. A multipart version also needs its original order. A job
that abandoned a multipart offer can publish a different, single release;
a surviving fragment of the old selection cannot stand in for it.

[Book tests](../test/integration/book-quality.test.ts) change the evidence
during review and after reopening SQLite. [Directed imports](../test/integration/directed-book-parts.test.ts)
exercise direct downloads and older import children on fresh and converted
databases. Explicit performances and repairs must match the original
request. Revision 28 hides staged single-part upgrades and repairs, just
like unfinished groups. It preserves completed alternates and active
editions. It does not convert a pre-cutover database.

Independent review reproduced three gaps: a changed client, a revoked
report and a historical repair with no managed torrent. A report is
rechecked at commit. Only the reporting job can select another file from
the same local release, with the exact output and all its files intact.
That proof never creates a registration or authorizes transfer control.
New repair plans save the client and release observed before file
selection. Staging must match that observation. A missing source snapshot
does not let the next worker choose a new client. During a revision 28
upgrade, a historical managed repair needs an earlier matching client
observation or download marker. A historical local repair needs no
matching managed transfer. Without proof the original stays selected.
Independent rechecks included an attachment during selection, changing
the client after losing a snapshot, and successful restarts for both
managed and historical repairs.

Local acceptance: 3,114 tests across 280 files, typechecking, web build,
generated database types, runtime entrypoints, eight interruption checks
and nine [isolated previous-worker restores](../scripts/check-worker-upgrade.ts)
(18 and 20 through 27) passed. No production backup or client was used.

### First downloads and recovery

Recording a file is not permission to make it available. The first
[download job](../src/library/service.ts) and its publication intent now
commit together, whether the selection needs one transfer or several.
The [worker](../src/worker/acquire.ts) and manual requests use the
[same producer proof](../src/library/book-parts.ts). Returning demand
can finish the review after withdrawal without a search or a second add.
First downloads do not need a model call to compare editions.

Independent review reproduced six failures plus a control. A lost add
followed by a different manual selection now settles the old admission
without submitting another download. Selecting the same release joins
the existing job, resumes its failed writer, or queues a review of only
the committed edition if the writer already succeeded. Revision 29 and
offline conversion stage proven [older single writers](../test/fixtures/cutover/import-parts.ts),
including retryable failures. Old title-only holds need independent
authority and an unambiguous matching release. Published editions are
not rewritten. All seven local probes passed on recheck.

[Activation](../packages/engine/activation.ts) now uses one check for
initial selection and recovery of committed files. It reads the exact
bindings once before verifying and again under the write lock. Recovery
can acknowledge the selection and repair a view, never select again.
[Lock and lease tests](../test/unit/media-publication.test.ts) complement
[real dispatcher restarts](../test/integration/transfer-group.test.ts).
Local acceptance: 3,129 tests across 280 files, typechecking, web build,
generated schema, runtime scripts, eight interruption cases and ten
[isolated previous-worker restores](../scripts/check-worker-upgrade.ts)
(18, 20 through 28) passed. Startup does not convert a pre-cutover library.

### A download is not its publisher

The same movie file can appear in two quality profiles. Only one job
downloaded it, but each profile has its own publication to recover.
[Promotion](../packages/lifecycle/versions.ts) now writes the responsible
acquisition on each verified item in the selection transaction, before
the intent is cleared. For a multipart item that is the parent, not a
contributor. A manual reselection or restoration grants no old job rights.

[Video recovery](../src/worker/media-completion.ts) checks the current
items under the view lock, verifies their files, then checks again in a
write transaction. It needs no saved ranking or intake payload. The full
manifest still governs cleanup and pending journal recovery. Unchanged
links get rechecked only for the publisher's items and version.
[Movie retries](../test/integration/movie-acquisition.test.ts) leave a
missing link for the other profile alone. [TV tests](../test/unit/lifecycle-video-versions.test.ts)
cover independent reselection within a pack.

Revision 30 and offline conversion bind old active selections only to
one corroborated unfinished or failed execution. Ambiguous history stays
unattributed. Independent review reproduced a lost retry after failed cleanup
and SQLite accepting a boolean in place of a version ID. Both probes passed
after fixes on both migration paths. Eight interruption checks and eleven
[isolated previous-worker restores](../scripts/check-worker-upgrade.ts)
(18, 20 through 29) passed locally, as did 3,134 tests across 280 files,
typechecking, web build, generated schema and runtime scripts.
This is not a deployment rehearsal.

### Who approved a book edition?

Revision 31 records the approving acquisition on the version at the
[first handoff](../src/library/service.ts). Publication checks the ordered
writers, their files, item membership and handoffs before naming that
acquisition on the active item. Each part keeps its own source. A direct
manual selection or a reported reimport can supply its own approval.
Missing or conflicting history grants no recovery rights. We do not guess
an approver for old editions.

Independent review found two problems. Redirecting a handoff to an
unrelated search for the same book could make it the publisher, and
resuming a partially imported edition under a later search could lose
the original approval. [The first case](../test/integration/book-quality.test.ts)
now requires the original approval, not just the current handoff.
[The second](../test/integration/transfer-group.test.ts) accepts a new
writer only through the recovery record for that same ordered choice.
Rechecking the same selection preserves its publisher; switching editions
by hand cannot give an old job permission to publish.

Local evidence: eight interruption cases and twelve
[isolated previous-worker restores](../scripts/check-worker-upgrade.ts)
(18, 20 through 30) passed. No deployment data was used. Two full runs
each stopped in a different movie restore test with returning demand.
One caught a file identity check after linking; the other did not expose
the underlying error. With diagnostics enabled the full suite and six
repetitions of the retention tests passed. With diagnostics removed,
3,138 tests across 280 files, typechecking, web build, generated schema
and runtime scripts passed. Cause not established; no file safety checks
were relaxed.

**Revision 32 (local evidence):** A book writer now gets its destination in
the enqueue transaction. Import, output commit and publication check the
same assignment. A command can contradict it but cannot redirect it.
The upgrade checks previous commands against reservations, staged selections,
specific performances, repair requests and recorded outputs. Missing placement
does not authorize allocating another edition. Required file review survives
lost instructions, including after inspection. Tested single and multipart
restart, corrupted assignments, reassignment during commit and the previous
revision 31 worker upgrade and restore. This is separate from the verified
revision 31 production handoff.

### Migration and rollback

The one-time conversion is complete. **Do not run it on the current Cyprus
database.** The [archived command](https://github.com/mmgoodnow/podible/blob/12daadb4dfdd82574721d64580e0f249481facc2/scripts/rehearse-lifecycle.ts)
and [runbook](https://github.com/mmgoodnow/podible/blob/12daadb4dfdd82574721d64580e0f249481facc2/docs/architecture-plan.md#migration-and-rollback)
are pinned together for an isolated rehearsal on a closed pre-cutover copy.
They are not part of startup, rollback or the current image. The [mixed
catalog tests](../test/integration/lifecycle-versions.test.ts) still exercise
converted rows, identity, foreign key checks and rollback on failure.

Use the previous compatible image with its own closed backup. Cyprus has
resumed writes: reconcile effects since that backup before any restore.
Never use an old image on the upgraded database or overwrite a live WAL.

The [cross-build check](../scripts/check-worker-upgrade.ts) kills a local
movie upgrade after client acceptance or during Plex verification. It tests
both converting an interrupted previous worker's database and restoring a
pre-upgrade backup for that worker. A worker predating `verify-publication`
cannot open a live job at that stage, even on unconverted storage. For
the Plex check, the old worker creates the pending upgrade, the new worker
is interrupted during verification and the old one resumes from its own
backup. Never edit a pending stage to force startup. Move the upgraded database **and its
sidecars** aside before restoring. The original job must finish with no new
search, duplicate download or file loss. This uses synthetic services and a
pinned historical worker, not a copy of the current deployment.

Do not equate a passing count check with cutover readiness. Review open
attempts lacking exact coverage, transfers with no file proof, alternative
book editions, unresolved provider IDs, and files already known to be missing.
The legacy rows still hold catalog facts, client locations, source metadata,
policy contents, command history, and publication/retirement fences. Preserve
and verify those before dropping any tables. Keep historical IDs opaque;
multiple releases can contribute to one edition and one file can cover many
episodes. Do not infer every episode from a season request.

Before rollout: rehearse on a frozen deployment backup, verify a restore with
the previous binary, quiesce all writers, compare the final backup to the
rehearsal, switch once, and verify library selection, access, transfers,
in-flight work and seed obligations before enabling new effects. A restore
after external effects requires reconciliation, not just a database swap.
Old migrations before the supported baseline are not an import path.

## Previous plan: one lifecycle, one worker

This sequence supersedes the historical priority lists below. The goal is to add
a format by supplying its catalog, selection, inspection and publication rules,
not another scheduler or another implementation of transfer and deletion safety.

| Order | Outcome | Acceptance check |
|---|---|---|
| 1 | Retire replay | Fresh and converted installations run the same native worker on the application database. Refuse unconverted active work. Preserve terminal history and rehearse rollback outside the service. |
| 2 | Finish the shared lifecycle | Run demand, recovery, import, reuse and retirement through common decisions. A secondary failure cannot undo publication. Shared demand, unknown ownership or outstanding seed obligations block retirement. |
| 3 | Restrict persistence and worker dependencies | Move job, settings and administrative access out of the media gateway. Give handlers scoped capabilities, preserve the transaction and lease, and enforce the boundary in tests. Use typed queries for new storage, not a wholesale SQL rewrite. |
| 4 | Prove extensibility | A test-only album must run from request through upgrade, reuse, withdrawal and safe retirement, with interruption and negative cases. No music in the product or music branches in the engine. |
| 5 | Independent review | Check the resulting implementation against these outcomes, fix demonstrated defects and record remaining limits. Distinguish local evidence from production observation. |

Keep the old binary and its matching snapshots outside the running app. Do not
make a failed migration look successful by starting an empty queue. Do not
enable automatic book deletion without proof of consumption and seed safety.

## Results and review

| Gate | Outcome and evidence |
|---|---|
| 1. One worker | The shipped dependency, patch, replay dispatcher and journal reader are gone. Startup uses the same schema for fresh and converted databases. Historical reads are confined to offline migration tooling and detached terminal outcomes. The [upgrade check](../scripts/check-worker-upgrade.ts) kills a movie operation at client acceptance and Plex verification, then resumes it across the previous native-capable release in both directions. It does not certify downgrading arbitrary in-flight work. |
| 2. One lifecycle | [Seed and consumer rules](../packages/engine/retirement.ts) reject incomplete evidence. [Copy dispatch](../src/media/reuse-dispatch.ts) commits the entire fanout or schedules an independent retry. Parallel TV batches pin request, policy and episode scope instead of rejecting an unrelated season's publication. Feed retries remember completed providers, safe cooldown evidence and validated episode research, not replayable HTTP calls. |
| 3. Smaller dependencies | [JobStore](../src/db/job-store.ts) owns job state and [SettingsStore](../src/db/settings-store.ts) owns configuration. Media audits use [scoped reference reads](../src/db/retention-inventory.ts), not a generic table browser. Removed the unused application-wide wipe capability. [Boundary tests](../test/unit/media-boundaries.test.ts) enforce the runtime exclusions. BooksRepo still assembles stores and exposes forwarding methods; this was not a wholesale SQL rewrite. |
| 4. New format | [The album fixture](../test/integration/album-lifecycle.test.ts) now uses the HTTP handler and dispatcher, not a test-only worker. An interrupted second track assessment preserves the original until restart and verified promotion, with no repeat search or add. [Pressure and seed rules](../test/integration/new-format.test.ts) remain separate policy checks. [A real format](adding-a-format.md) still needs integrations and interface work. |
| 5. Independent review | The reviewer assessed the pre-fix tree at B- and reproduced two book deletion defects. The fixes and regression checks are below. This is not a post-fix grade or a production observation. |

### Findings addressed

* **Restart after deletion.** Removing a book used to cascade through the job link but leave a runnable operation. A transaction now blocks a running worker and cancels queued, waiting and failed jobs before deleting their links. [Restart cases](../test/unit/repo.test.ts).
* **Shared requests.** A user can withdraw only their own request. Global removal is admin-only; it does not reclaim files. [Authorization cases](../test/unit/rpc.test.ts).
* **Lost removal acknowledgement.** The same daemon can confirm absence after a restart. A present record still requires the original session before retry. [Retirement cases](../test/unit/torrent-retirement.test.ts).
* **Unrelated inventory volume.** Bound the rows referencing the audited movie rather than every row in the library. Check the same evidence again after asynchronous observations. [Large unrelated table and shared file](../test/integration/retention-execution.test.ts).
* **Startup coverage.** The album previously bypassed application validation. It now uses explicit capabilities for independent work and fails closed without them. This is not runtime plugin loading.

Local verification for `c4b67b5`: 2,129 tests passed across 237 files using
`bun test --only-failures`. After removing the unused database-wipe helper,
the affected handoff and boundary tests passed again in a 153-test focused run.
Also passed: server and web types, generated database types, web build,
runtime scripts, the books Chrome suite, and both directions of the previous
worker rehearsal. A parallel test run missed a process checkpoint; the isolated
crash suite and normal serial run passed. Keep the operational comparison
separate. No new production sample is implied by a local pass.
The historical ledger below describes intermediate versions, not current execution paths.

## Historical implementation record

[How a request works](architecture-map.md) describes ownership and failure boundaries. Cyprus switched to application operations on schema 72. [Cutover evidence](architecture-baseline.md#production-handoff) is separate from the seven-day comparison. Do not dispatch the old journal in parallel.

## Follow-up: demand, availability and ownership

| Work | Evidence or exit condition |
|---|---|
| Separate demand from local availability | Shared admission rejects deliberate eviction. Request history survives; new demand restores availability. See media-acquisition and retention-execution tests. |
| Compare storage tradeoffs across formats | [Shared policy](retention.md#how-the-library-makes-space), one scheduler and one new plan per pressured device. Mixed movie/season fixtures check both winners. The operation dispatcher and Activity tests cover a low-space wait and recovery. |
| Close interrupted handoffs | Book creation and enqueue commit together. The native download transition and import enqueue commit together. A download add keeps its identity across stages, and acknowledgement joins the binding transaction. See http, book-torrents and torrent-use-recovery tests. |
| Observe standalone book cross-seeds | The collector and attention page use the same registration inventory. The audio and ebook fixtures in book-cross-seed.test.ts verify the reuse directory and reject missing ownership receipts. Monitoring grants no new retirement rights. |
| Record demand by person | Schema 73 adds book requests. The shared engine accepts claims from direct requests, Seerr, adopted books or library intake. A person requesting multiple seasons counts once per season. |
| Remove a watched season independently | Schema 73 records the exact episode IDs retired by a plan. A native worker test keeps another season from the same request, version and seed store, reconciles Plex links, and accepts a newly added episode. |
| Next: book retention | Require trustworthy consumption and active reading evidence, verified ownership of all paths and surviving seed obligations before enabling automatic book removal. |
| Next: separate retention preference from evidence gaps | No implicit pin, inferred requester-level watch completion, tracker value or replacement-cost estimate. Add these only with reliable evidence and comparison cases. Keep test retirement separate until the general path proves equivalent seed and adoption safety. |

## During the soak

All four changes are implemented. See the ledger for verification; deployment and the production comparison are separate checks.

| Order | Work | Completion check |
|---|---|---|
| 1 | Shared acquisition, reuse and recovery | One policy for provider delays, failed sources and safe reuse, with tests for ownership and cooldowns. |
| 2 | Movie and TV workflows | Separate the decisions from orchestration. Exercise them without a worker and rerun restart and promotion tests. |
| 3 | Repository and typed storage | Split unrelated responsibilities into focused stores. Validate stored data and test rollback and lease fencing. |
| 4 | Status and explanations | Share outcomes, safe reasons and retry guidance across views. Test disagreement and redaction cases. |

Compare equivalent windows for real acquisitions, reuse, cost and Plex latency. Retain the rollback pair independently of the new worker.

## Implementation ledger

Only mark work complete with a test or other reproducible evidence. A pilot is not a cutover. Items not listed here are open.

| Items | Status | Evidence |
|---|---|---|
| Soak 4 | Shared outcomes | job-outcome.ts owns safe failure codes, wake and retry semantics for Activity, requests and recovery messages. operation-dispatcher.test.ts runs a provider failure through automatic retry and terminal failure, checking redaction and agreement. |
| Soak 3 | Repository scopes | IdentityStore, BookCatalog and BookAssets own account, book and edition records. Kysely compiles against the generated schema on the original connection. repo.test.ts exercises shared rollback and revoked handles. |
| Soak 2 | Movie and TV decisions | acquisition.ts coordinates restart and dispatch. Each adapter has separate input, search, transfer, import and publication stages. acquisition-decisions.test.ts exercises movie reuse ranking and TV pack recovery without a worker. |
| Soak 1 | Shared policies | release-retrieval, indexer-search-execution, cross-seed and retention suites cover refreshed identities, deadlines, seed-only authority and staging ownership at mutation time. |
| 8-9, 33, 37 | Import recovery | Reconciliation checkpoints IDs, then reads just the current release and its import statuses under the writer lock. The schema 72 partial index avoids scanning unrelated jobs. architecture-rehearsal.test.ts verifies the query plan and byte-identical restoration of a synthetic schema 71 backup. maintenance-execution.test.ts covers a lost checkpoint and a stale one. |
| 8-9, 28 | Book release records | BookReleases owns inserts, status changes, lookups and recovery queries. Kysely uses the existing transaction. Format and status are checked at runtime. repo.test.ts verifies rollback and lease fencing. media-boundaries.test.ts checks literal SQL and query builder writes. |
| 21 | Overlapping release batches | RSS reuse and backfill share up to 50,000 work/release pairs in one worker (positive: one hour, negative: five minutes). Reordered releases map back to their new positions. Errors, malformed results and corrected evidence require a new check. No file, transfer or acquisition permission is cached. See feed-identity.test.ts and reuse-feed-retry.test.ts. |
| 13, 16, 25 | Plex verification | SQLite movie and TV operations subscribe before checking. One stream wakes the matching section or every waiter on reconnect. A missed update falls back to a timed check, not a fresh scan every five seconds. A reopened movie operation takes one scan and two checks when the first check races a notification (movie-maintenance.test.ts). The wait still occupies an operation slot. |
| 31 | Movie progress | Activity and request views select the same saved transfer. A missing selected source never falls back to an earlier attempt, even if that torrent reports a live error (admin-web.test.ts). |
| 12, 16, 38 | Scheduled jobs | Both schedulers finish delayed work before closure. Future starts in SQLite survive a restart, duplicate enqueue and early wakes. The journal adapter is the only runtime code that reads the old workflow tables. |
| 26, 28, 30 | Adapter boundaries | No direct imports among library, movies and TV, including type imports (workspace-boundaries.test.ts). Shared model evidence and selection policy live in media; the Decisions HTTP client has no application imports. |
| 20, 25, 35 | One torrent manifest | Book selection, acquisition, video and reuse share media/torrent-cache.ts and the same safe path and piece checks. A book provider's hash is a cache hint; a pinned release requires a match. torrent-cache.test.ts covers concurrent requests under both rules. |
| 37-38 | Supervised drain | [Operator hold](architecture-baseline.md#drain-before-taking-final-backups) pauses intake, drains existing work and blocks restarts without stopping Transmission. handoff-drain.test.ts runs both server processes in sequence on temporary files. Not activated on Cyprus. |
| 12, 15-17 | Resume and cancellation | Startup, checkpoints and transitions validate resume steps against job-types.ts. Losing ownership signals cooperative work and holds local resources until it exits. operation-dispatcher.test.ts, movie-maintenance.test.ts and architecture-handoff.test.ts cover cancellation, immediate retry and sleeping backfill recovery. |
| 17, 37-38 | Offline staging verified | stage-handoff.ts refuses outstanding work, verifies the new database and leaves both inputs intact. All 326,636 jobs matched on the second Cyprus pair. No writer switch. |
| 10, 31-32 | Cross-seed Activity | Both workers distinguish filesystem checks from metadata failures. Only typed HTTP codes become status details. A reopened worker clears the diagnosis on retry (cross-seed.test.ts). |
| 15, 28, 35 | Job registry | job-types.ts now declares execution mode, starting stage, resource, concurrency, retry and presentation together in dispatch order. The dispatcher derives routes for ordinary and maintenance jobs. Type checking requires a continuation for each multi-stage job. |
| 8-9, 17 | Journal ownership | JobLinks owns the typed command outbox and journal ownership writes. A converted repository and an old handle opened before conversion both reject journal ownership, even before a restart (operation-dispatcher.test.ts). |
| 16, 29, 31 | Dispatch parity | Both workers record model usage, including calls that finish after cancellation. Book selection and transfer receive different dependencies. A requested recovery notification runs only after the final failure is committed and honors dry run. Both regressions reproduced before the fix (operation-dispatcher.test.ts). |
| 19-21, 26, 29 | Reuse discovery | RSS and backfill search use the same media projections, evidence checks and eligibility. All four formats use one feed queue with a live eligibility check. Application retries save matches within the operation, not indefinitely across unrelated jobs. Rotated URLs reuse a match; changes in identity evidence invalidate it. See reuse-feed-retry.test.ts and cross-seed-backfill.test.ts. |
| 24-25, 35 | Cleanup identity | Movie and TV cleanup freeze the same device, inode, timestamps, allocation and link proof before queueing. TV checks against the content root device, not the first candidate file. See retention-proof.test.ts and the retention execution suites. |
| 8, 17, 37 | Handoff admission | Unrecognized standalone work, altered selected-copy identities and incompatible job inputs block startup. The staging test checks both input files byte-for-byte and no output directory on refusal. Recheck the final pair with this stricter preflight. |
| 36, 39 | Soak tooling | [Compare two closed snapshots](architecture-baseline.md#compare-the-soak) for model cost, time to Plex, screen publications, book imports, and reuse yield. The post-switch window started on December 14 at 16:04 UTC. Compare after seven full days. |
| 34 | Architecture map | Follow a movie upgrade through the request, claim, transfer, publication, retry and retirement boundaries in [the map](architecture-map.md). |
| 33 | Native sync history | Keep 30 days of successful, automatic TV and movie request and shadow syncs. Expire at most 20 per transaction. Preserve migrated history, manual jobs, requests, payloads, later generations and failures. sync-history.test.ts covers bounded deletion and rollback on a domain reference. |
| 1 | Fixed locally | Book import succeeds through a forced reuse queue failure; retry works without replaying import (book-selected-copies.test.ts). |
| 2-4 | Fixed locally | TV acquisition restart and URL rotation scenarios; Compose supervisor packaging test. |
| 8, 20, 31 | Partial | Shared release schema and identity-checked inbox refresh; TV Activity and library read the same decision status. |
| 9, 11-16, 22, 33 | First workload | Migration 70: Kysely OperationStore and independent selected-copy dispatch for books, movies and TV. See operations.test.ts for lease expiry, retry, cancellation, wake races and rollback. Prune completed/cancelled operations after 30 days; keep failures. |
| 6, 25, 28 | Partial | Private policy and video packages. No TV-to-movie or movie-to-TV imports. workspace-boundaries.test.ts checks direction and package imports. The runtime graph test excludes dynamic imports and types. Type-level coupling still needs work. |
| 15, 31 | Existing worker | job-types.ts controls concurrency, resources, completion events, refresh, periodic coalescing, Activity grouping and default attempt budgets. dispatcher.ts binds handlers exhaustively. Explicit per-request retry budgets still win. |
| 10, 19-21, 29 | Partial | One narrow providerStep, one video batch policy, explicit inbox refresh on reuse retry. Tests cover durable throttling, rotating URLs and cross-version crash recovery. |
| 36-37 | Cyprus snapshot | [Seven-day baseline and offline results](architecture-baseline.md). Schema 70 to 71 to 70 passed; the only sleeping backfill could be claimed at its saved deadline. Not a production cutover. |
| 8-9 | Chapter storage | ChapterStore owns typed transcript and analysis writes. chapter-store.test.ts covers stale owner rejection and nested rollback. Reset clears operation retries. |
| 19, 23 | Download recovery | One policy for exact editions, passive attachments and exclusive pause checks. Event, polling and initial pack snapshots reject storage errors. See download-lifecycle.test.ts and media-completion.test.ts. |
| 22, 31-32 | Activity and retry | Failed copy dispatches link to the affected item when available. Admin-only retries reset just that failed operation. admin-web.test.ts and test/browser/admin.ts cover privacy, duplicate requests, authority and the button in Chrome. |
| 24-25, 27, 35 | Video inspection | Both imports require a full, unique client file mapping against the saved manifest. Shared video container rules cover discovery, publication and retirement. movie-acquisition.test.ts rejects missing and repeated indices before probing. |
| 12, 22, 33 | Independent retries | After startup, the SQLite worker drains bounded batches even when Reflow reconciliation fails. operation-scheduling.test.ts exercises the failure and shutdown. On unconverted databases reuse jobs themselves still run on Reflow. |
| 6-7, 18, 26, 28 | Engine boundary | Dependency-free @podible/engine owns item identity, acquisition sequencing, admission, claim validation and the verification gate. Duplicate item or file identities are rejected at the boundary. Application scheduling is enabled only on converted copies. |
| 5, 8, 17 | Evidence safety | Journal adapter validates workflow, job ID and execution generation for older TV and reuse evidence. The snapshot below identified the rows that require conversion. |
| 17, 28 | Execution boundary | Only worker/execution.ts, worker/job-journal.ts and runtime/execution-control.ts import Reflow in src. Both schedulers' lost leases stop provider fallback. See media-boundaries.test.ts and indexer-query-plan.test.ts. |
| 12-16 | Periodic metrics | One leased operation replaces per-minute jobs. transfer-metrics.test.ts covers legacy cancellation, revocation during I/O, restart and atomic retry. Observed three successive collections on Cyprus without new metrics jobs. |
| 8, 28 | Chapter contracts | Chapter readers share an evidence module. New receipts pin a JSON digest; old ones require matching intervals and counts. workspace-boundaries.test.ts checks static runtime cycles in src, not type-only edges. |
| 13, 16, 27 | Movie publication | Version, source and publication intent commit together. movie-maintenance.test.ts reopens the database without a journal, rejects changed settings and missing content, then finishes without a second search, snatch or probe. Both manual and feed upgrades also survive SIGKILL during Plex verification without replacing the old copy early. |
| 5, 8, 16-17 | TV evidence | New pre-publication TV file evidence is pinned to the job generation, acquisition and transfer. The offline converter recovered all 11 historical versions lacking source facts and 33 earlier receipts. Keep the journal reader until converted live rows are verified. |
| 17, 33, 37 | Detached history | The offline handoff now converts and verifies all 323,831 linked terminal jobs without loading step payloads into the application database. The live job reader has not switched. |
| 13, 16, 29, 37 | Backfill restart | The application worker resumed round 110 under simulated provider cooldown on the isolated pair. Local tests also cover successful routing, revocation and cancellation. Not registered for live dispatch. |
| 23-25, 30 | Seed checks | All media use a single managed-client factory. Movie and TV retention use one bounded, read-only seed lookup and one seeding minimum. Both reject duplicate file names, incomplete data and unowned records. Independent file evidence and tracker obligations remain required. |
| 13, 16, 23 | Movie transfer | After registration the application stores the exact attachment, manifest and import file identity. Restart tests cover reattachment with no indexer, changed ownership and location, withdrawal and replacement after a stall. Lost add acknowledgement reuses the saved cache reference and checks the client by hash; changed cache metadata blocks recovery. The production scheduler still uses Reflow. |
| 31-32 | Movie progress | Library and Activity share explicit waiting-state rules. A blocked search is not a wait, an additional request cannot reset an active transfer, and a fresh upgrade does not report a previous download's bytes. |
| 11-16, 23 | SQLite movie worker | The normal request and retry paths create a single operation on a finalized schema in isolation. Tests cover cancellation, failed retry, duplicate requests, disconnection, lease loss, a racing wake, reopening SQLite, and killing the HTTP worker during add and Plex verification. No second database. Production still dispatches movie jobs through Reflow. |
| 12, 15, 26 | Worker admission | The SQLite RPC harness uses claimJob. A two-connection WAL test shows same-item conflict, independent progress past a blocked queue head, global per-kind limits, and slot release on wait. The lock set covers linked application jobs only. |
| 11-16, 22, 29 | Chapter restart | The isolated job worker uses the same lease and retry runner as movies, plus identify, transcribe and curate stages. parallel-pilot.test.ts kills it mid-transcription, after an uncommitted provider response and during parallel chapter decisions. Only the uncommitted call repeats. The completed cursor is cleared. Paid providers were simulated for this test. |
| 11-16, 23, 27 | TV pack inspection | The isolated worker runs acquireTv, pins source identities and coverage, resumes groups of four probes and revalidates the import mapping before publication. parallel-pilot.test.ts kills it after probe and adoption batches, verifies one search, selection, registration and mapping, and rejects changed content or ownership. A separate SIGKILL at half-downloaded now resumes from the saved client, binding and progress after a completion signal. Movies and TV park for provider cooldowns without holding a slot. The SQLite TV pack test also kills the process after daemon acceptance and before acknowledgement. A shared movie and TV registration checkpoint recovers one actual add without another search, selection or metadata request. All 16 season-promotion scenarios now run against both workers, including lost start acknowledgements and roster changes during Plex verification. The SQLite worker retains the verified pre-download byte count across waits and rejects diminished proof. |
| 12, 15-17, 29 | Isolated dispatcher | Movie and TV acquisitions, chapters, movie and TV reconciliation and metadata hydration share a rotating dispatcher. Two maintenance jobs require exclusive access. Startup rejects unconverted jobs, commands, orphans, foreign owners and generation mismatches. Exercised in operation-dispatcher.test.ts and process-kill tests. |
| 12-17, 23 | Converted dispatcher | The detached reader now serves both archived outcomes and live application operations. A manual retry preserves the original record. Fresh backfills inventory once and converted ones skip directly to their saved provider round. The same dispatcher owns seed-only registration, persists intent before add and observes from a checked layout after restart. See architecture-handoff, cross-seed and cross-seed-backfill integration tests. The second Cyprus rehearsal combined TV evidence, terminal history and a detached Activity read. It did not dispatch against live services. |
| 13, 16, 18-22 | Books and feeds | Per-format selection and queue receipts survive provider cooldowns. Feed jobs retain decisions for the same evidence and batch on retry. Targeted book and feed suites passed (213 and 287 tests respectively). |
| 13, 16, 24 | Maintenance | Exclusive leases protect movie and TV cleanup. Both resume after staging or unlinking with original proofs and unchanged seed bytes. Pressure intake and stewardship run without a configured client. 275 tests passed including boundaries and retirement. No live cleanup was triggered. |
| 12, 15-17, 31 | Whole-worker rehearsal | background-worker.test.ts exercises API enqueue, worker startup, the independent metrics timer and restart without creating a replay journal. indexer-search-execution.test.ts shows only the waiting format in Activity. The detached reader filters successful history in SQL. This is not the production switch. |
| 8-10, 20 | Metadata retrieval | RegistrationCache owns typed reads, writes, tracker identity and telemetry under a single transaction. A 429 pauses new background metadata fetches on that provider and origin, including across worker restarts. Cache hits, other providers and primary acquisition remain available. torrent-cache.test.ts and cross-seed.test.ts exercise rollback, stale leases and recovery. |
| 16-17, 38 | Live handoff | Cyprus is on the application worker. The seven-day comparison is pending. |

## Historical Reflow rehearsal

The two-database transition is complete. For the retained evidence, see the
[baseline](architecture-baseline.md). For current single-database checks,
use the [production handoff](#production-handoff-2026-12-15-pacific) above.

Record snapshot times separately. Compare differences between two snapshots, not lifetime totals: seconds per sample = change in complete_to_ready.sum / change in count. No new samples means unknown. Compare completed reuse decisions and actual seeding receipts, not candidates alone. Model USD is estimated; check missing and unpriced counts. Publication counts are not a success rate without acquisition denominators. Jobs can finish without a publication. Use the same acquisition cohort and account for work still in progress before judging outcomes.

## Release gates

- Before changing execution, record equal-window success counts and denominators, elapsed download-to-Plex times by media, model calls and costs, reuse yield, database sizes, and stuck or recovered jobs. Keep private data out of the repo.
- Run each flow with interruptions around external effects, duplicate delivery, stale leases and cancellation. Reconcile by stable identity before repeating an effect. Never use an experiment as a second writer.
- Test fresh install and restore a consistent copy of both Cyprus databases offline. Inventory queued, running and waiting work by operation; block on unmapped jobs. Check integrity, ownership counts and pending obligations before and after migration. Rehearse restoring the old build and both databases before any live switch.
- Ship through CD. Quiesce dispatch and drain leases before taking the final backup. Verify counts and resume exactly one scheduler. Stop on missing work or ownership discrepancies. After new external effects, reconcile them before restoring old state.
- Compare the same measurements after rollout and confirm actual completions for each workload before removing the old path.

## P0. Fix known incorrect behavior

These are demonstrated bugs. We shouldn't wait for the architectural work to fix them.

| # | Problem | Resolution |
|---|---|---|
| 1 | **Successful book imports can trigger replacement downloads** | A cross-seeding failure must never invalidate a successful import. |
| 2 | **TV progress becomes inconsistent after restart** | Stop carrying temporary waiting flags into subsequent acquisition decisions. |
| 3 | **Expired indexer URLs are handled inconsistently** | TV should refresh expired release information just as movies do. |
| 4 | **Docker Compose bypasses the torrent supervisor** | Make the supplied deployment configuration use the intended startup path. |

Each gets a regression test reproducing the original failure before the fix.

## P1. Establish the architectural foundations

These are the decisions I want subsequent work to build upon.

| # | Improvement | Resolution |
|---|---|---|
| 5 | **Aggressive compatibility cleanup** | Support fresh installations and migration from Cyprus. Remove obsolete compatibility paths rather than indefinitely accommodating historical versions. |
| 6 | **Real module boundaries** | Introduce private Bun workspace packages, explicit exports and an enforced dependency graph. |
| 7 | **Authoritative domain model** | Clearly distinguish items, requests, acquisitions, releases, transfers, files, versions and publications. Establish who owns each. |
| 8 | **Typed persistence contracts** | Make Kysely the default for database access. Use Zod for structured data. Promote frequently queried state into actual columns. |
| 9 | **Break apart `BooksRepo`** | Introduce focused repositories with explicit transaction boundaries. Stop using a book-oriented repository as the gateway to the entire application. |
| 10 | **Shared failure taxonomy** | Distinguish bad releases, connectivity problems, storage errors, unavailable providers, cancellation and internal failures. |
| 11 | **Shared scenario-testing infrastructure** | Make restart, cancellation, concurrent demand and partial-failure testing routine across every media type. |

## P2. Replace Reflow

This has moved considerably higher on the list following our experiments.

| # | Improvement | Resolution |
|---|---|---|
| 12 | **Production SQLite scheduler** | Scheduling, leases, cancellation, retries, deadlines, event wake-ups and bounded parallelism. |
| 13 | **Explicit persisted state machines** | Replace durable function replay with operations that know their current stage and how to advance. |
| 14 | **Atomic state transitions** | Commit domain changes, execution progress and relevant history in the same database transaction. |
| 15 | **Declarative job definitions** | Define each operation's handler, concurrency limits, resource requirements, retry policy and visibility together. |
| 16 | **Migrate all workloads** | Movies first, then TV, books, chapter analysis, cross-seeding and maintenance operations. |
| 17 | **Retire Reflow** | Migrate necessary history and active work, then remove the second database, bridge, patches, replay compatibility and recovery workarounds. |

**What we've established:** movie acquisition, TV season packs and parallel chapter analysis can all recover from crashes without general-purpose function replay.

**What remains unproven:** production-scale concurrency, conflicting external operations, and complete feature parity.

[Movie experiment](movie-execution-pilot.md) · [TV and chapter experiments](parallel-execution-pilot.md)

## P3. Make the media engine authoritative

| # | Improvement | Resolution |
|---|---|---|
| 18 | **Shared acquisition lifecycle** | One implementation of searching, selecting, attaching, downloading, inspecting, importing and publishing. |
| 19 | **Shared recovery decisions** | The engine decides whether to wait, retry, replace, retain or escalate. Media types supply relevant constraints. |
| 20 | **Shared release retrieval** | One implementation of URL refresh, metainfo caching, rate limiting, backoff and identity validation. |
| 21 | **Shared release matching** | Search, RSS, cross-seeding and backfill reuse identification and matching decisions wherever applicable. |
| 22 | **Independent post-import operations** | Cross-seeding, enrichment, chapter analysis and other secondary work have independent failure and retry boundaries. |
| 23 | **Unified transfer management** | Finish consolidating ownership, shared demand, stall detection, connectivity and recovery across media types. |
| 24 | **Unified retention and retirement** | Shared file ownership, seeding obligations and retirement mechanics, with media-specific retention policies. |

Acquisition and cross-seeding should share almost all of their underlying machinery. They should **not** have the same authority. A seed-only registration must never silently become a normal download.

## P4. Clean up the domain boundaries

| # | Improvement | Resolution |
|---|---|---|
| 25 | **Extract the video domain** | Move quality, codecs, HDR, probing, storage and common Plex behavior out of movies. |
| 26 | **Complete the media adapter abstraction** | [A two-track test adapter](adding-a-format.md) exercises shared acquisition, recovery, activation and disk pressure. Production registrations own job routing and storage. Format-specific inventory, demand persistence, reuse matching and retirement evidence still need explicit implementations. |
| 27 | **Break apart enormous acquisition functions** | Extract independently testable decisions about eligibility, coverage, reuse and publication. |
| 28 | **Eliminate circular dependencies** | Enforce one-directional dependencies through package structure and CI. |
| 29 | **Narrow `WorkerContext`** | Give operations only the dependencies they need instead of access to the entire application. |
| 30 | **Separate integrations from business logic** | Plex, Transmission, indexers and AI providers implement interfaces owned by the application, not the other way around. |

The resulting architecture should look approximately like this:

```text
                         Podible
                    Application assembly
                            │
            ┌───────────────┴───────────────┐
            │                               │
          Books                           Video
       ┌────┴────┐                    ┌─────┴─────┐
    Audio       Ebook              Movies         TV
       └────┬────┘                    └─────┬─────┘
            └───────────────┬───────────────┘
                            │
                       Media engine
             ┌──────────────┼──────────────┐
        Acquisition    Cross-seeding   Retention
             └──────────────┼──────────────┘
                            │
                  Shared infrastructure
             ┌──────────────┼──────────────┐
         Scheduler       Storage      Integrations
                            │
                         SQLite
```

One application. One deployment. One database. Multiple independently understandable packages.

## P5. Make the system understandable

| # | Improvement | Resolution |
|---|---|---|
| 31 | **Authoritative progress and status** | Library, Activity, notifications and live trackers consume the same interpretation of operation state. |
| 32 | **Explain individual outcomes** | Make it straightforward to understand why a release was selected, rejected, upgraded, replaced or retained. |
| 33 | **Bounded operational history** | Preserve meaningful decisions and failures without recording every observation, sleep and scheduling detail forever. |
| 34 | **Architectural documentation** | Maintain a concise map of responsibilities, invariants and representative implementations. |
| 35 | **Delete superseded implementations** | Remove duplicate helpers, transitional adapters, dead concepts and stale terminology as their replacements land. |

## P6. Production cutover and validation

| # | Improvement | Resolution |
|---|---|---|
| 36 | **Production baseline** | Capture acquisition success, latency, AI costs, cross-seeding yield, database growth and recovery behavior before changing the implementation. |
| 37 | **Migration rehearsal** | Exercise database migration, active work recovery, integrity checks and rollback against a copy of Cyprus's state. |
| 38 | **Controlled cutover** | Quiesce the old worker, migrate, verify and resume. A brief outage is preferable to maintaining two execution systems indefinitely. |
| 39 | **Production soak** | Verify all major workflows, investigate regressions and establish confidence before public release. |

Baseline measurement should begin at the start of the initiative, not at the end.

## Delivery sequence

Migrate each acquisition function as it is simplified, rather than porting and rewriting it twice.

| Milestone | Outcome |
|---|---|
| **1. Stabilize** | Fix the four known bugs, establish regression coverage and capture baselines. |
| **2. Foundations** | Workspace packages, domain contracts, Kysely, focused repositories and scheduler infrastructure. |
| **3. Movies** | First production-quality implementation of the new media engine and execution model. |
| **4. TV** | Extract shared video behavior, migrate season packs and prove shared transfer handling. |
| **5. Books** | Migrate acquisition, import, transcription and chapter analysis. Eliminate book-specific infrastructure duplication. |
| **6. Cross-seeding and lifecycle** | Consolidate discovery, matching, reuse, retention and retirement. |
| **7. Finish migration** | Remaining jobs, unified status, operational history, database migration and Reflow removal. |
| **8. Validate** | Production soak, cleanup, documentation and fresh independent architecture assessment. |

## Target report card

| Area | Starting assessment | Goal |
|---|:---:|:---:|
| Deployment architecture | B | A |
| Data integrity | A- | A |
| Durability | A | A |
| Domain modeling | A- | A |
| Code sharing | B | A- |
| Modularity | C+ | A- |
| Observability | A- | A |
| Maintainability | B- | A- |
| **Overall** | **B+** | **A-** |

These are subjective grades. The concrete acceptance criteria matter more:

- Zero direct dependencies from TV into movies.
- One implementation of each shared recovery policy.
- One authoritative database for application and execution state.
- No secondary operation can invalidate a successful acquisition.
- Interrupted workflows produce the same observable outcomes as uninterrupted ones.
- Adding a media type doesn't require modifying existing media implementations.
- Adding a background operation requires declaring its execution requirements in one place.
- No regression in acquisition success, cross-seeding safety, AI costs or publication latency.
