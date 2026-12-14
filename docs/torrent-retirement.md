# Automatic Torrent Record Retirement

The continuous stewardship worker can retire a repeatedly unregistered **orphan
record**, a superseded single-episode TV record, or an explicitly marked
test request's own completed download from Podible's private
Transmission daemon. Record removal never deletes seed files,
canonical content, bindings or other clients' records. There
is no cross-seed action and no direct HTTP removal mutation.

## Operator Test Requests

Use `requestTestItem(repo, adminUserId, item)` from `src/test-request.ts`
with one of `{kind: "book", openLibraryKey}`, `{kind: "movie", tmdbId}`, or
`{kind: "tv", tmdbId, season}`. There is no flag on public requests or way
to retroactively tag an existing title. These are real acquisitions, not
mock downloads. Check `repo.testRequests.pending()` for the request and phase.

The initial request transaction records the owner, request, item and high-water
mark for existing torrent registrations. A new explicit request for the same
item cancels cleanup. A TV catalog refresh does not. The stewardship worker
waits at least 30 days, then requires **every** bound registration to be new,
private, fully complete and at or above 30 days of actual Transmission seed
time. A stalled or shared transfer, unknown counters, changed demand or active
work defers cleanup. A test with no downloads and no release or version can
expire without removing any torrent.

Withdrawal removes the test book from the catalog (including its dependent
release and job rows, as with ordinary book removal) or deselects the test movie
or episodes, withdraws the screen request and records absent intent. It queues
normal view reconciliation. Subsequent maintenance passes retire the frozen
list of exact Transmission records through the same durable removal mechanism,
rechecking time, ownership and consumers. This is not disk reclamation:
underlying files, independent cross-seed registrations and non-test items are
not deleted. Never infer a removable record from a title, label or elapsed time.

## Admission And Scope

`createOrphanRetirementFence(repo, {globalMaintenanceHeld})` is the concrete default
fence, not a caller-supplied eligibility boolean. Read-only `inspect` does not
require a held global lane; `claim` and `assert` do. The dispatcher must give
`torrent_stewardship_collect` the existing global `*` resource lane. The retirement
hook is invoked **outside** the completed collection step, then each
`retirement:execute` callback acquires its own global lane through Reflow. Checking
`activeLocks` between steps would incorrectly disable the hook.

Parent producer integration must remain installed:

- Before async daemon use, acquire `admitTorrentUse(repo, {clientId, infoHash},
  operationId)`. The parent `withTorrentUse` / `withDatabaseTorrentUse` wrappers
  hold this durable token across `ensureAdded` and binding commit. Success-only
  `finishTorrentUse` releases it; ambiguous failures retain it for reconciliation.
- Book reserve, attach and orphan reclaim, and movie/TV bindDownload call
  `assertTorrentBindingWritable` or the raw DB guard
  `assertTorrentDatabaseWritable(db, ref)` in their binding-write transaction.
  `assertTorrentAdmitted(db, clientId, hash)` is the equivalent scalar helper.
- Settings mutation calls `assertNoPendingTorrentRetirements(repo)` inside its
  write transaction. Relevant private-engine identity mutations must honor the
  same claim boundary. These guards perform no network I/O.

The producer wrappers allocate a unique durable admission for **each invocation**,
even when concurrent calls or retries have the same logical operation label.
One success releases only its own admission, never another live call's token.
Failed or ambiguous invocations retain their admission across successful retries;
a later success alone does not prove that an earlier call has stopped or settled.
This deliberately blocks orphan retirement until residual ambiguous admissions
are explicitly reconciled. There is no automatic residual-token cleanup, TTL,
or inference of safety from a matching operation label in this slice.

An orphan has no current book, attached release, or release referencing its hash;
or, for screen media, no movie/TV acquisition-download binding. Asset-file source,
identity or content paths below the seed directory also block eligibility. The
targeted consumer reader also checks related pending publications and explicit
version source references. `readConsumerCount(db, binding)` is bridged by
`BooksRepo.readTorrentRetirementConsumers(binding)`; it performs parameterized
COUNT/EXISTS/path-prefix queries, not full admin-table scans. More than 2,000
unrelated rows does not block an orphan. Unavailable schema/projection or an
overflow of the bounded relevant-job list still blocks; truncation never means
absence. Participating async producers
are counted from durable use tokens. The global lane excludes worker acquisition,
publication, import and maintenance callbacks throughout execution.

## Orphan Evidence

Retirement requires all of the following, freshly rechecked before dispatch:

- Exact private client identity, stable hash, expected numeric daemon record ID,
  media label, exact download directory and canonical ownership markers.
- Full completion: non-checking stopped/seed-queued/seeding state, zero wanted
  bytes remaining, `sizeWhenDone == totalSize == haveValid`, `haveUnchecked == 0`,
  and no local-storage error. A partial wanted-file download is not complete.
- Known, nonnegative **actual daemon `secondsSeeding`** with no regression in the
  evidence or before removal. There is no minimum seed duration for this narrowly
  confirmed-unregistered orphan record-only action: the counter can remain frozen
  at zero while every tracker refuses the torrent. Missing or invalid counters
  still block; torrent age and inferred elapsed time are not substitutes.
- Three durable qualified observations, each with every current tracker,
  including backup trackers, explicitly reporting unregistration. Every tracker's
  own announce timestamp must advance by at least 15 minutes between samples.
  Recollecting cached results, advancing only one tracker, timeouts, generic HTTP
  errors, missing metadata and mixed success cannot qualify. The final tracker
  set must match the certificate, and current timestamps cannot regress.
- Complete zero-domain-consumer proof, zero producer admissions, no competing
  retirement, and unchanged configuration/binding revisions under the global lane.

The existing primary-only stewardship streak is never removal authority.
The 30-day seed protection for live/unknown tracker obligations and seed-file
eviction is unchanged. This exception only removes a confirmed-unregistered orphan
daemon record; it never authorizes deleting seed data or canonical media.
Separate bounded all-tracker certificates are persisted atomically with the
collector's observations. Only opaque digests and typed timing/count facts are
stored; no tracker URL, passkey, raw tracker response, daemon password, session
token, metainfo, or seed filesystem path is exposed by the retirement API.

## Superseded TV Episodes

The same worker reads existing `tv-pack-retirement:nomination:v1:` publication
receipts directly. No migration, backfill, or separate job is needed. A durable
key/member cursor visits one nominated single per maintenance slot, independently
of the collector's books or screen page. A receipt is historical provenance,
not permission to remove. Each single must have at least 30 days of actual
Transmission `secondsSeeding`, with no regression from known evidence. Tracker
warnings and unregistration never waive this minimum.

The worker proves that the pack is still selected for the entire exact season
roster, with no pending publication, and that Plex currently reports every
matching episode at its exact selected path. It checks both owned registrations
against the receipt, every current daemon member against the saved manifest,
verified bytes against the entire torrent, and the sealed layout, file identities,
finalized canonical objects and selected view links on disk. Podible's seed-only
protection leaves all files unwanted; that flag alone is not completion evidence.
Missing, changed or legacy layouts without canonical proof fail closed. Only
the displaced acquisition link and version provenance may remain: active use,
another consumer or a conflicting layout blocks dispatch. The check never scans
Plex or modifies files, selections, or bindings.

## Transactions And Replay

`app_state` holds per-client/hash admission state: `useRevision`, admitted users,
claim generation, unresolved claim, and a retired tombstone. Claim/index and the
`planned` retirement intent commit in one synchronous application transaction.
No daemon request runs under a SQLite writer. Claims never expire on a timer.

The state machine is `planned -> dispatching -> uncertain | retired`. A safe
pre-dispatch cancellation or daemon-session change may produce `aborted` instead.
`dispatching` is persisted **before** a removal may enter the network. From then
on a lost acknowledgment, crash or cancellation cannot open admission. A retry
first reads the exact record: confirmed absence completes retirement without
another remove; the same unchanged record may be retried under the original
claim. A changed daemon identity/session or replacement numeric record is not a
broader replay target. Cancellation after dispatch permits read-only completion
reconciliation but does not issue another remove.

A `planned` intent may be aborted after session change only after proving its
original binding, identity and owned fence are unchanged. No remove had been
dispatched, so clearing that claim is safe. Session change alone never clears
`dispatching`/`uncertain` claims.

Transport performs a single `torrent-remove` with the pinned numeric ID and
`delete-local-data:false`. The captured daemon session token is sent directly;
HTTP 409 is **not** automatically renegotiated/retried for removal. Read-only
handshakes may renegotiate. This uses the official
[Transmission RPC session and removal contract](https://github.com/transmission/transmission/blob/4.0.6/docs/rpc-spec.md).

For packs, confirmation of exact hash absence on the same private identity can
settle a dispatched intent after a daemon restart, without issuing another
remove or rechecking the old pack. A present record on a new session is never
replayed, even if its numeric ID matches. Up to two unresolved pack claims share
the existing total budget of five.

Confirmed retirement preserves a permanent per-hash tombstone: existing missing
record detection cannot silently admit/re-add the retired hash. This slice does
not implement tombstone clearing or broad retirement of linked media. Intent,
binding and observation history remain available for inspection.

## API And Verification

Admin-only typed tRPC / JSON-RPC methods are `torrentRetirement.preview({source?,
offset?,limit?})` and `torrentRetirement.get({operationId})`. Preview is read-only,
uses the default concrete non-owning fence, and reports private-engine
configuration, all-tracker evidence qualification, eligibility and blockers.
The RPC factory explicitly installs this fence without requiring a held worker
lock; preview neither claims admission nor contacts or mutates the daemon.
Get returns only the sanitized intent phase, timestamps and record-only outcome.
Read-only preview still describes orphan qualification; live pack qualification
is maintenance-only. Pack intents use the same existing pending/completed status.
The automatic worker examines the collected batch, reconciles at most five
outstanding intents, and starts at most two new retirements per batch.

Focused tests exercise the concrete default fence, real producer wrapper,
transaction rollback, full-completion/seed/tracker gates, durable intent before
I/O, lost acknowledgment reconciliation, cancellation and restart fences,
read-only API behavior, protocol session/ID pinning, and the real default
dispatcher/Reflow hook. All daemon commands in tests use fixtures; no production
access, deployment, or live torrent controls are part of implementation testing.
