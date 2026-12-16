# How Podible runs a request

A request says what someone wants. An acquisition tries to deliver it. A
successful job means that step finished, **not** that new media is available.
A release might already be present, the search may have found nothing better,
or publication may still need verification.

For a worked example of adding another format without another worker, see
[Adding a media format](adding-a-format.md).

## Reading progress

[The job outcome module](../src/job-outcome.ts) translates legacy errors and new operation codes into application-owned explanations. A future wake with a failure is an automatic retry, not a stopped download. A failed search has no automatic wake, even when its last error was a provider cooldown. A successful job is not a publication receipt: the movie version or episode coverage still determines availability.

## Who decides what?

| Question | Start here | Rule |
|---|---|---|
| What do we want? | [Item identity](../packages/engine/item.ts), [adapters](../src/worker/media-adapters.ts) | Keep a book format, movie copy and TV episode distinct. A shared pack does not merge the requests for its episodes. |
| Who wants it and why? | [Item demand](../packages/engine/demand.ts), [admission](../packages/engine/rules.ts) | A claim describes a person or library entry, not a file. Multiple people can want the same item. Deliberate eviction stops acquisition without erasing claims. |
| Which release did we get? | [Book releases](../src/library/book-releases.ts), [release inbox](../src/media/release-inbox.ts) | Inbox rows are offers. Book release rows track a chosen source through download and import. A downloaded source without an asset is still recoverable work. |
| Is this a candidate? | [Release inbox](../src/media/release-inbox.ts), [selection](../src/media/release-selection.ts) | A provider listing is evidence, not permission to download. Refreshing an expired URL must preserve identity. |
| What can we do next? | [Acquisition](../packages/engine/acquisition.ts), [admission and activation](../packages/engine/activation.ts) | The engine orders work. Media code supplies policy, inspection and evidence of coverage. |
| Who controls the torrent? | [Transfer manager](../src/media/transfer-manager.ts), [reuse](../src/media/cross-seed.ts) | A transfer can serve several items. Observing one does not confer authority to pause it or download repair pieces. |
| What can we keep or remove? | [Retirement admission](../src/media/torrent-retirement-admission.ts), [maintenance](../src/worker/maintenance-operation.ts) | A replacement version is not permission to remove files. Recheck ownership, other users and seeding obligations independently. |
| What if another tracker can use it? | [Selected-copy dispatch](../src/media/reuse-dispatch.ts) | Queue reuse independently. Retry that operation, not the successful import. |

## Why is this still on disk?

Start with [the retention decision](retention.md#how-the-library-makes-space).
A request can survive eviction. An evicted movie should not automatically be
downloaded again. A superseded copy might still back a torrent, and removing
a torrent record does not reclaim its bytes. The worker compares complete
removal plans, not names, file sizes or counts of registrations.

## Follow one movie upgrade

1. The request transaction records a job. The [job binding](../src/db/operation-jobs.ts) links it to an operation by kind, job ID and generation. Retrying a failed native operation reuses its checkpoint. Retrying a cancelled or archived job starts a new generation.
2. [Job policy](../src/job-types.ts) specifies the initial stage, resource and retry rules. [Admission](../src/worker/operation-admission.ts) checks competing work. [Dispatch](../src/worker/operation-dispatcher.ts) hands a lease to the [movie handler](../src/worker/movie-operation.ts).
3. [Movie acquisition](../src/movies/acquisition.ts) coordinates the stages. [Transfer](../src/movies/acquisition-transfer.ts) persists the intended registration before contacting the torrent client. A crash after client acceptance can leave the receipt missing. Reconcile the same registration rather than picking a different release. A provider or transfer wait releases the worker slot.
4. Inspect the completed files against the saved selection. Keep the existing version until the replacement passes the publication checks. Verify the exact Plex file, not just a successful scan request. Test recovery across releases with [movie upgrade acceptance](../test/integration/movie-upgrade-acceptance.test.ts).

## Storage ownership

The repository wires [identity](../src/db/identity-store.ts), [book metadata](../src/library/book-catalog.ts) and [book editions and assets](../src/library/book-assets.ts) to the same SQLite connection. Do not open another connection inside a store. Worker-scoped handles keep checking the current lease even if a caller holds a store across an await.

## Failure boundaries

[OperationStore](../src/db/operations.ts) persists deadlines, leases and progress.
A transition can include synchronous domain writes in the same SQLite transaction.
A network call or file move cannot join that transaction. Save intent before it
and check the outside result after a restart. A scoped repository checks ownership
on writes; it does not automatically make earlier writes atomic with final success.
[Job execution](../src/worker/job-operation.ts) checks the link, generation and lease
again before advancing. Cancellation invalidates authority immediately. On
detecting lease loss, the worker signals cooperative I/O and holds the local
resource until the callback exits. A request that reached the other service
may still have taken effect.

[Startup](../src/db.ts) opens one application database. A fresh
database gets its worker marker with its schema. A missing marker, jobs
without a verified handoff, unrecognized commands and unsupported stages stop
startup rather than silently losing work. The [application worker](../src/worker/operation-runtime.ts)
runs jobs. [Terminal history](../src/db/terminal-history.ts) supplies old
outcomes without replay. See [staging and rollback](architecture-plan.md#production-handoff-2026-12-15-pacific).

## Who can remove a book?

A user can withdraw their own request. The library keeps the title even when
the last request is withdrawn. Global removal requires an administrator.
The catalog transaction checks activity and cancels work linked through the
book or its releases before cascading the deletion. A running operation blocks
removal. View cleanup is enqueued atomically; the torrent records and bytes
are not deleted. Test requests have a separate ownership and seed-time check.

The [plan](architecture-plan.md) tracks what is still split, including matching,
status interpretation and the broad application repository. The package diagram
there is the destination, not a claim that all imports already follow it.
