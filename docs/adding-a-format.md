# Adding a media format

Start with [the two-track album test](../test/integration/new-format.test.ts).
Run `bun test test/integration/new-format.test.ts`. Music is deliberately **not**
registered in the product. The test exercises the shared lifecycle before making the format
available to users or allowing any real torrent operations.

## Decide what can be replaced independently

In the example, the album is the work, each track is an **item**, and a single
release contains both tracks. The torrent is not the item. A better release
can replace a track without granting permission to stop the old torrent. If a
format must always be replaced as one unit, model one item with ordered files
instead. These are product decisions, not worker states.

## What to implement

| Supply | Reuse |
|---|---|
| Stable catalog IDs, requesters, intentional evictions and current versions | [Demand](../packages/engine/demand.ts) and [admission](../packages/engine/rules.ts) decide whether to acquire, replace or leave alone. Recheck the request and lease before writes. |
| Search, release ranking and allowed alternatives | [Acquisition](../packages/engine/acquisition.ts) sequences selection, registration, transfer, inspection, file claims and publication. Use child jobs only when parts need independent retries. |
| Validated schemas for the proposed registration, attached download and partial inspection | [Worker checkpoints](../src/worker/transfer-wait.ts) persist them. Save intent before adding, reconcile an uncertain add against the same client and identity, then bind the receipt. A refused reconciliation is not permission to try another torrent. |
| A client observation with the expected identity and location | [Completion](../src/worker/media-completion.ts) handles the subscription, wakeups and progress checks. Use [transfer controls](../src/media/transfer-controls.ts) for mutations. A shared transfer is not a private one. |
| File inspection, track coverage and proof the replacement is accessible | [File claims](../packages/engine/rules.ts) reject duplicate or unknown assignments. The adapter must also check required coverage. [Activation](../packages/engine/activation.ts) verifies before promoting. Keep the old version until then. |
| Optional removal audit and guarded commit | [Storage pressure](../packages/engine/retention.ts) ranks complete plans together per device, checks unfinished work and rechecks capacity. A format without safe removal evidence can wait for space without offering anything for deletion. |

The fixture supplies typed independent work to [startup](../src/db/job-store.ts).
It deliberately reopens once without the registration and checks that the worker
refuses unknown work. Each admission uses the same [claim checks](../src/db/operations.ts)
as the sampling and copy queues. These are private background operations, not
user jobs: a real request still needs the job policy and UI below.

The test imports the original and then upgrades it. It loses the acknowledgement
after a simulated add, wakes on completion, and interrupts inspection after one
track. It expects one search, one add and two track inspections per release.
A [copy dispatch](../src/media/selected-copies.ts) failure must leave the upgrade
published and neither copy queued. Retrying creates exactly two checks. Finally
[retirement](../packages/engine/retirement.ts) checks shared demand, ownership,
unknown and regressing observations, and separate seed clocks for the two releases.
The client, media, publication and removal are simulated. This is not an
end-to-end test of a music provider, a player or filesystem cleanup.

## Before enabling a real format

1. Implement request, catalog, version and file persistence, including creator
   and edition identity, withdrawal, upgrade policy and history. Register job
   policy in [job types](../src/job-types.ts) and [resource locks](../src/worker/locks.ts).
2. Add the storage identity and job family to [formats](../src/media/formats.ts).
   Append to the existing feed order. Share a family only when its storage and
   job semantics match. Register handlers in [media adapters](../src/worker/media-adapters.ts).
   Do not add a format switch to the engine or the operation dispatcher.
3. Wire indexer categories, release matching, requests, progress and publication.
   For music, prove disc and track coverage and verify the exact published files,
   not just an album title. Test an incomplete upgrade against an existing copy.
4. Before enabling reuse, supply [inventory](../src/media/file-inventory.ts),
   [retained-work matching](../src/media/reuse-matching.ts), selected-copy
   evidence and ownership checks. Storage routing does **not** prove file
   identity. Exercise a shared pack and a seed-only registration.
5. Before enabling retirement or eviction, prove every binding, request,
   seed minimum and reclaimable file across the entire removal set. Register
   a [pressure source](../src/media/library-pressure.ts) only after testing
   changed ownership and a recovered disk immediately before commit.
