# One media manager

Keep one service, one application database and a durable worker. Move behavior
in small, reversible slices, not by replacing the working flows with a generic
workflow. A new format should supply identity, coverage, quality, import and
publication rules, not a download monitor or a second torrent lifecycle.

## Ownership

| Fact | Authority | Does not imply |
| --- | --- | --- |
| Someone wants a work or part of it | Request and retention state | A particular release is acceptable |
| A release plausibly refers to a work | Versioned identity evidence | Buy, upgrade, or seed it |
| A candidate covers the request | Format policy, edition or episode mapping | The files are present |
| A transfer made progress | Torrent client observations | We own it or may pause it |
| A file is available for reuse | File inventory and current ownership | A matching title proves a byte match |
| A version is playable | Publication adapter and version receipt | Its predecessor is safe to delete |

Core logic takes typed facts and returns decisions. Format modules supply
evidence and policy. Workers own durable sequencing and inject storage and
external clients. Keep application writes and their enqueue commands in one
SQLite transaction. Use stable operation IDs and reconcile after external
effects; a completed step alone cannot prove that the effect still exists.

## Sequence and exit tests

First increment: [feed identity handoff](indexer-feeds.md#shared-identity-before-dispatch).
This shares work inside one intake batch, not a permanent cache across searches.
Next gate: measure model calls per 1,000 releases and compare historical
acquisitions and successful registrations against replay before widening scope.

1. **Identify once per feed batch.** Start with movies, audiobooks and ebooks.
   Retain the existing acquisition batches. Give reuse the validated results
   before acquisition waits on a busy target. Match only uncovered or changed
   targets. Keep positives and negatives specific to the evidence, format and
   matcher version. Never treat failure as a negative. Prove replay after a lost
   checkpoint, reuse-only coverage, invalidation and idempotent dispatch.
   Compare calls, tokens and recall against recorded picks and registrations
   before extending to other sources. For TV share series identity only after
   testing aliases, remakes, specials and conflicting season numbering.
2. **Unify torrent metadata and transfer ownership.** Move bounded fetch,
   timeout, retry classification, redirect and cache validation into one client.
   Exercise the same fixtures across books, screen acquisition and reuse.
   Build on the shared download observer. Prove that a shared pack cannot
   be paused by one request, an explicit performance is not silently replaced
   and a seed-only registration cannot download repair pieces.
3. **Make replay compatibility a tested boundary.** Confine Reflow storage
   details to the journal adapter. Freeze previous-version fixtures at external
   effect boundaries (add accepted, receipt missing; publication staged,
   promotion pending). Upgrade and resume with exactly one visible effect,
   no stranded job and the previous playable version intact. Do this before
   changing acquisition step order or removing legacy handlers.
4. **Converge acquisition and publication.** Extract one phase at a time:
   admission, candidate evaluation, transfer attachment, file claiming, then
   stage/check/promote. Keep book editions, TV coverage and Plex verification
   explicit. Test initial, upgrade, repair and reuse against the same inventory.
   A failed upgrade must leave the old version playable and seeding.
5. **Narrow persistence and enforce dependency direction.** As each slice moves,
   replace broad repository parameters with transaction-scoped capabilities.
   Introduce import checks on new core modules first, then shrink the existing
   exceptions. No second database or distributed transaction. Verify atomic
   request/enqueue and receipt/dispatch rollback with injected write failures.

## Rollout

Ship through normal CD. Version new job payloads; preserve old step names and
results for queued, sleeping and retryable jobs. Stop emitting a new payload
before retiring its reader. Never roll a worker back across unreadable queued
payloads. Track duplicate effects, missed matches, stalled jobs and time to
playability separately from model cost. A lower call count alone is not success.
