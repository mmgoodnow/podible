# One Podible for books, movies and TV

**A fix for a stalled download should work for everything Podible downloads.**
Today, finding a bug in movies can mean looking for the same bug in books,
TV and cross-seeding, then fixing each one separately.

For example, a tracker warning used to make Podible give up on an audiobook
even if it could still finish. A TV download that made some early progress
could then sit idle for nearly a day. Both were trying to answer the same
question: *is this download stuck?* They now use the same progress and
connectivity checks.

What happens **next** can legitimately differ. If you requested a particular
narrator, Podible shouldn't silently substitute another recording. If you
cancel one episode, it shouldn't stop a season download other people need.

That's the design rule for this project: **share the behavior unless there's
a reason the user would want it to differ.**

## What changes, in order

We'll improve the running app one behavior at a time. No rewrite, new service
to run or library migration.

### 1. Recognize a release once · In progress

Podible used to ask what a release was twice: once to decide whether to
download it, and again to see whether it could seed files we already have
on another tracker. That's cross-seeding. We can share the answer without
confusing "same movie" with "same files."

Movies, audiobooks and ebooks now share that answer within each feed batch.
In a simulated catalog, we got the same 250 matches with 40% fewer comparisons.
We haven't measured production savings yet.

#### A short walk through the code

Suppose you have *Dune* (2021) in 1080p and a tracker lists a 4K release.
Podible first needs to distinguish it from *Dune* (1984). Then it has two
different questions: would the 4K copy be an upgrade, and can we seed it
using files we already have? The answer could be yes to the first and no
to the second.

Start in [the movie feed](../src/movies/feed.ts). It calls
[`matchFeedTargets`](../src/worker/feed-matching.ts) with `filmIdentity`,
which tells the shared code which details distinguish films, like year and
catalog ID. [The book feed](../src/worker/book-feeds.ts) calls the same
function with `bookIdentity`, which uses details like author and language.

The shared function saves which releases matched each title and queues
[the cross-seeding check](../src/media/cross-seed-feed.ts) before the
download decision. Here are two lines from the
[shared matching code](../src/media/feed-identity.ts) that the check uses:

```ts
if (!pending.length) return known;
const fresh = await match(pending);
```

`pending` means titles we still need to identify, not pending downloads.
If the list is empty, return what we already know without another AI call.
Otherwise, ask only about the remaining titles. That's important for a
movie you kept but no longer want to upgrade: the download side might
never have checked it, but it can still be a cross-seeding opportunity.

**How we'll know:** Compare AI calls and cost per 1,000 releases, then replay
past releases to check that we still find the downloads and cross-seeds we
previously found. Before including TV, test shows with multiple names, remakes
and conflicting season numbers. Identifying the show doesn't identify the episode.

### 2. Handle download problems consistently · Next

Podible waits up to 30 seconds for an indexer to send the torrent details
for a movie. For a book, it can wait indefinitely. Give every format the
same rules for how long to wait and when to retry.

**See the difference:** Compare `fetchMetainfoResponse` in
[movies](../src/movies/offers.ts) with `fetchTorrentBytes` in
[books](../src/library/torrent-cache.ts). Both fetch a small file describing
the torrent. Only the movie function sets a timer and limits the response size.

**How we'll know:** Simulate the same outage for every format. Podible should
wait for connectivity to return, keep shared downloads running and never
download missing pieces for a torrent it was only supposed to seed.

### 3. Make updates safe during a download · Planned

Suppose the torrent client accepts a download and Podible restarts before
it records the answer. Podible should check what actually happened before
trying again. We'll test this before changing the order of the download steps.

**Where to look:** Reflow is the library that remembers how far a job got.
In [`JournalCommands`](../src/worker/job-journal.ts), Podible edits Reflow's
records directly to retry or cancel jobs. That makes a change to how Reflow
stores progress a potential breaking change for Podible.

**How we'll know:** Interrupt the old version at that exact moment, start the
new version and see one download that finishes without manual intervention.
Repeat while a replacement is being added to Plex.

### 4. Make upgrades as dependable as first downloads · Planned

First downloads, upgrades and repairs should use the same checks for which
files arrived and when they're ready to use. Books still need the right
edition, TV needs the right episodes and Plex needs to see the right files.

**Where to look:** In [TV publishing](../src/tv/publication.ts), follow
`stagePublication`, `library.verify` and `promote`. In plain English: prepare
the replacement, check that Plex sees it, then make it the active copy.
That's the sequence we want to share. What counts as a successful check
still depends on the format.

**How we'll know:** Force a replacement to fail its final check. The old copy
should still play and seed. A successful replacement still has to respect the
old torrent's seeding commitments.

### 5. Keep the fix in one place · Throughout the project

Add automated checks that catch a format bypassing the shared rules. Give
each part of Podible access only to the data it needs to change.

**Where to look:** [`BooksRepo`](../src/repo.ts) started as the place to
read and write book data. It now also handles movies, TV and torrents.
Renaming it wouldn't change what it can do. A feed matcher should be able
to look up titles without also getting the power to change the library.

**How we'll know:** The next time we change what counts as a stall, we change
one rule and test it across every format. If we added music, we'd need to
teach Podible about albums and tracks, not how to download a torrent again.

## How we'll judge the project

Track missed matches, duplicate downloads, stuck requests and the time from
download completion to playback alongside AI spending. Lower costs don't count
as a win if Podible misses more requests or takes longer to make them playable.

<details>
<summary>Engineering reference: ownership, compatibility and rollout</summary>

### Ownership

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

### Implementation and exit tests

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

### Rollout

Ship through normal CD. Version new job payloads; preserve old step names and
results for queued, sleeping and retryable jobs. Stop emitting a new payload
before retiring its reader. Never roll a worker back across unreadable queued
payloads. Track duplicate effects, missed matches, stalled jobs and time to
playability separately from model cost. A lower call count alone is not success.

</details>
