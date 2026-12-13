# One media engine for books, movies and TV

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

## What the engine manages

Imagine three people request the same episode. Podible should remember three
requests, manage one library item and perhaps download a season pack that
also fills nine other items. Cancelling one request changes who wants the
episode. It doesn't tell us whether we can stop the download.

| Concept | What it means | Example |
| --- | --- | --- |
| Work | What someone looks up | A series, movie or book |
| Item | What we can fulfill independently | An episode, a movie, the ebook or the audiobook |
| Request | Who wants which items | One person's request for season two |
| Release | What an indexer offers | A season pack |
| Transfer | One torrent on one client | The pack downloading in Transmission |
| Version | A particular copy of an item | The 1080p copy of episode three |
| File | Bytes we manage | An MKV in the library, also used for seeding |

An item can outlive all its requests. An upgrade changes its version, not its
identity. A version can require several files. A single file may serve several
torrents. Cross-seeding is another use of those files, not a separate library.

## Who decides what?

This is the design we're moving toward. So far, movies and books share feed
matching, and all formats share torrent retrieval, registration, observation
and routine transfer controls. The full request-to-library process still runs separately
for books, movies and TV.

**Media types answer questions. The engine acts on the answers.** For a
season pack, TV describes which episodes it covers and maps files to episodes.
The engine decides whether to start or join a transfer, which files to keep
and when to make a replacement active. A Plex adapter knows how to check
that Plex sees the new paths. TV shouldn't need to know how to call Transmission,
and the engine shouldn't need to understand episode numbering.

| Question for a media type | Answer the engine needs |
| --- | --- |
| What was requested? | Work and item references, including constraints such as a narrator |
| How do we find it? | Search terms, identifiers and plausible matches |
| Is this release useful? | Expected coverage, quality and reasons to prefer or reject it |
| What actually arrived? | File-to-item mappings and measured quality |
| How should it appear? | A proposed layout and the checks needed before activation |

A rule or an AI model can supply an answer. Neither gets permission to start
a download, move a file or delete a copy. The engine checks current requests,
ownership and policy before acting.

**How to read the code:** [LibraryItemRef](../src/media/library-item.ts)
identifies an item by format and a stable local ID. An ebook and an audiobook
can share a book ID without being the same item. Existing database names and
saved jobs stay readable. In particular, a TV series ID isn't an episode ID;
we can't get this model by renaming every old field.

## How we get there

Give each operation one owner, move callers over and prohibit the old path.
We'll keep one app and one library, without asking anyone to reimport files.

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
[`matchFeedItems`](../src/worker/feed-matching.ts) with `filmIdentity`,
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

### 2. Give transfers one owner · Implemented for normal workflows

**Moved:** Registration is the moment Podible asks the torrent client to
add a release. Books, movies, TV, cross-seeding and the book migration tool
now call [the transfer manager](../src/media/transfer-manager.ts). Its
`registerTransfer` checks that the torrent sent and the one returned match
the intended identity. Cross-seeding explicitly asks for seed-only mode.

**What changed beyond sharing a function:** Suppose two requests pick the
same season pack at once. Both may have already chosen different folders.
`registerLibraryDownload` lets only one register at a time, checks again
which folder owns the torrent, prepares storage and records the transfer
and release choice together. Both movies and TV use this sequence. TV
decides whether a pack can use existing episodes; the manager refuses to
start a full download if reuse was required but couldn't be arranged.

Books already reserve a folder before adding the torrent. Each overlapping
request must keep its own protection against deletion. The
[registration tests](../test/integration/transfer-manager.test.ts) and
[book ownership tests](../test/unit/torrent-producer-admission.test.ts)
show why those two paths aren't identical.

**Who can stop a download?** Imagine a season pack stalls. A second request
has joined since the first one started. Even if the first request switches to
a different release, [the transfer controls](../src/media/transfer-controls.ts)
keep the original pack running. They check who needs it before and after
asking the client for its current state. New registrations wait until that
decision finishes. A recheck needs the same protection because it stops the
torrent, too. [The TV test](../test/integration/tv-acquisition.test.ts)
adds that second request after the pack starts downloading.

**What can be removed?** If a tracker copy fails a piece check, setup and
scheduled monitoring now follow the same steps: prove exclusive ownership,
pause, check the files and seed-only protection again, remove only the client
entry and confirm it's gone. This isn't permission to retire a completed
download. [Retirement](../src/media/torrent-retirement.ts) still requires
separate evidence about file use and seeding commitments. The automated
boundary test also keeps offline migration, repair and file sealing separate
from ordinary requests.

**What if an indexer hangs?** [One client](../src/media/metainfo-client.ts)
limits the small file describing a torrent to 30 seconds and 8 MiB for books,
movies, TV and cross-seeding. It classifies HTTP failures and reads the
provider's retry delay. The webhook path still refuses redirects. These
limits don't apply to the media download itself.

**Next:** Test upgrades across worker versions before we change the order
of the steps below. The transfer changes keep existing saved step names.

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

### 4. Move the acquisition lifecycle into the engine · Planned

Replace separate book, movie and TV workflows one decision at a time. Start
with deciding if an item needs work, then selecting a release, attaching a
transfer, claiming files and publishing. Run old and new decisions side by
side on recorded examples, but let only one path take real actions.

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

### 5. Share one file inventory and keep the boundaries · Throughout the project

Imports, upgrades, cross-seeding and retirement must consult the same file
inventory. Replacing an episode in Plex doesn't mean its old file is free
to delete. Only retire it after checking all uses and seeding commitments.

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
   before acquisition waits on a busy item. Match only uncovered or changed
   items. Keep positives and negatives specific to the evidence, format and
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
