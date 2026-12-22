# One media engine for books, movies and TV

**A fix for a stalled download should work for everything Podible downloads.**
The aim is to fix it once, without teaching the torrent client what a
narrator is or teaching the book importer how to publish a TV season.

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

The episode badges and cleanup checks both use `lifecycle_seed_files`.
A torrent can already use a file that isn't in the catalog yet. Podible
records that file's ID, but doesn't claim it covers an episode until an
import connects that exact file to the episode. A matching name isn't enough.

## Ownership map

| Identity | Authority | Constraint |
| --- | --- | --- |
| Item and request | Format repositories, with shared identity in `packages/engine/item.ts` | Request ownership is not ownership of a transfer. |
| Acquisition | `packages/engine/acquisition.ts` and format adapters | One attempt may cover multiple items. TV intake excludes transient progress. |
| Release | `src/media/release-offer.ts` and `feed-offers.ts` | A rotated URL is not a new release. A different content identity is. |
| Transfer | `src/media/transfer-manager.ts` and `transfer-controls.ts` | Client plus native ID and checked location. Recheck demand before changing it. |
| File | `src/media/file-inventory.ts` | Claims are made independently of a displayed path; a seed-only claim cannot authorize repair. |
| Version and publication | Format repositories and `src/media/publication.ts` | Stage, verify external paths, then promote. Retain the old version on failure. |
| Follow-up | `src/media/reuse-dispatch.ts` and `src/db/operations.ts` | Reuse enqueue and the dispatch completion commit together. A later import may reopen dispatch; copy receipts still deduplicate. |

The dependency-free `@podible/engine` owns item identity, the order of acquisition stages, candidate admission, file claims and the final verification gate. Adapters still perform I/O, decide what counts as an improvement and checkpoint long-running work through Reflow. The engine is not a replacement scheduler.

Quality comparison and language normalization live in `@podible/policy`. Only `@podible/video` knows the video-specific quality and probe rules. None of these workspaces import the application. See the [architecture plan](architecture-plan.md) for what remains to migrate.

## Who decides what?

The shared engine owns decisions and side effects that need the same rules.
The workers still tell different stories: books can arrive in ordered parts,
TV can fill several episodes at once, and a movie can have a separate 4K
copy. Keeping those workflows readable also means an update doesn't have
to throw away a job that's halfway through.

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

**How to read the code:** [LibraryItemRef](../packages/engine/item.ts)
identifies an item by format and a stable local ID. An ebook and an audiobook
can share a book ID without being the same item. Existing database names and
saved jobs stay readable. In particular, a TV series ID isn't an episode ID;
we can't get this model by renaming every old field.

## Where to follow a request

Start with [formats](../src/media/formats.ts). It connects each format to
the job names saved in the database. [Worker bindings](../src/worker/bindings/)
connect those names to code. For example, a TV release goes to `tv_feed_match`;
if the show needs it, `tv_acquire` handles the acquisition.

The [acquisition engine](../packages/engine/acquisition.ts) runs the same
sequence for new downloads:

```text
select a release -> attach the transfer -> wait for completion
    -> inspect the source -> claim a version -> publish
```

The [binding](../src/worker/bindings/acquisition.ts) separates the command
that submits a download from the data used to rank releases. Only the
[shared worker](../src/worker/acquisition.ts) joins them in an acquisition
plan. The adapters still read different saved records, but none runs the
loop that tries the next release.

For example, if the second release stalls, the engine checks for a usable
replacement before rejecting it. The next attempt is number three, even if
it is the first entry on a newly saved list. A restart must resume the
approved attempt, not start over. A Plex error is not a reason to try a
different release.

| Adapter | What differs |
| --- | --- |
| [Movies](../src/worker/video-import.ts) | Identify the main feature and compare its measured quality with the current copy. |
| [TV](../src/worker/video-selection.ts) | Identify usable packs and which requested episodes they cover. A season upgrade needs the whole season. |
| [Books](../src/worker/book-selection.ts) | Identify editions and ordered parts. A requested performance and the order of its parts must survive retries. |

The arrows aren't extra database writes. The workers keep the original job
payloads, step names and saved receipts. [Download attachment](../src/worker/attach-download.ts)
handles both old and new movie and TV receipts in one place. Cross-seeding
shares identity, storage and transfer controls, **not** the permission to
download missing pieces. See the [workflow tests](../test/unit/acquisition-engine.test.ts)
for retry, interruption and multipart handoff examples.

## Implementation and evidence

### 1. Recognize a release once · Implemented for feed batches

Podible used to ask what a release was twice: once to decide whether to
download it, and again to see whether it could seed files we already have
on another tracker. That's cross-seeding. We can share the answer without
confusing "same movie" with "same files."

Movies, TV, audiobooks and ebooks now share that answer within each feed batch.
[TV](../src/tv/feed.ts) separates “this is the right show” from “this covers
the episodes we want.” A match for reuse alone cannot start a download.
If the show metadata changes, the reuse worker asks again.
In a simulated catalog, we got the same 250 matches with 40% fewer comparisons.
The [paired TV replay](tv-feed-routing-eval.md#comparing-acquisition-and-reuse-together)
used live model calls on three synthetic batches, each repeated three times.
It found the same 15 acquisition and 33 reuse matches with 9 calls instead
of 18 and 37% lower estimated cost. We haven't measured production savings.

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
previously found. The [TV fixture tests](../test/unit/tv-agents.test.ts) exercise
the routing contract without paying for live model calls. They don't establish
live recall. Identifying the show doesn't identify the episode.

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

### 3. Make updates safe during a download · Tested across worker versions

What if the torrent client accepts a movie just as Podible restarts? The
worker must find the existing download instead of starting a second one.
[The upgrade test](../scripts/check-worker-upgrade.ts) starts the pinned
pre-change worker with its own locked dependencies. It kills the process
after the client accepts the add but before the receipt, after the saved
download step, and during publication. The new worker resumes the same
database each time. This is a movie upgrade with local test services, not
a replay of every historical job or a production crash test.

The mixed-library test also retries a failed book request. Its disposable
database goes through the [archived one-time conversions](../test/fixtures/application.ts)
before the current worker opens it. Those conversions do not run on startup.
When restoring a backup, use the matching build: the schema version alone
doesn't tell you whether the book request reasons and file records were converted.

### 4. Share acquisition and publication · Implemented in the working paths

Follow a season pack through the code:

1. [Admit an item](../packages/engine/rules.ts). At feed intake, skip work
   nobody wants and don't replace an available copy without permission.
   TV ordinarily wants the missing episodes. Replacing a whole season
   requires a separate check of the complete season and existing quality.
2. Resolve release choices against the actual offers, including follow-up
   searches. Extra copies are possibilities for seeding, not proof. An
   unknown quality can justify inspection but not publication.
3. [Attach and observe](../src/worker/download-plan.ts). Books, movies and TV
   use the same registration, observation, stall handling and file sealing
   steps with their own download bindings.
   Losing demand for one episode can't stop somebody else's pack.
4. Claim only files we actually saw and items we asked for. A combined
   episode file can cover two episodes, but two files can't both claim the
   same episode. By contrast, a multipart audiobook can use several files
   for one item. The format supplies that distinction.
5. [Publish](../src/media/publication.ts). Prepare the new paths alongside the
   old ones, verify them in Plex, then promote the new version. A season
   replacement also rechecks the episode roster and request under the
   revision guard. Only then reconcile obsolete links. Books use the same
   activation gate with [ordered parts and file checks](../src/library/quality-state.ts)
   instead of Plex. Failure doesn't authorize deletion of the old bytes.

The [decision comparisons](../test/unit/media-acquisition.test.ts) cover the
old feed and movie quality rules without performing an extra download.
[TV acquisition](../test/integration/tv-acquisition.test.ts) and
[retirement tests](../test/integration/tv-pack-retirement-nomination.test.ts)
cover delayed verification, restarts and failed replacements.

### 5. One file inventory and enforced boundaries · Implemented

[The inventory](../src/media/file-inventory.ts) writes file claims in the
same SQLite transaction as the version or book asset. It reads those same
records for reuse and checks book paths, source paths and original identities
during retirement. A book and a video don't need identical database rows.
No backfill, library move or second database is required. Retiring a torrent
still requires independent checks for other users of the files and seed time.

[Boundary tests](../test/unit/media-boundaries.test.ts) flag direct file
inserts outside inventory, screen promotion outside publication adapters,
and format imports in engine code. View rendering, matching, quality checks
and reuse queues get smaller interfaces, not the whole application's write
API. The worker still composes these operations over one database.
[File tests](../test/unit/media-publication.test.ts) inject a mapping failure;
[movie requests](../test/integration/movie-dual-write.test.ts),
[TV requests](../test/integration/tv-native.test.ts) and
[feed dispatch](../test/integration/indexer-feeds.test.ts) also test rollback
when a later write fails.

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

The engine orders phases and makes decisions from typed facts. Format modules
supply evidence and policy. Workers keep durable checkpoints and inject
storage and external clients. Keep application writes and their enqueue commands in one
SQLite transaction. Use stable operation IDs and reconcile after external
effects; a completed step alone cannot prove that the effect still exists.

### Implementation and exit tests

Implementation: [feed identity handoff](indexer-feeds.md#shared-identity-before-dispatch).
This shares work inside one intake batch, not a permanent cache across searches.
Production follow-up: measure model calls per 1,000 releases and compare historical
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
