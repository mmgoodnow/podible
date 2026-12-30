# Library lifecycle: product contract

A person wants the right copy, available when promised, without
losing the current one, wasting downloads or jeopardizing their seeds.
An operator needs to understand and reverse a bad change. Those are the
reasons to keep behavior. Existing tests can reveal failure cases; they
cannot decide which behavior is desirable.

**Scope.** From a request, imported holding, new release, report or
maintenance observation through verified availability, replacement and
eventual removal. Includes effects on client registrations, library views,
reader assets, notifications and diagnostics. Catalog search UI, Plex's own
analysis, model prompts and chapter algorithms are outside this contract.
The lifecycle still owns when those consumers can see or act on a change.

Each numbered line is an observable acceptance scenario, not a proposed
class or a claim that it passes. Apply it to every supported family where
the situation can arise. Exceptions need a product reason, not a precedent.
The 51 outcomes reproduce the [reviewed requirements](../scripts/history/requirements.json).
The [engine contract](engine-contract/README.md) explains F02's automatic
audiobook extensions and S02's prompt episode downloads. Both still need
the [production-path evidence](engine-acceptance.md) for those changes.

## Who wants what?

- D01. If two people request the same item, both can see their request, but Podible only needs to get one copy. Asking twice doesn’t start another download or send another notice.
- D02. If you ask for a season in Podible and also through Seerr, either request keeps it wanted. Deleting one leaves the other intact. A Seerr outage never counts as a cancellation. Count one viewer, not two, when deciding what to keep.
- D03. If Alice wants episodes 1–5 and Bob wants 4–8, download 4 and 5 only once. If the first download covers only 1–5, keep looking for 6–8.
- D04. Withdrawing a request removes your interest and stops your notifications. If nobody else wants it, don’t start new searches. Let an existing download finish and let routine cleanup handle it. Don’t delete files when someone clicks Withdraw.
- D05. If someone requests the item again, keep it if it’s still there. If cleanup has already removed it, restore it through the usual request process. Check for new requests before removal.
- D06. Bring every discovered file and torrent into Podible’s inventory, including existing cross-seeds. Link known matches automatically. Show uncertain matches under Needs review with a way to confirm them. Keep them seeding and protect them from removal while unresolved. Preserve IDs, history, reader progress and links.
- D07. All library information and actions are private. Check what the signed-in person or connected service may see and do. A viewer may withdraw their own request, not somebody else’s. Reject unknown or outdated item identifiers.

## What counts as the right copy?

- F01. Treat every copy someone wants to keep separately as its own item under the same work. Audio and ebook are independent. A GraphicAudio adaptation, a particular narrator or another language can be requested alongside the existing recording. Never silently substitute one for another.
- F02. Present one ordered audiobook from a single compatible recording, even across transfers. When the end is unknown, allow playback from part 1 through the highest known part if every part is verified. Never publish a known gap or omit a known ending. While the item is wanted, automatically acquire newly discovered missing parts. Keep the current copy playable until its gap-free extension is verified, preserving progress and avoiding duplicate downloads and notices. One failed part must not start competing replacements.
- F03. Use the same item model for movies. A request for an additional 4K copy leaves the normal 1080p copy in place. A separately requested cut also stays distinct. A better encode of the same requested copy is an upgrade, not another item. Apply quality preferences separately to each.
- F04. Honor exact seasons, episodes, specials, numbering and air dates. Upcoming episodes wait and become eligible without another request. No accidental whole-series request or widening of consent.
- F05. A pack can contain several episodes, and one file can hold more than one episode. Mark only complete, requested episodes ready. Keep looking for any missing ones. Don’t split or delete a file that another episode still needs.
- F06. Test extensibility with a fictional album fixture only. Test ordered tracks, a shared file and a missing track through the usual server and worker. Ship no music catalog, player, workflow or album-specific application logic.

## Finding and choosing releases

- S01. Search all eligible configured sources, deduplicating manual and discovered endpoints. A broken source must not hide good results from another. Distinguish temporarily unavailable, disallowed and genuinely empty.
- S02. The same discovery system handles search, RSS, rescans and existing files for every media type. Remember where each offer came from. A changed download link shouldn’t start another download, and a link that now points at different content must not silently replace what we selected. For a newly received wanted episode, begin checks promptly and dispatch the download as soon as eligible. Never wait for a batching timer, further releases, another poll or optional model assistance.
- S03. If the actual media files already meet the request, use them instead of downloading them again. A better release may still qualify as an upgrade. An RSS miss doesn’t trigger a full search. After download, use saved alternatives for cross-seeding without searching again.
- S04. First rule out releases that are wrong, incompatible, known bad, too large for available space or missing required approval. Rank the rest. An AI recommendation can’t waive those checks. If an extra tracker offers the wrong file, keep the good original download.
- S05. If you pick a specific release or recording and Podible can’t use it, it should tell you why instead of silently picking another. For automatic requests, try a limited number of alternatives. Remember failed attempts after restart and explain why the search stopped.
- S06. Replace a working copy only when the new one is clearly better under the current preferences. If the comparison is a tie or uncertain, keep what you have. A confirmed wrong copy can be replaced even if the replacement isn’t higher quality.
- S07. Before starting a download or replacing a copy, check that the request, manual selection and current best copy haven’t changed since the search or review began. If two upgrades finish together, compare the second with the new winner.
- S08. A report should identify the exact copy and what went wrong. Don’t replace it on suspicion alone. If one part is confirmed bad, don’t reject unrelated parts or a newer copy that fixed the problem.

## Download and inspection

- T01. Before asking the torrent client to add a download, save which torrent should go where. If the reply gets lost, check that same client for the torrent and its folder. Until Podible knows what happened and whether it manages that torrent, don’t add it again, choose a replacement or change the existing torrent.
- T02. One requested edition can require three torrents. One season torrent can satisfy ten episode requests. Remember exactly which files and torrents supply each item, and coordinate retries so they don’t start competing downloads.
- T03. Notice when a download finishes even if Podible missed the notification or restarted. Check where the files are, how much of each requested part arrived, when it last made progress and whether the client reported errors. Wait for checks and moves to finish. One active part must not hide another that’s stuck.
- T04. While viewed, show useful live progress, rate and ETA where known. Unknown is not zero. A progress estimate cannot declare completion. Keep waiting work cheap when nobody is watching.
- T05. When the internet is down, disk is full or an indexer asks us to wait, resume when conditions improve. Don’t mark the release bad or use up retries. If one torrent stops progressing while the connection works, try another eligible release if available. Keep the only viable download alive.
- T06. Before controlling a torrent, check that Podible manages it and what else relies on it. Don’t pause a season pack to fix one episode while another viewer still needs the rest. If the torrent or its file links can’t be identified, leave it running and flag it for review.
- T07. Inspect actual files against approved contents, size, location and completeness. Reject wrong, missing, substituted or unsafe paths. Use client completion and file identity rather than routinely hashing payloads in Podible.

## Availability and replacement

- P01. Keep a new copy private until the destination confirms it can serve the exact files Podible selected. Starting a scan, finding the same title or hearing that an older copy is ready isn’t enough.
- P02. The engine asks each publishing destination the same question: can the user access this exact version yet? The destination reports ready, still processing or failed, with evidence tied to the selected files. The engine decides when to retry, when to notify and when to keep the previous copy. A slow destination never triggers a fresh download.
- P03. Keep the working copy available until the replacement is ready. Just before switching, confirm the files and request still match. If the destination accepted the new copy before Podible crashed, resume from there without publishing it twice.
- P04. Preserve stable links and paid work for unchanged content. Never attach an old transcript to different audio. Run independent covers, thumbnails, chapters and analysis off the readiness path.
- P05. Notify the requester once when the specific item they asked for first becomes available. A routine upgrade is silent. A separately requested edition, cut or 4K copy gets its own notice. Respect delivery preferences and dry run. Delivery failures never restart downloads.
- P06. Rebuild a missing view locally at its recorded path when the files are intact. A catalog edit cannot redirect a repair. If content is lost, identify all affected versions, suppress false readiness and repair only where authorized. A transient mount outage cannot authorize destructive cleanup.

## Reuse and cross-seeding

- X01. Cross-seeding means using files we already have to seed another torrent without changing the edition people see. Find matches from saved search results, RSS or rescans. Add each matching torrent to the client only once.
- X02. Match using existing file names, sizes, layout and known sources within reuse and download limits. Use one matcher across media types. It should recognize renamed files and reorganized folders, explain uncertain matches and leave them out rather than guess. Keep matching separate from searching, adding torrents and monitoring them. Do not reread or hash the files before or after adding a torrent. Only investigate the affected data if Transmission actually tries to transfer it and reports a mismatch.
- X03. Never download repair pieces into shared files for a seed-only torrent. If that protection disappears or Transmission reports bad data, stop only the affected managed torrent. Keep the originals. A tracker outage is not evidence of bad data.
- X04. Keep track of every torrent Transmission accepts, even if Podible crashes before saving the reply. If a source is later confirmed wrong or corrupt, stop relying on that source and account for affected torrents. Don’t kick off a full disk check.
- X05. Several torrents can seed the same files. Count torrents actually added to the client, not possible matches. Removing one must leave the others working.

## Keeping, evicting and retiring

- R01. Withdrawing a request, hiding an item from the library, removing a torrent from Transmission and deleting the files are four different actions. For example, a movie can disappear from Plex and still need to stay on disk for seeding.
- R02. Before making space on a device, rule out anything still protected by a grace period, an active writer, a seeding commitment or another item that needs the files. If free space or permission to remove an item is unknown, leave it alone.
- R03. Clean up one device at a time and measure free space after each removal. Count shared files only once. Just before deleting anything, confirm it’s still the same file, no other copy or active job needs it and all seeding commitments are met. After a crash, check what’s already gone before continuing.
- R04. All media types participate in automatic cleanup. Each reports use, such as a watch or book download. When space is tight, one collector compares eligible items on the same device by distinct requesters, frequency and recency of use, bytes actually freed, difficulty of replacing the copy and what else we could seed with that space. Keep request history after removal. Only an explicit new request brings the item back.
- R05. When a verified season pack replaces a single episode, keep the old torrent until it has actually seeded for at least 30 days. Time spent paused doesn’t count. Before removing just that torrent from the client, confirm the pack still supplies the episode and nothing else needs the old torrent. Keep the files.
- R06. Test requests follow the normal download and publication process. Once the test finishes or is abandoned, release its temporary request. Ordinary cleanup handles the files and torrents, respecting actual seed time and other requests. A real request keeps the item. Never turn existing holdings into test data.
- R07. If a tracker repeatedly confirms it no longer lists a torrent, Podible may remove that torrent from Transmission when policy allows. Leave its files alone. A timeout or a missing label isn’t enough. If the removal reply gets lost, check the client before trying again.

## Operation and support

- O01. Save the request and the work it needs together. If Podible crashes before replying, trying again must neither lose the request nor start a second download. Moving to the new system must preserve IDs, history and work in progress.
- O02. Limit how many jobs run at once, how long they can go without progress and how often they retry. A job waiting for Plex shouldn’t hold up unrelated requests. A timeout doesn’t mean the old job stopped. Before another job takes over, prevent the old one from making further changes and check what it already did.
- O03. Activity, the release feed and diagnostics should tell the same story: which item a release was for and why Podible used it, skipped it or decided to wait. Count one season pack once in the metrics, not once per episode. Show how long jobs have waited and which are stuck. Keep credentials and other people’s private data out of these views.
- O04. Start the clock when the download finishes. Stop when the requested copy is available, not when Podible asks Plex to scan. Aim for 12 seconds for a movie and 20 seconds for a batch of episodes. Don’t skip checks to hit those times.
- O05. Run one service with one SQLite database. Build media support into the app rather than loading plugins. The new system must restart without the old workers. Keep the previous app and its original database together so we can restore them as a pair.

## How to evaluate the replacement

1. Derive scenarios from the numbered outcomes **before** running old assertions.
   For each applicable family record starting holdings, commands, injected failures,
   expected visible items, permitted client/filesystem effects and forbidden effects.
   Mark inapplicable combinations with the product reason. No score for merely
   linking a legacy test.
2. Use actual server requests and dispatcher runs with isolated SQLite, temporary
   files and recording integrations. Compare user-visible state, durable ownership
   and ordered external effects where order matters. Restart before a write,
   after external success before acknowledgement, and after commit before job
   acknowledgement. Include withdrawal and a competing owner during each wait.
3. Run mixed workloads: two viewers sharing a pack, a book with two parts,
   a movie upgrade and an album sharing a seed. Lose a reply, restart, return
   demand during cleanup and verify no duplicate effects or unsafe removal.
   Repeat on fresh and converted databases. Use separate copies for old and new.
4. Classify failures: **product regression** (fix replacement), **old bug**
   (keep corrected outcome), **implementation coupling** (replace assertion),
   **unresolved product choice** (record tradeoff; block destructive choices).
   A different job count, SQL layout, internal label or helper call is not a
   regression unless it changes an outcome above. Never discard a failing
   safety case simply because its test uses old internals.

### Evidence to mine, not the specification

- [Behavior audit](lifecycle-behavior-audit.md), [request sharing](../test/integration/shared-demand-tv.test.ts), [book quality](../test/integration/book-quality.test.ts) and [movie acquisition](../test/integration/movie-acquisition.test.ts): scope, choice and races.
- [Pack acquisition](../test/integration/tv-acquisition.test.ts), [transfer groups](../test/integration/transfer-group.test.ts), [upgrade crash cases](../test/integration/movie-upgrade-acceptance.test.ts) and [notifications](../test/integration/notifications.test.ts): completeness, restart and visibility.
- [Reuse](../test/integration/cross-seed.test.ts), [monitor](../test/integration/cross-seed-monitor.test.ts), [retention](retention.md), [test retirement](../test/integration/test-request-retirement.test.ts) and [pack retirement](../test/integration/tv-pack-retirement.test.ts): ownership and destructive boundaries.
- [Operation inventory](../src/job-types.ts), [album](../test/integration/album-lifecycle.test.ts) and [startup](../test/integration/lifecycle-startup.test.ts): entry points and fixtures, not a mandate to reproduce the old workflow graph.
