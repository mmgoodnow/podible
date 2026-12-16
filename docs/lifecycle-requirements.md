# Library lifecycle: product contract

Draft for the replacement engine, 2026-12-16. Read this before reading old
workers. A person wants the right copy, available when promised, without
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
The policy decisions below are explicit proposals where intent is unclear.

## Who wants what?

- D01. Two people request the same item, including concurrently. Both can see their request; one fulfillment serves both. Repeating the same request does not multiply work or notifications.
- D02. A native and a synced request overlap. Removing either removes only that reason. A failed or incomplete sync cannot stand in for an explicit withdrawal. Do not count one person twice when ranking interest.
- D03. Two seasons or packs overlap. Share only covered items. A late request for another episode remains actionable even if the current search has already narrowed its scope.
- D04. The last person withdraws during search, transfer or publication. Stop new work for that request, settle outstanding writes and remove unwanted visibility according to grace. Do not cancel another consumer's work or infer permission to delete bytes.
- D05. Demand returns during cleanup. Re-evaluate before the next effect; preserve or restore availability. If removal already happened, reconcile it before reacquiring. An old cancellation cannot cancel the new request.
- D06. Import existing media and seeds without redownloading or commandeering the client. Preserve catalog identity, history, reader progress and existing links. Missing ownership information means unmanaged, not disposable.
- D07. Only authorized callers can change a request, choose a release, mark a test or remove content. Never reinterpret an unknown family, stale item ID or invalid command as another item.

## What counts as the right copy?

- F01. Adding a book seeks audio and ebook independently. A missing format must not hide the available one. Preserve the requested language, edition constraints and explicit narrator or recording; no silent alternative.
- F02. One edition can require several ordered parts from several transfers. Present the complete reviewed sequence once, never a partial audiobook or a mixture of performances. One failed part must not start competing replacements.
- F03. A separately requested movie resolution can coexist with the ordinary copy. An upgrade to one must not evict the other or downgrade either. Respect the configured quality ladder, including permitted fallbacks.
- F04. Honor exact seasons, episodes, specials, numbering and air dates. Upcoming episodes wait and become eligible without another request. No accidental whole-series request or widening of consent.
- F05. A pack can satisfy many items; one file can cover several. Verify coverage individually. A partial pack leaves gaps wanted; do not advertise extra episodes, split indivisible files or remove a still-needed member.
- F06. A synthetic album must represent ordered tracks, a shared disc and a missing track using the same operations as real media. No album-specific worker, database, scheduler or recovery implementation.

## Finding and choosing releases

- S01. Search all eligible configured sources, deduplicating manual and discovered endpoints. A broken source must not hide good results from another. Distinguish temporarily unavailable, disallowed and genuinely empty.
- S02. Direct search, saved alternatives, feed, backfill and local holdings can identify the same offer. Preserve discovery attribution, avoid duplicate effects across aliases and rotating URLs, and never silently change the selected torrent.
- S03. Prefer a usable local version over a new download. A feed miss does not authorize an unrelated broad search. On completion consider saved matching copies without repeating the original search.
- S04. Enforce hard coverage, compatibility, capacity, approval and defect rules before soft ranking. A model suggestion cannot invent a candidate or override them. Invalid optional mirrors must not discard a good primary.
- S05. A fixed choice fails visibly if unsafe or unavailable. For automatic choices try bounded distinct alternatives, remembering failures across restarts. Exhaustion leaves an understandable pending or blocked state, not a tight loop.
- S06. An upgrade needs a demonstrably better eligible version under current policy. Equal, uncertain or stale comparisons leave the incumbent alone. A confirmed wrong copy can be repaired without a quality increase.
- S07. Recheck manual overrides, demand, chosen edition, defects and current version after slow work. Two simultaneous upgrades cannot both win against the same baseline.
- S08. An issue report identifies the affected version and evidence. Diagnosis alone does not replace anything. A confirmed bad source excludes its actual contributions, not every sibling or a later healthy replacement.

## Download and inspection

- T01. Record intent before adding to the client. If the reply is lost, locate the exact client, torrent, destination and ownership before proceeding. No second add, substitution or control of a stranger's torrent while uncertain.
- T02. One choice may require many transfers and one transfer may serve many choices. Preserve exact release, part, file and item associations, even after retry or replacement. Recovery of the group has one owner.
- T03. Completion during the first read, a lost event and a restart must all converge. Check current location, selected bytes, activity, last progress and errors. Checking or moving is not ready. A moving sibling must not mask a stalled one.
- T04. While viewed, show useful live progress, rate and ETA where known. Unknown is not zero. A progress estimate cannot declare completion. Keep waiting work cheap when nobody is watching.
- T05. While offline, out of space or waiting for a provider, defer and resume without burning release choices. A genuine stall can justify a better alternative, not abandoning the only viable copy.
- T06. Before pausing, changing, checking or removing a transfer, prove exclusive authority for that effect. Missing bindings, mixed consumers or a new owner block it. A stalled shared pack is not an exclusive download.
- T07. Inspect actual files against approved contents, size, location and completeness. Reject wrong, missing, substituted or unsafe paths. Use client completion and file identity rather than routinely hashing payloads in Podible.

## Availability and replacement

- P01. Stage output privately. Prove each published item against the actual chosen files. A scan request, title match, previous path or stale callback is not verification.
- P02. For video, verify the correct Plex library identity and exact playable paths. For books, prove accessible ordered files and usable reader views. Plex delay retries verification, not acquisition.
- P03. Keep the previous good version usable until promotion. Recheck bindings and eligibility at commit. A failed upgrade or crash between publisher success and local acknowledgement must not cause a gap or duplicate publication.
- P04. Preserve stable links and paid work for unchanged content. Never attach an old transcript to different audio. Run independent covers, thumbnails, chapters and analysis off the readiness path.
- P05. Notify only interested recipients for verified items, once per availability event. Respect delivery settings and dry run. A notification failure cannot reverse publication or start a download.
- P06. A missing view with intact files is rebuilt locally. If content is lost, identify all affected versions, suppress false readiness and repair only where authorized. A transient mount outage cannot authorize destructive cleanup.

## Reuse and cross-seeding

- X01. Reuse never changes the selected edition. Discover matches from saved choices, feeds and backfill. Repeated sightings of the same offer and file set must not create another registration.
- X02. Check the complete source inventory, exact pinned origins, defect status, reuse threshold and extra-byte budget. Recheck after registration. Different names alone are not a mismatch; equal sizes alone are not proof.
- X03. Seed-only means no repair downloads into shared files. If protection disappears or verification fails, quiesce only the exact owned registration, preserve originals and reconcile uncertain writes. Tracker downtime is not evidence of a bad file.
- X04. If a defect arrives after a client accepts a registration, rejecting the local receipt is insufficient. Track and settle the external registration across restart. Never leave an untracked writer.
- X05. Multiple independent seeds may share bytes. Count actual registrations against their files and covered items, not possible matches. Removing one must not impair another.

## Keeping, evicting and retiring

- R01. Interest, permission to keep a copy available, a client registration and physical ownership are distinct. Withdrawal, hiding a view, removing a torrent record and reclaiming bytes are not interchangeable.
- R02. Observe configured grace and protection. Under pressure compare eligible holdings on the affected device using distinct demand, viewing, recency and real reclaimable space. Unknown space or missing eligibility cannot authorize eviction.
- R03. Coordinate removals per device and remeasure free space. Never count shared bytes twice. Recheck actual identity, other versions, pending writers, links and obligations immediately before removal. Recover interrupted work without repeating destructive actions.
- R04. An eviction preserves interest but prevents automatic reacquisition loops. A new explicit request restores intent. Do not silently extend automatic eviction to families without a policy.
- R05. A verified season pack may supersede a single episode. Require continuing coverage, exclusive ownership and at least 30 actual seed days before retiring its old client record. Wall time is not seed time. Keep the data.
- R06. Operator test requests use real acquisition. Never relabel existing holdings. After the minimum age and actual seed obligations for every affected registration, withdraw and retire eligible test records. Real demand adopts the item; shared or uncertain records stay protected.
- R07. Repeated evidence of an orphan may justify record-only retirement under policy. Never infer ownership from a name or label. Reconcile a lost removal reply against the client before issuing another action.

## Operation and support

- O01. Persist accepted commands and required work together. A crash before acknowledgement must not lose the request or duplicate an effect. Preserve IDs, history and in-flight choices across conversion.
- O02. Bound concurrency, retries and inactivity. Waiting work must not starve unrelated requests. A timeout is not proof the old writer stopped. Fence stale claims and reconcile external effects before allowing a successor.
- O03. Activity, feed, diagnostics and metrics must agree on why an item was chosen, deferred, rejected, replaced or reused. Link outcomes to items; count one choice once across a pack. Expose stalls and queue age without leaking credentials or other users' private data.
- O04. Measure completion to verified availability, not queue submission. Track the 12 s movie and 20 s TV batch goals separately from correctness. Never skip verification to hit them.
- O05. One service, one SQLite authority, private statically composed families. Restart and restore must not depend on old writers or live dual execution. Preserve the previous image and original database as a rollback pair.

## Decisions for the rewrite

| Question | Proposed default and reason |
|---|---|
| Which differences deserve separate behavior? | Coverage, completeness, consent, quality and publisher proof. Use the same scheduling, observation, recovery and ownership rules otherwise. |
| Must every valid mirror wait for Plex? | No. After source approval and proof, independent safe reuse may proceed. Consumers still wait for their own verification. Neither relative call order nor a precise queue timestamp is a promise. |
| Does every retry need three attempts? | No. Preserve bounded cost and avoid repeated losers. A fixed selection cannot substitute. Test those limits, not a historical loop counter. |
| Does test cleanup promise free disk? | No. Automatically withdraw and retire eligible records. Only separately authorized file reclamation can promise space. Do not treat a failed cleanup as success. |
| What if safety and progress conflict? | Preserve the files and explain what evidence is missing. Do not retry forever without a visible state and a way to resume. |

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

### Current entry points to account for at the switch

This is a completeness check on inputs, not a list of replacement jobs.
Apply O01-O05 throughout. Preserve effects and outstanding work, not names.

| Current job keys | Contract or boundary |
|---|---|
| item_lifecycle, movie_acquire, tv_acquire, acquire, download, import | D01-D07, F01-F06, S01-S08, T01-T07, P01-P06. One flow including local import, upgrade and recovery. |
| tv_sync, movie_dual_write_sync | D01-D05, F03-F05. Sync requests, not a second fulfillment path. |
| tv_shadow_sync, movie_shadow_sync, tv_shadow_evaluate, movie_shadow_evaluate | Comparison only; no authority to acquire or delete. No requirement to retain a shadow runner. |
| indexer_feed_sync, tv_feed_match, movie_feed_match, book_feed_match | S01-S08. Feed observations enter ordinary selection. |
| torrent_reuse_feed, torrent_reuse_backfill, torrent_reuse | X01-X05, T01-T07. Independent discovery triggers, same ownership and client protections. |
| movie_reconcile, tv_reconcile, reconcile, full_library_refresh | D06, P01-P06, R01-R04. Restore desired views without resurrecting evicted content. |
| screen_issue_diagnosis | S08, P06. Diagnosis is not authorization. |
| retention_cleanup, tv_retention_cleanup, tv_retention_pressure, torrent_stewardship_collect | R01-R07, X03-X05. Separate record retirement from space reclamation. |
| torrent_metrics_collect | T03-T04, O03. Observation alone cannot mutate transfers. |
| chapter_analysis, cover_generation, metadata_hydration | P04, F04. Keep downstream work independent; catalog updates can change eligibility, not grant consent. |

### Evidence to mine, not the specification

- [Behavior audit](lifecycle-behavior-audit.md), [request sharing](../test/integration/shared-demand-tv.test.ts), [book quality](../test/integration/book-quality.test.ts) and [movie acquisition](../test/integration/movie-acquisition.test.ts): scope, choice and races.
- [Pack acquisition](../test/integration/tv-acquisition.test.ts), [transfer groups](../test/integration/transfer-group.test.ts), [upgrade crash cases](../test/integration/movie-upgrade-acceptance.test.ts) and [notifications](../test/integration/notifications.test.ts): completeness, restart and visibility.
- [Reuse](../test/integration/cross-seed.test.ts), [monitor](../test/integration/cross-seed-monitor.test.ts), [retention](retention.md), [test retirement](../test/integration/test-request-retirement.test.ts) and [pack retirement](../test/integration/tv-pack-retirement.test.ts): ownership and destructive boundaries.
- [Operation inventory](../src/job-types.ts), [album](../test/integration/album-lifecycle.test.ts) and [startup](../test/integration/lifecycle-startup.test.ts): entry points and fixtures, not a mandate to reproduce the old workflow graph.
