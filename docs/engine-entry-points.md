# What must go through the decision step?

[Acceptance plan](engine-acceptance.md) · [Product outcomes](lifecycle-requirements.md)

The first two tables double as inputs to `bun run acceptance:plan`. It compares the service registry, RPC mutations, other operations and SQL writers with the checkout. An unclassified or disappeared entry requires review. Record the successor and conversion path before retiring an old entry. A route with two transports must keep both authorization checks.

**How to use this map.** For each row marked **command** or **observation**, run a case that would actually make a lifecycle change. Repeat from the same starting state with the decision step stopped. The host may authenticate, validate, store intake and record external facts. It cannot acquire, activate, replace, notify, retire or change ownership on its own. **Service** rows must keep working independently. A service that also supplies lifecycle evidence sends it through the stated observation boundary. A **remove** row loses its dedicated workflow. Rehearse the conversion of outstanding work, including unknown results and retries, before dropping its wire format.

The Sonarr and Radarr comparison services have been retired. They have no successor. On startup, unfinished comparisons are cancelled and their receipts remain readable. Catalog lookups, Seerr request sync and migration previews keep their existing responsibilities.

## Operations

A service, acquisition, cross-seed or metrics sample uses one row in `operations`. The row owns the input, next run time, lease, checkpoint, attempt budget and outcome. A numeric receipt refers to that row. The `jobs.get`, `jobs.list` and `jobs.retry` names remain part of the client API. A historical name can be displayed without registering an executor.

The worker and sampling timer both use the shared scheduler and `executeOperation`. Every invocation needs a single-use reservation from the same database. A cancelled handler holds its reservation until its outstanding I/O settles. The engine decides on library changes and each adapter performs only the effects it was given.

Revision 62 converts revision 61 in one transaction. Startup validates old execution links, receipt numbers and foreign keys. Unfinished work without a safe translation aborts the upgrade. A pristine manual import can continue when its selection, ownership and local file proof agree. Restore the untouched backup to run the earlier worker.

After an interrupted add, the worker checks the original client, torrent and destination and records what it finds. Starting a stopped transfer requires a separate engine decision using the current requests, selection and limits. A verified publication interrupted before activation can restore a missing link from its recorded files through the same repair path as an active publication. A conflicting file blocks activation and stays untouched.

Current owners are relative to `src/worker` unless qualified. Owner names identify the modules to examine, including callers of the shared stores.

| Kind | Registered names | Current owner | Destination and obligation |
|---|---|---|---|
| Operation | `reuse` | operation-dispatcher, bindings/lifecycle | **Command** for verified reuse of existing files. Preserve playback and seeding obligations. |
| Operation | `acquisition` | operation-dispatcher, bindings/lifecycle | **Command**. Apply the committed reservation and schedule its acquisition ID in one transaction. The operation leases execution. The acquisition owns the decision history and recovery. |
| Service | `local_files` | bindings/library | **Observation** of local files. Only the engine may approve a version. |
| Service | `torrent_reuse_backfill` | backfill-operation, bindings/discovery | **Observation** of paged historical offers. Preserve the cursor and cancellation. |
| Service | `movie_reconcile` `tv_reconcile` | bindings/library, src/runtime/persistence/engine-view | **Observation** of a missing view. Recheck the exact active publication, source and mount before applying the engine's local repair. |
| Service | `reconcile` `full_library_refresh` | maintenance, bindings/library, src/library/scanner | **Observation** of contents and drift. Verify files before publication and resume downloads only for their original owner. |
| Service | `tv_sync` `movie_dual_write_sync` | bindings/sync | **Observation** of authoritative demand or a catalog revision. Preserve source and generation. A failed sync withdraws nothing. |
| Service | `indexer_feed_sync` | bindings/discovery, indexer-feeds | **Observation** of individual pages. Keep cursor and gap recovery. Admit eligible episodes immediately. |
| Service | `tv_feed_match` `movie_feed_match` `book_feed_match` | bindings/discovery, src/runtime/persistence/engine-feed | **Observation** of every arrival before reference lookup. Preserve unmatched rows, then read related listings and project only committed assignments. |
| Service | `retention_cleanup` | bindings/maintenance, src/media/retention-execution | **Command** for device-scoped eviction. Check all owners again before unlink. |
| Service | `torrent_stewardship_collect` | bindings/maintenance, src/media/torrent-stewardship-worker | **Observation** of tracker health, seed time and custody. Decisions about removal and test cleanup go through the engine. |
| Service | `chapter_analysis` `cover_generation` `metadata_hydration` | bindings/library | **Service** for version-bound enrichment. Changed catalog evidence can be observed independently. |
| Service | `screen_issue_diagnosis` | bindings/diagnosis | **Service** for diagnosis. A trusted scoped report can trigger repair without this service. |
| Operation | `torrent_metrics_collect` | metrics-operation, operations | **Service** for sampled telemetry. A completion or error becomes a separate observation. |

For book upgrades, the reader reports identity and format evidence. The shared step applies the current preferences and manual choices. Publishing checks the source files and makes the approved version playable. Appending a part preserves the existing stream and its ordered prefix. Replacing a recording creates a separate stream and retains the old files. Neither model review nor an asset refresh can authorize an upgrade.

## RPC writes

**Both** means JSON-RPC and tRPC. Current owners are modules in `src/runtime/rpc`. The check compares transport membership as well as operation names.

| Kind | Registered names | Current owner | Destination and obligation |
|---|---|---|---|
| Both | `library.create` `library.acquire` | library | **Command** for independently requested audio and ebook items. |
| tRPC | `book.requestAudioEdition` | book-web | **Command** for a specific performance. |
| Both | `library.createManifestationFromSearch` `requests.selectRelease` | library, movies | **Command** for a pinned offer. Check authorization, identity and current policy. |
| JSON | `snatch.create` `snatch.createGroup` | search | **Command** for one offer or an ordered group, with the same admission checks. |
| Both | `movies.request` `requests.checkUpgrade` `tv.request` | movies, tv | **Command** for scoped demand or a quality comparison. |
| JSON | `items.request` `items.upgrade` `items.reuse` `items.withdraw` | items | **Command** for generic items through the shared dispatcher. |
| Both | `library.withdraw` `requests.withdraw` `tv.withdraw` `library.delete` | library, movies, tv | **Command** for withdrawal or authorized deletion. Keep removal and file retirement distinct. |
| Both | `requests.retry` `tv.retry` `tv.retryMyRequest` `downloads.retry` `jobs.retry` | movies, tv, downloads, jobs | **Command** to reconsider the current generation. Service retries stay local. Preserve admin and viewer scope. |
| Both | `tv.sync` `tv.backfill` `movieDualWrite.sync` `movieDualWrite.backfill` | tv, movie-dual-write | **Observation** of external demand. Preserve baseline and explicit backfill consent. |
| Both | `adminWeb.refresh` `adminWeb.importInventory` `adminWeb.confirmImport` `import.manual` | admin-web, import | **Observation** of candidates and scoped associations. Protect ambiguous holdings. |
| JSON | `library.refresh` `import.reconcile` | library, import | **Observation** of storage changes. No autonomous adoption. |
| Both | `indexerFeeds.sync` `stewardship.collect` | indexer-feeds, stewardship | **Observation** of offers or tracker state. Preserve source identity. |
| Both | `library.reportImportIssue` `recovery.recover` | library, recovery | **Command** for scoped repair. Recheck which version the viewer received. |
| Both | `issues.create` `issues.diagnose` | issues | **Service** for issue intake and diagnosis. Forward an authorized exact-copy defect as an observation. |
| Both | `crossSeed.startBackfill` `crossSeed.cancelBackfill` `adminWeb.retryCopyDispatch` | cross-seed, admin-web | **Command** for saved-offer reuse. Keep cancellation and prior receipts. |
| JSON | `crossSeed.create` `crossSeed.reportNuked` | cross-seed | **Command** for registration or a scoped defect. No direct movie replacement. |
| Both | `retention.evict` `tvRetention.evict` | retention, tv-retention | **Command** for eviction. Reserving space cannot directly unpublish content. |
| Both | `settings.update` `adminWeb.selectPlexServer` | settings, admin-web | **Observation** of changed settings or destination. Re-evaluate saved facts and stale proofs. |
| Both | `adminWeb.prepareMigrationRehearsal` `adminWeb.advanceMigrationRehearsal` | admin-web | **Service** for isolated conversion rehearsal only. |
| Both | `library.rehydrate` `library.requestTranscription` `openlibrary.setCover` `notifications.setWatch` | library, openlibrary, notifications | **Service** for enrichment and subscriptions. Delivery failure cannot restart acquisition. |
| JSON | `auth.beginAppLogin` `auth.exchange` `auth.logout` | auth | **Service** for identity and session control. |

## Other ways to enter or change the system

Inspect these paths separately. Enumerating RPC writes does not cover them.

| Entry | Current owner | What to observe with the decision step stopped |
|---|---|---|
| `POST /hooks/autobrr`, RSS, periodic maintenance, native TV refresh | `src/http`, `src/application/release-intake`, `src/application/periodic`, `src/worker/bindings/sync` | Intake and source cursors can advance. No automatic download, request expansion or direct repair. |
| `POST /admin/refresh` and `POST /activity/refresh` | `src/http/admin-routes`, `src/http/activity-routes`, `src/library/scanner` | Scanning may collect facts. No call to promote the local copy. |
| `library.searchReleases`, `requests.searchReleases`, `search.run`, `import.inspect` | RPC library, movies, search and import modules | Search and inspect may issue expiring references. No acquisition or publication. |
| Operator test intake, abandonment and cleanup | `src/test-request`, `src/media/test-requests`, `src/media/torrent-retirement-worker` | No change to live ownership, seed obligations or retention. Exercise the operator entry directly. |
| Asset access, publisher callbacks, transfer observation, restart and expired leases | `src/http/asset-actions`, `src/worker/publish-versions`, `src/media/transfer-manager`, `src/db/operations` | Save usage, receipts and physical facts. No new selection, readiness, destructive action or competing add. |
| Failure handling, reuse history and notices | `src/worker/operation-dispatcher`, `src/media/reuse-history`, `src/notifications` | Existing delivery attempts can report results. Only a committed decision can authorize a new notice or attempt. |

## Current SQL writers

The inventory groups writes by source module. `packages/lifecycle` is the default directory. The audit includes the `lifecycle_` tables and the operations table. Store functions may enforce constraints and persist changes. They cannot decide the next action. Registration and execution are part of the same ownership review.

| Kind | Current modules | Destination and obligation |
|---|---|---|
| Writer | `engine-commit` | Commit an engine decision, its authorized changes and reservations together. Store the pending input, current recovery state and compact delivery receipts. |
| Writer | `engine-work` | Keep the latest acquisition facts, outstanding action, active wakes and registration evidence. |
| Writer | `engine-readings` | Cache deterministic readings by their evidence and reader version. |
| Writer | `demand` `test-demands` | Apply actor, source, item and generation changes, preserving test isolation. |
| Writer | `attempts` `coordination` | Store attempts, owners, selections and handoffs. Remove autonomous arbitration. |
| Writer | `contributions` `releases` `rankings` | Save evidence and reproducible comparisons, including alternatives. |
| Writer | `inventory` `imports` | Apply file bindings and transfer observations. Protect unresolved imports. |
| Writer | `registration` `reuse` | Persist reserved targets, reuse bindings, obligations and receipts. |
| Writer | `publication-facts` | Persist the first publish grant, source observations and verified playback records in the same transaction as the engine decision. During upgrade, use completed decisions to populate only records with unambiguous sources. |
| Writer | `publication-reviews` `versions` `selections` | Store private versions and exact proofs. Require the decision for every switch. |
| Writer | `evictions` `recoveries` `retirement` | Record the guarded device and repair decisions, including unknown effects. |
| Writer | `store` | Retain the shared event history. |
| Writer | `src/db/lifecycle/demand` `src/db/lifecycle/video-versions` `src/db/lifecycle/installation` | Only catalog identity links or installation markers. No second episode owner. |
| Writer | `src/db/operation-upgrade` | Startup upgrades revisions 61 through 67 to 68 under one write lock. It preserves unfinished work, drops the old engine journal and checks references before committing. |
| Writer | `src/db/operations` | One operation stores the input, receipt number, lease, checkpoint and retry state. |

Use the writer checks alongside the stopped-step experiments. A single SQL writer can still have multiple callers making independent decisions.


## Diagnostics

Activity, selection and rejection summaries, and metrics use the existing lifecycle records.
Engine execution needs no diagnostic history. For a local investigation, call `captureEngineTrace(db)`
on a single connection. It keeps the most recent 128 observations in memory by default.
Use `clear()` to erase them and `stop()` to detach the recorder. Disposing it does both.
Observations may include attempted changes from a transaction that later rolled back.
They can contain private tracker URLs and torrent metadata. Keep them local.
Only isolated replay fixtures persist a trace across worker processes.
