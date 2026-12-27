# What must go through the decision step?

[Acceptance plan](engine-acceptance.md) · [Product outcomes](lifecycle-requirements.md)

This is the pre-replacement map at `29d9b4ea`. The first two tables double as inputs to `bun run acceptance:plan`. It compares the declared jobs and RPC mutations with the checkout, checks the three independent operations and compares the last table with the SQL writer audit. An unclassified or disappeared entry requires review. Record the successor and conversion path before retiring an old entry. A route with two transports must keep both authorization checks.

**How to use this map.** For each row marked **command** or **observation**, run a case that would actually make a lifecycle change. Repeat from the same starting state with the decision step stopped. The host may authenticate, validate, store intake and record external facts. It cannot acquire, activate, replace, notify, retire or change ownership on its own. **Service** rows must keep working independently. A service that also supplies lifecycle evidence sends it through the stated observation boundary. A **remove** row loses its dedicated workflow. Rehearse the conversion of outstanding work, including unknown results and retries, before dropping its wire format.

## Jobs and independent operations

Current owners are relative to `src/worker` unless qualified. Owner names identify the modules to examine, including callers of the shared stores.

| Kind | Registered names | Current owner | Destination and obligation |
|---|---|---|---|
| Job | `acquire` `movie_acquire` `tv_acquire` `item_lifecycle` | retired names in the job registry | **Remove**. New submissions are rejected. A request goes through the shared decision step even when no acquisition exists yet. |
| Operation | `acquisition` | operation-dispatcher, bindings/lifecycle | **Command**. Apply the committed reservation and schedule its acquisition ID in one transaction. The operation leases execution. The acquisition owns the decision history and recovery. |
| Job | `import` | imports, bindings/books | **Observation** of local or downloaded files. Only the engine may approve a version. |
| Job | `torrent_reuse_backfill` | backfill-operation, bindings/discovery | **Observation** of paged historical offers. Preserve the cursor and cancellation. |
| Job | `torrent_reuse` | bindings/ordered, src/media/seed-execution | **Command** to register matching bindings with write protection. No change to publication. |
| Job | `movie_reconcile` `tv_reconcile` | bindings/library, src/runtime/persistence/engine-view | **Observation** of a missing view. Recheck the exact active publication, source and mount before applying the engine's local repair. |
| Job | `reconcile` `full_library_refresh` | maintenance, bindings/library, src/library/scanner | **Observation** of contents and drift. Remove direct import and local promotion. |
| Job | `tv_sync` `movie_dual_write_sync` | bindings/sync | **Observation** of authoritative demand or a catalog revision. Preserve source and generation. A failed sync withdraws nothing. |
| Job | `indexer_feed_sync` | bindings/discovery, indexer-feeds | **Observation** of individual pages. Keep cursor and gap recovery. Admit eligible episodes immediately. |
| Job | `tv_feed_match` `movie_feed_match` `book_feed_match` | bindings/discovery, src/runtime/persistence/engine-feed | **Observation** of every arrival before reference lookup. Preserve unmatched rows, then read related listings and project only committed assignments. |
| Job | `torrent_reuse_feed` | invoker, pending integration | **Remove** the independent reuse selector. The job remains unconnected pending shared reuse and conversion of outstanding work. |
| Job | `retention_cleanup` | bindings/maintenance, src/media/retention-execution | **Command** for device-scoped eviction. Check all owners again before unlink. |
| Job | `torrent_stewardship_collect` | bindings/maintenance, src/media/torrent-stewardship-worker | **Observation** of tracker health, seed time and custody. Decisions about removal and test cleanup go through the engine. |
| Job | `chapter_analysis` `cover_generation` `metadata_hydration` | bindings/library | **Service** for version-bound enrichment. Changed catalog evidence can be observed independently. |
| Job | `screen_issue_diagnosis` | bindings/diagnosis | **Service** for diagnosis. A trusted scoped report can trigger repair without this service. |
| Job | `tv_shadow_sync` `movie_shadow_sync` `tv_shadow_evaluate` `movie_shadow_evaluate` | bindings/sync | **Service** for isolated comparison. No authority over the live copy. |
| Operation | `dispatch-selected-copies` | copy-clock, operations | **Remove** independent admission. Preserve outstanding reuse receipts and route saved alternatives to the step. |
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
| JSON | `items.request` `items.upgrade` `items.reuse` `items.withdraw` | items | **Command** for generic items. Eliminate the separate execution path. |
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
| Both | `tvShadow.retry` `tvShadow.sync` `movieShadow.retry` `movieShadow.sync` `movieShadow.review` | shadow | **Service** for comparison and verdicts. |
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
| Asset access, publisher callbacks, transfer observation, restart and expired leases | `src/http/asset-actions`, `src/worker/publish-versions`, `src/media/transfer-manager`, `src/db/operation-jobs` | Save usage, receipts and physical facts. No new selection, readiness, destructive action or competing add. |
| Failure handling, copy dispatch and notices | `src/worker/failure`, `src/media/reuse-dispatch`, `src/notifications` | Existing delivery attempts can report results. Only a committed decision can authorize a new notice or attempt. |

## Current SQL writers

The inventory groups writes by source module. `packages/lifecycle` is the default directory. The audit includes the `lifecycle_` tables plus jobs, job executions and operations. Store functions may enforce constraints and persist changes. They cannot decide the next action. Registration and execution are part of the same ownership review.

| Kind | Current modules | Destination and obligation |
|---|---|---|
| Writer | `engine-journal` | Record one event ID per input, including decisions with no acquisition. The shared decision gateway commits each decision with its authorized changes and reservations. |
| Writer | `demand` `test-demands` | Apply actor, source, item and generation changes, preserving test isolation. |
| Writer | `attempts` `coordination` | Store attempts, owners, selections and handoffs. Remove autonomous arbitration. |
| Writer | `contributions` `releases` `rankings` | Save evidence and reproducible comparisons, including alternatives. |
| Writer | `inventory` `imports` | Apply file bindings and transfer observations. Protect unresolved imports. |
| Writer | `registration` `reuse` | Persist reserved targets, reuse bindings, obligations and receipts. |
| Writer | `publication-reviews` `versions` `selections` | Store private versions and exact proofs. Require the decision for every switch. |
| Writer | `evictions` `recoveries` `retirement` | Record the guarded device and repair decisions, including unknown effects. |
| Writer | `store` | Retain the shared event history. |
| Writer | `src/db/lifecycle/demand` `src/db/lifecycle/video-versions` `src/db/lifecycle/installation` | Only catalog identity links or installation markers. No second episode owner. |
| Writer | `src/db/job-records` `src/db/operations` | Host persists execution generation, lease and receipt. Retire old dispatch decisions after conversion. |

Use the writer checks alongside the stopped-step experiments. A single SQL writer can still have multiple callers making independent decisions.
