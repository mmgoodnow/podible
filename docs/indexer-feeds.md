# Shared Indexers And RSS

Books, movies, and TV share `src/media/indexer-gateway.ts`: discovery, bounded XML
reads, normalized Torznab results, coalescing, and provider-wide cooldowns.
RSS requests use `t=search` without a title query, scoped to movie, TV, audiobook,
or ebook categories (2000, 5000, 3030, and 7020 respectively, with configured book
category overrides preserved).
RSS capability is independent of interactive-search capability. Secrets and raw
download URLs stay server-side.

## Intake And Recovery

### Optional autobrr push intake

For autobrr v1.90.0, set these variables on Podible (no filter or manually
configured notification in autobrr is needed):

| Variable | Value |
| --- | --- |
| `AUTOBRR_URL` | autobrr base URL, reachable from Podible; include its base path if set |
| `AUTOBRR_API_KEY` | API key created in autobrr |
| `AUTOBRR_PODIBLE_URL` | Podible base URL reachable from autobrr, ideally over a private network or HTTPS |
| `AUTOBRR_DOWNLOAD_ORIGINS` | Optional comma-separated additional exact torrent download origins, e.g. `https://tracker.example` |

Configure and enable autobrr's upstream indexers separately. IRC networks must
authenticate and actually monitor their announce channels, including any
tracker-required NickServ registration, nick grouping, or invitation. Podible
does not create IRC accounts or grant channel access. A connected network is not
proof that its announce channel is working; inspect channel monitoring and last
announce in `Settings > IRC`. See autobrr's [indexer setup](https://autobrr.com/configuration/indexers)
and [IRC setup](https://autobrr.com/configuration/irc).

Podible also derives trusted download origins from enabled torrent indexers'
configured `baseUrl` fields in the authenticated Prowlarr API. Each exact origin
is bound to its unambiguous configured indexer name or definition name (ignoring
case and surrounding whitespace), not shared with unrelated providers. Suggested
URLs, webhook-supplied origins, and domain suffixes never grant trust. Discovery
uses the existing server-side Prowlarr settings; no additional credential is needed.
Discovery is cached for one minute, coalesces concurrent refreshes, and runs with
webhook reconciliation, never on ingress. Derived trust expires six minutes after
discovery; cache hits do not extend that deadline. Failed refreshes clear derived
trust and retry after a one-minute cooldown. Rotating or removing Prowlarr settings
discards old trust at the next reconciliation, even with discovery in flight.
Explicit origins remain usable independently and apply across providers.

Discovery only requests the configured Prowlarr API, never tracker URLs. Requests
do not follow redirects, have a 20-second timeout each, and stop reading responses
at 8 MiB. They are cancelled on server shutdown. Ambiguous provider aliases and
duplicate or invalid `baseUrl` fields grant no automatic trust.

The allowlist applies to the torrent download URL, not the autobrr API URL or
the IRC server. A Torznab canary may download through Prowlarr, while IRC uses the
tracker directly. When a direct origin matches that provider's configured
Prowlarr `baseUrl`, it is authorized automatically. If it differs (for example,
an API subdomain versus the torrent-download host), add the trusted exact origin
explicitly, preserving any needed Prowlarr origin. Do not disable origin checks
or follow redirects to work around this distinction.

Podible registers a global New Release notification on startup and periodically
reconciles it. It derives a separate callback token from the API key. API key
rotation updates the same notification. If the callback URL changes or the
integration is removed, delete the old Podible notification in autobrr.

Pushes enter the normal release inbox and matching pipeline without moving RSS
checkpoints. Duplicate deliveries from the same autobrr indexer are deduplicated;
RSS remains active at its normal cadence to catch missed pushes. Some providers
use different release IDs in the two transports, so the same offer can be
evaluated again when it arrives via RSS. Unrecognized categories, unsupported
protocols, unlisted download origins, and metainfo redirects are left to RSS.
Registration failures are logged and retried without blocking RSS.

When pushes appear silent, check each stage independently:

1. In autobrr, verify the channel is monitoring and its last announce advances,
   or that an intended feed is enabled and its last run advances. A disabled
   manual canary is not a continuous announcement source. IRC numeric 473 means
   the channel is invite-only; resolve tracker authorization rather than changing
   the Podible webhook.
2. Verify the enabled Podible notification has `RELEASE_NEW`, `POST`, the expected
   callback URL, and the current derived authorization header. Compare tokens
   inside the server process; never print credentials or raw release payloads.
3. Compare the source's name and actual download origin with its enabled Prowlarr
   indexer's name/definition and `baseUrl`, or with `AUTOBRR_DOWNLOAD_ORIGINS`.
   Successful canary receipts do not establish that IRC's origins are allowed.
   Prowlarr changes are picked up during reconciliation; explicit environment
   changes require the normal coordinated app rollout.
4. Verify new `release_inbox` rows with `feed_id LIKE 'autobrr:%'`, using counts
   and `first_seen_at` timestamps rather than stored payloads. A webhook `204`
   can also mean an ignored origin, category, protocol, or payload; registration
   success and HTTP success alone do not establish ingestion. Autobrr does not
   necessarily save releases without active filters, so its empty release
   history alone is not evidence of absent announces.

### RSS polling and catch-up

With Prowlarr or configured Torznab sources and library items present, the worker
polls applicable feeds every 15 minutes. It does not periodically search each title.
Prowlarr discovery selects enabled torrent indexers with the requested category
and RSS capability; search-only indexers are not silently treated as feed sources.
Initial requests, explicit retry/upgrade checks, and the existing failure-recovery
paths may still perform targeted searches. Hourly movie reconciliation only
repairs managed views and pending publication.

Migration 42 adds provider feed checkpoints, a release inbox, and per-item
consideration receipts. A fresh feed consumes one current page. Subsequent polls
page back to the previous head, at most 10 pages of 100 items per provider.
The available provider history may be shorter. A missing boundary is recorded
as a persistent coverage gap, not a successful claim of complete coverage or a
trigger for library-wide searches. Historical gaps are backend diagnostics, not
permanent Activity/Connections alerts or a reason to rank a provider as unhealthy.

Migration 54 adds `indexer_feeds.gap_diagnostics_json`. New gaps atomically record
the paging stop reason (available history ended, pagination unsupported, repeated
page head, or the 10-page budget exhausted), pages/entries/distinct entries,
expected checkpoint count, reported total, pagination capability, and the previous
successful/attempted poll times with a preceding-failure flag. These are observed
conditions, not proof that entries were deleted or a provider was down throughout
the interval. Publication dates do not establish overlap.

`gap_since` retains the first historical warning; diagnostics describe the latest
observed gap using their own `detectedAt`. Successful later overlap retains that
historical evidence. Older gaps without diagnostics have an unknown cause.
Failed pages do not write a new gap diagnosis or advance the checkpoint. The
admin feed RPC exposes validated diagnostics, never provider URLs or credentials.
Connections deliberately omits historical gap counts, badges, warnings, and
expanded gap details. Current poll errors, cooldowns, unknown observations, and
retry times remain visible. Inspect `indexerFeeds.status` when investigating feed
history; hiding a non-actionable warning never clears its persisted evidence.

Activity > Release feed shows the retained inbox, newest receipt first. The
media filter describes the feed that produced each row. Recorded match counts
show acquisition considerations, not downloads or successful imports. An empty
count is not a rejection and does not rule out cross-seed activity. This view
does not include unsupported categories or the full tracker firehose. It
exposes only bounded display text and never returns the stored payload or
fetch URL.

A failed page does not advance the head or commit a partial batch. Other
providers continue. Provider retry times survive restart. Inserting new inbox
entries, advancing the feed checkpoint, and creating matching jobs/outbox commands
are one synchronous SQLite transaction. Replays deduplicate by feed, provider
release identity, and meaningful content changes; changing seeder counts alone
does not create new work. Stale replay cannot rewind a newer head.

Expected provider failures are checkpointed **inside** each durable page step as
discriminated `{ kind: "success", page }` or `{ kind: "failure", failure }`
results. An `IndexerError` must not escape into Reflow's generic step retry/error
serialization before the feed can isolate it. Failure results contain only the
gateway's safe metadata, never the Error object, cause, request URL, or upstream
response body. Previously completed bare-page checkpoints remain replayable.

A failed page discards all buffered pages for that feed, records its safe health
and retry time in a separate durable step, and continues with the other
providers/media. The sync job does not sleep or fail merely because a provider is
unavailable or rejects its credentials. The next poll skips feeds whose persisted
retry time has not arrived; due feeds can try again. Gateway cooldowns also apply
across a provider's categories. HTTP 429 from Prowlarr does **not** establish actual
upstream rate limiting, and a reported cooldown does not establish its cause.
Cancellation, lost execution ownership, changed indexer configuration, unexpected
programming errors, and storage/checkpoint failures still abort the operation;
they are not converted into provider downtime or successful empty feeds.

## Shared identity before dispatch

New movie, TV, audio and ebook batches carry `shareIdentity: 1`. The initial job
matches wanted items, then durably enqueues `torrent_reuse_feed` **before**
dispatching acquisitions or waiting on active ones. The job ID deduplicates
the handoff even if the worker dies between commit and checkpoint. A transient
matcher failure sleeps and retries; a permanent identification failure needs
the failed matching job retried. Neither failure is a negative result.

The handoff contains an ordered batch fingerprint, hashed item identities
and matched inbox IDs, not raw model output, URLs or reasons. An empty list means
checked but not matched. Absent items (including retained-only titles) still
get matched. Changes to catalog identity invalidate that item; changed
release evidence or matcher version invalidates the batch. The reuse worker
checks file availability independently. This is not permission to seed.

The saved field `byTarget` retains its original name for replay compatibility.
Old batches without the marker already have separate reuse jobs. Preserve their
step names and do not emit another job. New TV batches route series and
wanted episodes together. A reuse-only match never triggers acquisition.
The receipt covers series identity only, not episode coverage. Changed
requests still require an episode rematch; retained-only shows get a separate
series lookup. See [media core](media-core.md).

## Movie Consumption

The feed matcher uses the existing agent credential/model to route batches to
potentially matching wanted movies. It is deliberately broad and does not use
quality/title heuristics to suppress uncertain editions before the normal agent
can inspect them. It receives title/catalog identity attributes, not download
URLs or arbitrary release descriptions. Projected fields are bounded, and oversized
batches split to stay within 32 KiB of serialized input without dropping pairs.

Matched candidates run through normal semantic selection, metainfo validation,
download, probing, quality policy, and Plex verification. Ordinary RSS evaluation
does not launch per-title searches. An actual stalled or invalid download can
trigger bounded replacement searches after its feed candidates are exhausted.
Equal/worse releases keep the current movie without searching; eligible
improvements follow the item's quality policy. Busy items wait durably
rather than lose candidates.
Receipts are scoped to release, item, policy and version revision, with a causal
matching-job receipt to prevent replay from dispatching again after promotion.
Queuing the acquisition and its receipts is atomic. Selection/import explanations remain on
the acquisition, and routing explanations on the consideration association.

## Book Consumption

`BookFeedMatcher` uses the shared agent model/key to route audio and ebook inbox
entries against books missing that media. It performs broad semantic matching,
without a title-regex prefilter. Inputs contain bounded title/author/media and
identity attributes, not download URLs, API keys or arbitrary descriptions.
Oversized inputs split at 32 KiB of serialized UTF-8 JSON while preserving every
item/release pair. Unknown indices, cross-media matches, and empty evidence
are rejected before any acquisition is queued.

Books have no automatic edition-upgrade policy. Existing playable/downloadable
media is excluded from routing, checked again at dispatch, and checked again
before RSS acquisition/snatching. Books missing the other media remain eligible.
No existing manifestation, asset, download or file is removed or replaced.

`book_feed_match` queues ordinary `acquire` jobs with server-owned
`feedCandidateIds`, not client-authored torrent URLs. Queuing and consideration
receipts commit together. Receipts use `target_kind=book:audio` or `book:ebook`,
a revision of real catalog/media state plus edition preferences, and the causal
matching-job ID. Replaying a dispatched match cannot queue it again after import
or a preference change. An active acquisition/download/import for the same media
causes a durable wait, followed by a fresh readiness check, rather than dropping
candidates. An ebook-only outage does not hold up audio (an acquisition with
absent/empty media requests both formats).

The feed path resolves current inbox payloads, reuses `selectSearchCandidates`
for evidence-backed edition selection and ordered multipart groups, then uses
`runSnatchGroup`. Selected inbox IDs are checkpointed with the decision so current
URLs can be resolved again after selection or replay, immediately before snatching.
Initial readiness and pre-group eligibility are durable checkpoints. Once an owned
multipart group starts, replay completes its remaining parts even if its first
container has already imported and made the book appear ready.
Routing reasons remain on consideration associations and join selection reasons
on the manifestation's existing selection note. Failed-release exclusions are
forwarded to normal selection. A failed content hash stays excluded. A known
different hash can be reconsidered when a provider reuses the failed GUID and/or
download URL; snatching still validates the actual metainfo identity.

## Search and Metainfo Traffic

Automatic searches and cross-seed backfills use the existing agent key to plan a
primary title query and one optional alias. The gateway prefers a catalog ID
when the provider advertises support, using only catalog-backed numbering for
scoped TV searches. An empty ID search can fall back to the primary text query;
an empty text-only search can try the alias. Provider errors do not trigger
alternate requests. Backfill requests one page of 50 results by default, or
fewer if the provider advertises a lower maximum.

Inspection, acquisition and cross-seeding share cached metainfo for the same
provider listing and exact download URL. Entries without an advertised infohash
expire 30 minutes after fetch. Entries pinned to a verified hash have no age
limit. Confirmed nukes, already-owned identities and unsupported client
operations are skipped before downloading metainfo.

Passkey and announce domain changes are picked up automatically from ordinary
metainfo fetches. A changed complete announce list must agree across two
distinct infohashes from the same provider before background stewardship
rewrites cached metainfo and matching Podible-owned Transmission registrations.
This does not send extra indexer requests, re-add torrents, or recheck files.
An exact previously observed tracker list is required; a hostname alone is
not evidence of ownership. Known retired lists are also replaced when a
checkpointed acquisition is about to register a torrent. If a provider is
idle, rotation waits for new metainfo. Podible cannot update the credentials
in the upstream indexer itself.

For a manual recovery, `bun run rotate:tracker-announces --provider "Exact provider name"`
still previews the newest cached list, and `--apply` applies it. Use this
override only after verifying the donor fetch time and while acquisitions
for that provider are idle. Neither path prints credentials.

The admin metrics endpoint reports `podible_indexer_traffic_total` by purpose
and event. Only wire requests count as `search_id`, `search_text` or
`metainfo_fetch`; cache hits, joined requests, failures and prefetch skips are
separate counters. The reuse bucket includes RSS and other reuse triggers as
well as backfill, so it is not an exact measure of snatches per backfill search.

New matched releases are pooled with earlier considered evidence for that book
and media (up to 1,000 recent IDs, prioritizing the current batch). Thus a part
rejected because its companion was missing can be reconsidered when that companion
arrives in a later poll. Only the new unseen releases get new receipts; earlier
considerations retain their original acquisition/reason associations. The selector
is instructed not to acquire a known incomplete multipart edition.

Neither an empty routing result nor an edition rejection triggers a title search.
Initial/explicit acquisition is unchanged, and a real later download/import
failure may use the existing event-driven reacquisition path. This changes book
candidate intake, not the book content/view layout.

## Administration

Movie sync includes feed health, persisted coverage warnings, latest ingestion
and matching operations, and **Poll feeds now**. Admin-only JSON-RPC and typed
tRPC expose `indexerFeeds.status({})` and `indexerFeeds.sync({})`. Neither accepts
client-authored indexer URLs or returns credentials/download payloads.

## Typed Persistence

The new inbox repository uses Kysely only to compile SQL. `typedGet`, `typedAll`
and `typedRun` execute on the caller's existing synchronous `bun:sqlite`
connection and preserve transaction ownership. SQLite scalar values are not
silently converted into JSON, dates, booleans or domain enums; Zod validates
stored payloads.

`bun run generate:db-types` generates `src/db/schema.ts` from a fresh in-memory
installation. The primary compiler sees only physical tables. A second empty
database supplies the few pre-cutover types still needed by legacy adapters.
CI runs `bun run check:db-types` to detect drift without editing files.
Neither command opens production data.

## Verification

Run `bun test`, `bun run check:db-types`, `bun run typecheck`, `bun run build`,
`bun run validate:runtime-scripts` and the four browser acceptance scripts.
RSS acceptance uses synthetic upstream/agent/torrent/Plex seams with actual
SQLite, outbox, Reflow and filesystem logic. Book tests additionally cover
category-scoped audio/ebook intake, missing-only dispatch, receipt rollback and
replay, busy-item waits, URL rotation during selection, and a search-free ebook
snatch/import. This is not a claim of production
RSS matching accuracy or a new live upgrade canary. See
[upgrade acceptance boundaries](movie-upgrade-validation.md).

Focused feed-isolation checks:

```sh
bun test test/unit/indexer-feeds.test.ts test/unit/indexer-durability.test.ts test/unit/indexer-gateway.test.ts test/integration/indexer-feeds.test.ts test/integration/indexer-feeds-rpc.test.ts test/integration/book-feeds.test.ts test/integration/book-feed-scheduling.test.ts
bun run typecheck
```

The feed tests use the real SQLite Reflow journal to exercise provider cooldowns,
HTTP 429/503/403 isolation across movie/TV/audio/ebook, later-page failures without
partial ingestion, storage failure/restart/retry, cached-page replay, persisted
retry times with a fresh gateway, and eventual recovery. They also verify fatal
programming/configuration changes, in-flight cancellation, and that sensitive
upstream error bodies never reach failure checkpoints, health, or logs. Typed
source injection owns all four media (return `[]` for unwanted media), including
TV, so fixtures never fall back to real discovery. The legacy no-argument source
injection remains movie-only.

Wire behavior follows [Torznab/Newznab pagination and empty-query search](https://torznab.github.io/spec-1.3-draft/external/newznab/api.html)
and [Prowlarr's RSS/search/pagination capabilities](https://github.com/Prowlarr/Prowlarr/blob/develop/src/Prowlarr.Api.V1/Indexers/IndexerResource.cs).
