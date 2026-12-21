# Sharing and transfer metrics

Activity (`/ops`, administrators only) shows sharing totals, transfer speed,
historical charts, tracker totals, reuse outcomes and current downloads. Books,
movies and TV all come from the same `lifecycle_transfers` registry and collector.
Opening the page or scraping metrics never queries or controls the daemon.
The separate library inventory read stats registered canonical files, with eight
concurrent inspections, never a recursive directory walk.

## Collection and retention

- One recurring operation (`periodic:transfer-metrics`) samples Transmission
  every minute, in batches of 100, bounded at 10,000 registrations per collection.
  A restart resumes that schedule, not a queue of missed samples. Older
  collection jobs remain visible in history but cannot run again.
- Exact client identity, hash, ownership label and download directory are checked
  before counting telemetry. Book-specific ownership markers are checked too.
- Missing, stale, foreign or incomplete observations are unknown, not zero. A
  current aggregate requires a verified reading for every registered torrent.
  Charts break on unknown readings or gaps exceeding three sample intervals.
- SQLite migration 56 stores sanitized per-registration counters and snapshots.
  Minute samples last 24 hours; latest-sample-per-hour rollups last 90 days.
  Hourly speed points are sampled values, not hourly averages or maxima.
- Upload/download and seed-time counters accumulate observed deltas across client
  counter resets, and survive registry retirement. Initial values include earlier
  client lifetime activity; dates before instrumentation are not reconstructed.
- No existing torrents are rechecked, restarted, migrated or copied for metrics.

## Reading the numbers

**Logical seed size** sums complete actively seeding torrent sizes. The same
canonical payload can count multiple times. It is not physical disk usage.
Completion requires all torrent bytes verified, not just wanted-file progress.

**Seeding copies** counts active associations per observed owned content target.
Audio and ebook are separate book slots. A TV target is not an individual episode
or a payload file. Paused complete registrations are not seeding copies.

**Verified payload reused** records bytes already verified when a successful reuse
operation began. This is avoided payload acquisition, not a measurement of network
protocol overhead or physical disk savings. Sidecar and content-repair figures are
missing payload needed at that point, not retransmission-inclusive wire counters.
Old receipts without that accounting show unknown, not zero. Multi-file TV reuse
is shown separately; it is not labeled a proven complete-season quality upgrade.

**Reuse success** is successful completed reuse operations divided by terminal
attempts, including skipped/unsupported/failed attempts. Pending attempts are
excluded. This is not the proportion of the entire indexer catalog that matches.

**Cross-seed upload** is upload reported by cross-seeded registrations. We cannot
measure how much upload would otherwise have been missed. Likewise the client
ratio is not the tracker's credited account ratio, freeleech or bonus accounting.

**Tracker totals** use hostname-to-name mappings learned from the announce and
announce-list fields of metainfo fetched from a known indexer. This runs for book,
movie, TV and reuse acquisitions. All announce hosts in private metainfo are
aliases of its source; public multi-tracker metainfo does not establish identity.
The collector gradually replays the retained metainfo cache without new network
requests. A Prowlarr indexer keeps its identity when renamed, so old cache entries
cannot undo its newer label. Hosts sharing one name are grouped.
Mutable daemon tracker lists never establish a name. Legacy hosts without retained
metainfo keep their hostname until a later verified source supplies the evidence.
There is no manual naming UI or mutation API; old manual overrides are ignored.
Conflicting provider evidence leaves the hostname unnamed instead of guessing.
Only hostnames are persisted, never announce paths, passkeys or raw tracker error
text. Upload/download attribution is unknown for multi-tracker or changed-tracker
registrations rather than assigning their full counters to each tracker. Matching
display names never make multi-host traffic attributable. Stale per-tracker
seed-size/count/rate gauges are unknown, not zero. Seed
size and seed time can overlap between tracker totals. These are association
totals, not proof that a tracker credited the corresponding minimum seed time.
Historical group identity is the saved grouping at sample time; regrouping does
not rewrite old samples.

## API and Prometheus

Typed tRPC and existing JSON-RPC share the same admin methods:

```ts
transferMetrics.status({ hours?: 24 | 168 | 720 | 2160 })
transferMetrics.library({}) // published counts and canonical file allocation
```

## Dashboard and library inventory

Activity leads with published record counts and sharing outcomes. The counts
match the Grafana publication counters and do not measure files. Open **Disk
usage by media type** for independently measured counts and file allocation.
That measurement is separate from logical seeding, traffic and reuse. Books,
eBooks, audiobooks, movies, TV shows, seasons and episodes count available
published units, not wanted catalog entries. A season with any available episode
counts once. Multiple manifestations count once per book/format. Canonical
files deduplicate by device/inode across hardlinks and multi-episode files, both
per category and globally. Category rollups overlap and are not additive.

File size is the actual logical file length; on-disk size is `stat.blocks * 512`,
not an exclusive physical-block or reclaimable-byte measurement. Sparse allocation
can differ from logical size; reflink-shared extents cannot be measured exclusively
from stat. Pending downloads, obsolete versions, torrent sidecars and derived
caches are outside this published-library inventory. Missing or unreadable files
produce incomplete totals, never fabricated zero storage or healthy counts.

Tracker charts show multiple series on one shared scale with clickable legends,
numeric axes, a pointer/keyboard sample inspector and an optional vertical zoom.
Unchanged samples are explicitly labelled; unavailable historic speed observations
are gaps, not reconstructed zero rates. Tracker rates start with new collections.
Historical snapshots retain the grouping and attribution known at sample time.

`GET /metrics` exposes Prometheus text format. Use a dedicated Bearer token for
scraping: generate 32 random bytes as 64 hex characters, put the token in
Prometheus's private credentials file, and write the SHA-256 hex digest of the
token (no trailing newline in the input to the hash) to
`$CONFIG_DIR/metrics-token.sha256`. Podible reads the digest on demand, so an
atomic replacement rotates the credential without a restart. This token cannot
sign into Podible or call its RPCs. Existing admin sessions still work for
interactive access; anonymous requests return 401 and non-admins 403. Use HTTPS
or an isolated trusted network for scrapes. Keep the token out of dashboards,
URLs, and source control.

```yaml
scrape_configs:
  - job_name: podible
    scrape_interval: 60s
    scheme: https
    metrics_path: /metrics
    static_configs:
      - targets: [podible.example.com]
    authorization:
      type: Bearer
      credentials_file: /run/secrets/podible-metrics-token
```

Grafana uses the existing Prometheus data source and never needs the Podible
credential. Generate the dashboard JSON with
`bun run scripts/grafana-dashboard.ts <prometheus-datasource-uid>`, then import
or provision it in Grafana. Prometheus collects from the first successful scrape;
it does not replay the app's saved history. The endpoint reads the latest stored
transfer snapshot without rescanning torrent records. Library counts describe
published records, not a new verification of files or physical disk use. Some
categories overlap, so don't sum them. Suggested PromQL:

The Time to Plex panels use a durable histogram of successful movie and TV
publications. Download completion is Transmission's recorded completion time,
not the worker's next observation. A torrent that finished before the batch was
queued does not contribute to download latency. Reconciliation measures the
filesystem projection pass separately from Plex indexing. An empty percentile
means no qualifying samples, not instant completion. File handoff and proof
write timings remain available in Prometheus for deeper debugging, rather than
occupying the dashboard. Podible does not hash completed torrent payloads again.

The **AI usage and cost** row reports text agent and transcription calls made by
the job worker. Chapter analysis sums the curator and judge; transcription is
shown separately. Each turn of a tool-using agent counts separately. Text
estimates use reported tokens and standard global rates, including cache
discounts and the long-context premium. Transcription uses the duration reported
by Whisper at [$0.006 per audio minute](https://developers.openai.com/api/docs/models/whisper-1).
This is the uploaded, sped-up audio, including overlap, not the book runtime.
Cache hits make no call. Failed calls and missing usage are not assumed to be
free; internal SDK retries are not visible as separate calls. Image generation
and work before instrumentation are not included. Metrics persist across worker
restarts and contain only bounded workflow, API, and model labels, not prompts
or titles.

These are estimates, not OpenAI billing records. Responses and Decisions report
usage rather than a per-request dollar charge. The [organization Costs API](https://developers.openai.com/api/reference/resources/admin/subresources/organization/subresources/usage/methods/costs)
reports billed aggregates, not Podible's per-workflow attribution.

Book, movie, and TV selection and import can use Decisions first when local
evidence independently supports a bounded choice. Book selection requires one
exactly matching offer. Movie and single-episode TV selection can consider up to
12 screened offers when there is one policy winner. Imports require one
corroborated file. Ties, complex releases, and unsuccessful Decisions attempts
use the existing tool-using agents. The fast path does not replace file, quality,
or publication checks. Decisions usage feeds the same local rate-card estimate
(`api="decisions"`), not provider billing. Use
`podible_agent_acquisition_decisions_total` by `question` and `outcome` to track
accepted and escalated Decisions attempts. This counter does not count jobs
that went straight to Responses, so it is not a share of all acquisition work.

TV **feed routing** defaults to direct Responses for acquisition, retained-work
reuse, and backfill reuse. Decisions remains available for explicit replay
policies, not the TV feed default. See the [routing eval](tv-feed-routing-eval.md).
`podible_agent_feed_routing_default_info{question="tv_feed",policy="responses_only"}`
reports the default wired into the running build, not observed traffic, success,
or an explicit test/replay override. Older builds without this gauge require
inspection of their matcher default and call sites; an absent gauge does not
mean Decisions is active.

Both Decisions counters above and `podible_agent_feed_decisions_total` are
persisted cumulative history across policy changes and restarts. Feed outcomes
count offer checks, not API calls or failed acquisitions. An escalation means
the gate deferred to Responses, not that routing or acquisition failed. Reason
instrumentation was added after outcome instrumentation, so legacy reason sums
need not equal outcome totals. A lifetime escalation percentage cannot identify
the current route or establish a current cost failure. Keep historical counts;
do not reset them to hide the old policy.

Use a time window to measure actual TV feed activity and cost, separating APIs:

```promql
sum by (api) (increase(podible_agent_model_calls_total{workflow="tv-feed"}[24h]))
sum by (api) (increase(podible_agent_estimated_cost_usd_total{workflow="tv-feed"}[24h]))
sum by (api) (increase(podible_agent_usage_missing_total{workflow="tv-feed"}[24h]))
sum by (api) (increase(podible_agent_usage_unpriced_total{workflow="tv-feed"}[24h]))
```

Scope these to the intended Prometheus job/instance when monitoring multiple
deployments. A window spanning a policy change includes both policies. If using
an escalation rate, divide windowed escalations by windowed Decisions attempts
only when that denominator is positive; no Decisions activity means no rate,
not 0% escalation. A single SQLite counter snapshot has no recent cost/rate
window and must be labeled cumulative, not current spend or routing share.

| Panel | PromQL | Unit |
| --- | --- | --- |
| Logical seed size | `podible_seed_bytes` | bytes |
| Seed size by tracker | `sum by (tracker) (podible_tracker_seed_bytes)` | bytes |
| Seeding registrations | `podible_seeding_torrents` | short |
| Seeding copies | `podible_seeding_copies_per_content_target` | short |
| Upload/download | `podible_upload_bytes_per_second`, `podible_download_bytes_per_second` | bytes/sec |
| Cross-seed upload growth | `increase(podible_cross_seed_uploaded_bytes_total[24h])` | bytes |
| Reused payload | `podible_reuse_verified_bytes_total` | bytes |
| Sidecar payload | `podible_reuse_sidecar_payload_bytes_total` | bytes |
| Combined seed time | `podible_seed_seconds_total / 86400` | days |
| Telemetry availability | `podible_transfer_metrics_fresh` | boolean |

Unknown metrics are omitted, not exported as zero. Tracker/name labels are bounded;
titles, user IDs, hashes, file paths and torrent IDs are never metric labels.
Counters use `_total`, and quantities use bytes/seconds following the
[Prometheus instrumentation guidance](https://prometheus.io/docs/practices/instrumentation/)
and [naming conventions](https://prometheus.io/docs/practices/naming/).

## Verification

- Unit/integration coverage includes secret stripping, exact ownership, actual
  byte completion, paused copies, reset-aware counters, retired registrations,
  unknown legacy accounting, retention bounds, durable execution and auth.
- Chrome acceptance uses synthetic persisted history to exercise real RPC,
  chart controls, tracker renaming, Prometheus auth and mobile layout. It does
  not claim synthetic observations are live tracker verification.
- `test/lab/transfer-metrics-inner.ts` exercises real stable Transmission with
  synthetic movie, TV and ebook webseed transfers. It checks all three primary
  registrations, excludes a paused torrent and preserves counters through a
  daemon outage. This is a required normal-CD acceptance step, with no external
  network or production configuration.
- Native charts distinguish observations from outages. Production growth begins
  after normal CD deploys this instrumentation; this change does not backfill
  invented historical data.
