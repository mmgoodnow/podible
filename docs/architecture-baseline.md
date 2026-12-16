# Cyprus architecture baseline

Historical evidence only. The two-database Reflow commands below were
retired from main (last present in `38c191c3`). Do not run them against
the current installation. See the [current handoff and rollback notes](architecture-plan.md#production-handoff-2026-12-15-pacific).

Captured 2026-12-13 21:31:02 UTC on 3bddd46, schema 70. The seven-day window starts 2026-12-06 21:31:02 UTC. Compare another seven-day window after deployment, not moving averages or lifetime totals. This is **not** a quiesced cutover backup.

| Signal | Observations |
|---|---|
| SQLite | Application 4,901,818,368 bytes, execution 56,469,438,464 bytes in closed backups. History dominates storage. |
| Jobs created | 55,241. 55,197 completed, 43 failed (40 reuse, two TV feed matches, one book acquisition), one cancelled. No current generation above zero in that cohort; that does not measure internal retries. |
| Routine observations | 9,112 transfer metrics collections completed. There were also 9,350 movie request, 9,343 TV request, 9,162 TV shadow and 2,007 movie shadow jobs. These are counts by type, not counts eligible for deletion. Measure continued collection via sample times, not by requiring more jobs in Reflow. |
| Movies | 7 initial, 1 recovery, 4 upgrade jobs finished. Four initial acquisitions with publication timing receipts. Search completion does not imply a new version. |
| TV | Three recovery jobs finished with publication receipts. Two measured completion-to-ready intervals. |
| Books | Two audiobook and one ebook imports, one unsuccessful audiobook snatch. |
| Completion to Plex | Movies 72.970 s / 4 = 18.24 s mean. TV 36.924 s / 2 = 18.46 s mean. Insufficient sample for a tail claim. |
| Reuse | 227 intents created. 10 seeding / 187 decided (5.35%), 176 skipped, 1 unsupported, 40 without an outcome. Do not count those 40 as rejections. |
| AI | 34,367 model calls, $5.1832 estimated, five missing usage reports and zero unpriced. Not an invoice. |

## Production handoff

2026-12-14 16:04 UTC, 8a5d846, schema 72. The drained conversion accounted for all 329,523 outcomes (322,112 succeeded, 7,409 historical failures, two cancelled), with no pending commands. Integrity and foreign keys passed. Eleven TV versions and 33 receipts were converted; 16 missing proofs were not invented. The original databases are retained outside the running configuration. All 469 torrent identities and 402 seeding registrations were unchanged.

At 17:02 UTC, 299 of 299 new jobs across 17 kinds had completed. No new acquisition or import was demonstrated, and the only reuse decision was a skip. This is a startup check, not the seven-day comparison.

## How to compare

Pin read transactions on both databases using the SQLite backup API. Check the application's data version on one independent connection before and after pinning, and require an empty job outbox. For a real switch also **stop dispatch and drain running leases first**. Use private standalone copies, never live database paths. No media, network or provider credentials are required.

- Group jobs by creation date, type and current linked workflow status. Separately join acquisitions created in the window to acquisition_latency_receipts by media and acquisition ID. Count snatches by format and outcome. Late completions can change these cohorts.
- Count cross-seed:operation:* keys in app_state by createdAt and outcome.kind. Compare actual registrations, not suggested copies.
- For Prometheus counters subtract sum at the start from sum at the end, checking resets and changing labels first. No resets observed here. For podible_acquisition_latency_seconds_sum and _count use phase="complete_to_ready" grouped by media. For podible_agent_ use model_calls_total, estimated_cost_usd_total, usage_missing_total, usage_unpriced_total. Do not divide by publication receipts without a completion time.
- Snapshot-wide: 323,832 linked jobs, 7,179 historical failures, zero pending commands, one sleeping backfill, no other live work. The backfill had 77,936 journal steps, not 77,936 pending actions.

## Compare the soak

Use two **closed application backups** from the same installation. Record
the UTC times at which the snapshots were pinned, not when copying finished.

```sh
bun scripts/architecture-window.ts BEFORE.sqlite AFTER.sqlite START_UTC END_UTC
```

Use millisecond timestamps such as `2026-12-06T21:31:02.000Z`. The start is
inclusive and the end exclusive. Run on an equal-length pre/post window.
The tool cannot prove the supplied times are correct. It needs the preserved
installation identifier, but does not print it, model names or titles.

- Cost and completion-to-ready timing are differences of saved counters.
  A zero sample count yields a null mean. Declining or missing counters
  invalidate the comparison. Treat missing usage or unpriced calls separately.
- Screen cohorts count new acquisitions and how many have a publication
  receipt by the second snapshot. Not every acquisition should publish.
  Book cohorts count new snatches and their latest status. Reuse yield is
  seeding divided by decided, not all candidates.
- Keep the baseline worker status inventory and operational checks separate.
  This report cannot prove playback, demand, transfer ownership or data safety.
  Manually verify those against the actual services before retiring the journal.

## Offline handoff

The closed pair passed `scripts/rehearse-architecture.ts` in a network-disabled container. Applied schema 70 to 71 twice, then restored schema 70 into a separate directory. Integrity, foreign keys, protected-record digests, links, generation checks and aggregate outcomes matched. 466 media torrents, 1,821 managed files, 27 movie versions and 184 TV versions. 316,650 completed, 7,179 failed, two cancelled, one sleeping. No pending job commands or independent operations. The previous image was not started against this copy.

Run `bun scripts/rehearse-handoff.ts APP_BACKUP EXECUTION_BACKUP` alongside the integrity and rollback rehearsal in [the plan](architecture-plan.md). The isolated conversion of the sleeping backfill validated the request, generation, saved inventory and per-provider progress against the completed round. 75 of 141 scanned, 1,570 queued, 141,610 skipped, 66 waiting provider checks. The clock test refused an early claim, reopened SQLite, admitted exactly one owner for round 110 at 2026-12-14 03:13:51.001 UTC and rejected a competing claim. All 323,831 terminal jobs remained inert.

The same rehearsal copied 323,831 terminal jobs into a separate table in the disposable application copy. All 323,831 matched through the detached reader: identity, execution generation, status, attempts, timestamps, error and reuse failure classification. The check uses 500-row primary-key pages and compares an ordered digest without printing individual outcomes. It does not copy the entire replay log, exercise the live Activity endpoint, run a provider search or grant permission to start a second writer. Reject any other active workload until it has a tested converter or has drained. Recheck on the final frozen pair; never reuse these IDs or counts as migration inputs.

Run `bun scripts/rehearse-backfill.ts APP_BACKUP EXECUTION_BACKUP` for the stricter check with a simulated provider outage. On these same closed snapshots the converted worker reached 66 unavailable checks at the saved deadline and parked for round 111. No external service or old job status was requested. The completed, queued and skipped counts did not change. The simulation ran without network access. It does not exercise live credentials or prove performance under concurrent load.

## Baseline worker rollback

Run `bun scripts/check-worker-upgrade.ts` with commit `dfd14bd` available
locally. It builds the prior native-capable worker separately and exercises
interrupted movie operations in both directions. This is a compatibility
test for those operations, not permission to downgrade an arbitrary database.
Keep paired backups for legacy installations and reconcile any external effects.

Historical rehearsal (script available at `dfd14bd`):
`bun scripts/check-worker-rollback.ts` used revision `3bddd46` with synthetic
files and services.
It starts the baseline worker on schema 70, interrupts a pending upgrade at
Plex verification, and takes standalone backups of both stopped databases.
It applies current migrations, marks both databases, checkpoints the WAL,
quarantines both file families (including sidecars), and restores both backups.
Integrity, foreign keys, version and absence of the markers must agree before
the baseline worker can restart. The run retained its identity, made no extra
search, add or probe, and promoted the upgrade after verification.

This tests the baseline source with the installed dependencies, not a rollback of
the deployed container. No new worker performed external effects after the
snapshot. A real rollback after external writes requires reconciliation first.

## First production observation

Normal CD reached 54ab4da, schema 71. The leased collector wrote consecutive samples at 01:21:52, 01:23:03 and 01:24:04 UTC on December 14. No pending job commands, collection error or new per-minute Reflow jobs since startup. This checks the change of scheduling, not the seven-day outcome or the acquisition cutover. The disposable test databases have been removed; take a new matched backup before any switch.

Of the 40 reuse failures in the baseline, 37 received HTTP 429 through the indexer proxy and three received HTTP 500 fetching metainfo. These are proxy results, not proof of tracker rate limiting. In a later window 67 TV sync failures came from one approved request missing in Sonarr. The regression test now exercises moving past it and retrying after restart, without accepting a conflicting identity. Normal CD delivered the fix. After the last failure at 03:06:07 UTC on December 14, 156 consecutive TV sync jobs completed between 03:07:07 and 05:44:48. This confirms job recovery, not that every upstream request mapped to a title.

From 03:07 through 05:49 UTC, another 127 reuse jobs stopped at metadata retrieval: 114 HTTP 429 and 13 HTTP 500. The proxy's upstream cause remains unknown. Compare real requests (`metainfo_fetch`), blocked calls (`metainfo_deferred`), and completed registrations after rollout. Never count a hold as a successful reuse. The backfill subsequently finished scanning all 141 items with no scan errors; individual registrations have separate outcomes.

A follow-up from 05:49 through 06:30 UTC showed 41 completed TV syncs and
two completed chapter analyses, with 12 completed and six failed cross-seed
jobs. Three failures returned HTTP 429 and three HTTP 500. All six preceded
deployment of the shared proxy cooldown. They are not post-change samples.

At 06:49:50 UTC the running image was still 0dd552e, before the cooldown.
Lifetime reuse counters were 1,226 fetches, 428 failures, 96 cache hits and
zero deferrals. Between 06:30 and 06:49 UTC, 19 TV and 19 movie request syncs
completed; one new reuse attempt was skipped. Use a fresh counter reading at
deployment to avoid attributing older events to the new code.

## TV source history

Run `bun scripts/rehearse-tv-sources.ts APP_BACKUP EXECUTION_BACKUP` on closed backups. It writes only to a disposable app copy. Of 184 versions, 173 already carried a source. All 11 remaining versions had a single provable download attempt. Of the 31 other acquisitions linked to downloads but lacking a version, 15 had 33 completed source receipts. The other 16 had none; no proof was synthesized. The copy could read the converted evidence after closing the journal. This checks records, not the presence of files on disk. Live migration still requires the same checks on a frozen pair.

## Combined rehearsal

At 06:03:29 UTC on December 14, pinned a second pair after the backfill had
completed. Zero outstanding Reflow runs and zero job commands at capture. The
application and execution snapshots measured 4,918,722,560 and 56,954,523,648
bytes, respectively. This is a quiet read snapshot, not an outage or a final
cutover backup.

Ran the bundled `scripts/rehearse-handoff.ts` from 0dd552e in a network-disabled
container on Cyprus. Both snapshots were mounted read-only. On one temporary
copy, the converter recovered the same 11 TV versions and 33 receipts (16
without receipts), converted all 326,636 linked terminal jobs and activated
the SQLite reader. Foreign keys, quick check, all 326,636 detached records
and Activity matched, including 7,408 failures. No backfill was reopened.
This run exercises an empty queue. The earlier backfill test exercises a
sleeping queue. Neither proves a running external effect can be moved.

Do not run this conversion inline inside the worker's 60-second startup
timeout. Freeze writers first, prepare and verify a separate copy, then
switch while dispatch remains stopped. A new write to either source invalidates
the pair. The running application was not switched during these checks.

## Drain before taking final backups

At 08:02:53 UTC on December 14, Cyprus was running 23e6f3b on schema
71 after normal CD. The drain fence reported open, the cutover marker
was absent, transfer sampling had resumed and four newly created journal
jobs had completed since 08:02:07. This was not a scheduler cutover.
The schema 72 index migration was rehearsed separately on fixtures.

This is an **outage**, not a health check. Run only in an approved window,
with a single supervisor, no external writers or simultaneous CD update, and
a known-good image to resume. Use the running container's CONFIG_DIR.

1. Run `bun scripts/drain-worker.ts begin` inside the supervised container.
   New API requests receive 503. Scheduled work pauses while existing jobs
   (including sleepers) and copy dispatch finish. No work is cancelled.
   Transmission continues seeding. Check the supervisor log for blockers.
2. Wait for `bun scripts/drain-worker.ts status` to print **closed**. This
   requires the supervisor to observe a clean app exit after a second queue
   check. **unconfirmed** is not sufficient, even if HTTP has stopped. A
   crash, forced stop or long sleep can leave the fence in place. Never
   delete jobs to clear it. To abandon the attempt before changing any files,
   use `bun scripts/drain-worker.ts resume` and verify the old app is healthy.
3. Check there are no other writers. Capture **both** standalone SQLite
   backups via the backup API, including WAL contents. Verify and stage as
   below. The marker remains in CONFIG_DIR across container restarts. Do
   not point another instance at that directory, remove sidecars from a
   live database, or boot a build that does not honor the fence.
4. Only after separately verifying the installed files or restoring the
   original pair, run `bun scripts/drain-worker.ts resume`. This permits
   normal startup; **open** means the hold is released, not that the app
   is healthy. Verify service health, current transfer samples, expected
   scheduler ownership and the absence of duplicate external work.

The drain tool does not install anything. The process-level test in
`handoff-drain.test.ts` exercises closed backups, staging and a fresh
server in a separate directory. The Transmission acceptance lab additionally
checks supervisor shutdown confirmation, authenticated daemon access during
the hold, and the same daemon PID after resuming. This passed on Cyprus
using a disposable network-disabled container without host mounts. The live
service was not drained.

## Offline staging

Use `bun scripts/stage-handoff.ts APP_BACKUP EXECUTION_BACKUP NEW_DIRECTORY`
on two closed standalone backups of the same frozen installation. Stop all
writers (including the API) before capturing the final pair. Never supply
live database paths. Keep the originals together for rollback. Allow space
for two additional application copies, one in TMPDIR and one in the new
directory. The tool cannot establish simultaneous capture from file stamps.

The staging command rejects sidecars, changed inputs, outstanding commands,
linked or unlinked nonterminal journal work, running operations, scheduled
or waiting selected-copy dispatch, pending
publication and unfinished retention. Drain rather than dropping work. The
sleeping backfill exercise is available only in rehearsal mode. Staging
keeps the metrics timer and registration rowids, verifies history and Activity,
then reopens the standalone file, checks integrity and foreign keys and renames
it to `podible.sqlite` in the new directory. It never installs it or starts a worker.

Ran this separately on the second pair in the isolated container. The output
was 4,969,877,504 bytes. A separate read-only check found marker version 1,
319,225 succeeded, 7,408 failed, 3 cancelled, zero commands and zero journal
owner tokens. The two existing application operations remained done and
waiting respectively. The staged file is disposable, **not** a backup for
a later switch. Before any real switch verify the frozen pair and all
external effects again. Before enabling writes, rollback means restoring
both original databases with the matching build. After dispatch resumes,
stop and reconcile external changes first; restoring a stale pair can
repeat a download or lose requests.
