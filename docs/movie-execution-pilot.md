# Movie execution pilot: stored stages vs. Reflow

**Recommendation:** keep Reflow in production. Continue the experiment with a
multi-episode acquisition before deciding whether to replace it. The movie
pilot demonstrates recovery without replay and makes the current operation
much easier to inspect. It does not demonstrate parity with a general worker.

## What ran

Both workers use the same [acceptance harness](../test/integration/movie-upgrade-acceptance.test.ts):
authenticated JSON-RPC, temporary file-backed SQLite, real movie requests and
quality policy, real library files and Plex view links, and a child process
that can be killed without warning. The indexer, decider, probe, torrent daemon
and Plex are synthetic. The simulated daemon survives the worker. The Plex
double reads the actual bytes through the expected link before returning a
verdict. No credentials, production media, model calls, or live services are needed.

The pilot exists only under `test/fixtures`. It rejects non-fixture clients.
There is no production switch, migration, or conversion of existing Reflow runs.

## The difference

[Reflow](../src/worker/execution.ts) restarts the function and supplies the
results of previously completed steps. The [pilot scheduler](../test/fixtures/movie-machine/scheduler.ts)
claims one transition at a time. It validates the saved state, calls one
[handler](../test/fixtures/movie-machine/advance.ts) and writes just what
the next handler needs. It does not use earlier checkpoint names for recovery.
The labels shared with Reflow are fault-injection hooks only.

    start -> search -> select -> prepare -> attach -> download
                ^                                   |
                |---- excluded / stalled -----------|
                                                    v
                                done <- publish <- import <- inspect

The operation can finish without a replacement. A failed or equal-quality
candidate cannot displace the working movie. While waiting for Plex, a
restart requires the candidate version ID, prior selection and configuration
guard, attempt context and check count, not the earlier search or metainfo.

- **Database changes:** the import transaction records the version, binds
  its source and advances to publication together. A thrown commit rolls
  back the domain write and cursor. Job IDs and the existing request API
  stay intact through a small journal-reader adapter. The pilot still
  consumes Podible's existing job commands and execution links in the same
  database, rather than implementing a new public job API.
- **External calls:** the attach stage persists the metainfo and derives a
  stable directory before registration. The daemon may see the add twice
  if the first acknowledgement was lost. The tests require one transfer
  per hash, not exactly one call. Publication checks the exact paths before
  promotion. If the version is already active after a crash, the handler
  finishes link cleanup without promoting again.
- **Waits:** a due time releases the worker between inspections. A signal
  counter prevents the next wait from hiding a wake during inspection.
  Scheduler tests exercise signal races; the movie comparison uses timed
  waits for both workers, not real Plex or Transmission event subscriptions.
- **Ownership:** each claim gets a new token. A stale or cancelled claim
  cannot commit. This does not undo external effects that already happened.

## Results

Local Bun 1.4.4, seven pairs, alternating order, fresh database per worker.
Each worker acquired an initial movie, attempted a better version, received
a negative Plex check, was killed, restarted, and successfully published the
upgrade. Medians in milliseconds, with observed ranges:

| Interval | Reflow | Pilot |
| --- | ---: | ---: |
| Initial request to visible success | 395 (389-407) | 79 (57-93) |
| Upgrade search to first Plex verdict | 55 (47-62) | 34 (24-36) |
| Spawn replacement worker to visible success | 298 (280-602) | 264 (239-304) |

These are fixture timings, **not** estimates of download-to-Plex latency.
Reflow starts with a 300 ms scheduler interval; the pilot drains immediately
runnable transitions and checks again after 10 ms. The harness polls RPC
roughly every 20 ms. The middle interval removes initial dispatch but still
includes synthetic I/O, checkpoint hooks and waits. The pilot also does less
work. The restart ranges overlap. Do not infer a fivefold runtime speedup.

To isolate the growth of execution history, the benchmark also counts
`workflow_steps` rows and bytes of their serialized outputs versus
`pilot_runs` rows and bytes of their serialized state, just for the upgrade:

| Recovery point | Reflow rows / bytes | Pilot rows / bytes |
| --- | ---: | ---: |
| First negative Plex check | 22 / 3,352 | 1 / 527 |
| Twentieth negative check (one additional pair) | 60 / 3,523 | 1 / 528 |
| Finished, after one negative check | 26 / 3,416 | 1 / 16 |

These are **not total database sizes**. They exclude metadata, input,
indexes, WAL, domain rows and files. Each extra check added two Reflow
rows (wait and check) but little payload. The pilot overwrites its cursor.
After success it retains only a done marker in that field. Domain events
remain, but the detailed execution history is gone. For production, keep a
bounded audit trail of meaningful transitions and failures, not every poll.

## Verification and limits

Both implementations face the same assertions for stalled replacement,
Plex rejection, reconciliation, withdrawal, repeated/equal upgrades and
SIGKILL immediately after daemon acceptance, after attachment and while
awaiting Plex. The pilot also takes SIGKILL after version commit and between
promotion and cleanup. Separate [scheduler tests](../test/integration/movie-machine.test.ts)
cover rollback/retry, cancellation, takeover, early/late wake and timeout.
The existing old-worker upgrade harness remains Reflow-to-Reflow only.

The pilot's scheduler is 166 lines and its movie handler 406. The current
execution wrapper is 557 lines and movie acquisition 589, but those are
**not equivalent scopes**. The pilot serializes work, has a fixed lease
without renewal, retries at stage granularity, and doesn't implement resource
lanes, the full Activity contract, live event wiring, network outage policy,
manual/feed selection, nuke repair, cross-seed follow-up, canonical prefill,
or parallel paid work. A crash can repeat work within one stage. The fixture
deliberately duplicates some orchestration to leave production untouched;
do not maintain two copies of movie policy if this graduates.

Next experiment: interrupt a TV pack after some episodes have imported.
Require bounded concurrency, lease renewal, independent per-file progress,
safe cancellation and one shared transfer. Demonstrate that restarting with
a changed earlier stage doesn't repeat selection or paid inspection. If that
requires rebuilding ordered function replay, prefer improving Reflow instead.

## Reproduce

Run from the repository root after installing dependencies. The opt-in
benchmark prints one JSON object per sample; compare each engine's median.

```sh
bun test test/integration/movie-machine.test.ts test/integration/movie-upgrade-acceptance.test.ts
PODIBLE_MOVIE_SAMPLES=7 bun test test/integration/movie-upgrade-acceptance.test.ts -t 'paired movie benchmark'
PODIBLE_MOVIE_SAMPLES=1 PODIBLE_MOVIE_CHECKS=20 bun test test/integration/movie-upgrade-acceptance.test.ts -t 'paired movie benchmark'
bun run scripts/check-worker-upgrade.ts
```
