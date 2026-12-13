# Parallel recovery: TV packs and chapter analysis

**Decision:** advance the SQLite scheduler to a production-parity trial, not
a cutover. Across these experiments neither use case required general-purpose
function replay. They did require stable identities for work, bounded parallel
execution, an ownership check at commit, and a way to validate saved results.
Reflow already provides strong recovery. The argument for changing engines
is simpler ownership and upgrades, not fewer paid calls or proven lower latency.

This extends the [movie experiment](movie-execution-pilot.md) under
`test/fixtures`. No production scheduler, schema, network credentials or
feature flag changed. The only change in `src` exports four existing chapter
helpers so the pilot can use the real transcription pipeline without copying it.

## How it works

The same [scheduler](../test/fixtures/movie-machine/scheduler.ts) that ran
movies claims the parent operation. The two new handlers opt into lease
renewal. No second worker queue: [parts](../test/fixtures/parallel-pilot/lab.ts)
runs a bounded batch of siblings, commits each validated result in SQLite under
the parent's ownership token and waits for all siblings before propagating a
failure. Keys are run ID, kind of work and stable member index. Results are
discarded transactionally when the next stage no longer needs them. A heartbeat
test holds a stage past the original lease and checks another tick cannot steal it.

**TV.** The [season fixture](../test/fixtures/parallel-pilot/pack.ts) requests
eight episodes out of nine files, with one completed synthetic torrent. The
Reflow arm runs Podible's actual TV acquisition. The pilot uses explicit
attachment, inspection, adoption and publication stages. Both exercise the
shared registration, canonical storage, source identity checks, import plan
validation, movie quality policy, SQLite version records and real Plex view
links. The Plex double reads bytes from each server-visible path and checks
them against the episode ID. The pilot rechecks the original file identities
before trusting saved probes or file receipts.

- Kill after four of nine probes, then separately after four of eight requested
  files were adopted. No episode or version was active at either interruption.
  After recovery: one add, one seal, nine probes, one mapping, one version,
  eight correct files and one successful verification. No ninth episode.
- In a separate negative control, change a previously adopted member's
  timestamp without changing its length while the worker is dead. Both
  engines refuse to publish, before even contacting fake Plex.

**Chapters.** The [chapter fixture](../test/fixtures/parallel-pilot/chapters.ts)
uses one synthetic 165-minute asset, six production chunk plans, a companion
ebook and four synthetic chapter decisions. Real chunk caching, merging,
transcript publication and the final analysis handler run with local stand-ins
for audio extraction, the transcription API, EPUB parsing and judgment.
The Reflow arm uses artifact steps for the judgments. The pilot stores compact
decisions as child rows, but **does not add a second transcription journal**.
The filesystem cache is already keyed by the audio fingerprint and chunk
boundaries. Publication of the transcript pointer and advancement to curation
share one transaction. Curation runs against the saved transcript.

| Kill point | Transcription calls per complete run, either engine | Judgments | Repeated work |
| --- | ---: | ---: | --- |
| Three chunk files saved | 6 | 4 | None |
| Fourth response received, before saving it | 7 | 4 | One unsaved response |
| Two judgments saved | 6 | 4 | None |

The parent counts simulated provider calls outside both journals. It checks
the six words in order, all four chapter titles and timestamps, and stable
job/run identity. A returned answer not yet committed is not recoverable by
either engine. Avoiding that repeat requires an external idempotency or result
lookup contract. No real provider was contacted or billed.

## Measurements

Five local trials per combination of fault, engine and restart condition:
100 successful kill/restart runs on Bun 1.4.4. Each starts with fresh temporary
SQLite databases, cache and library. Medians in ms from spawning the replacement
worker to successful process exit, **excluding** intentional downtime. Immediate
means no artificial delay after checking interrupted state. Expired adds 750 ms
of downtime, longer than the 450 ms lease. Peak measured concurrency in every
trial was four probes or three simulated transcriptions respectively.

| Interruption | Immediate Reflow | Immediate pilot | Expired Reflow | Expired pilot |
| --- | ---: | ---: | ---: | ---: |
| TV: four probes saved | 635 | 532 | 349 | 257 |
| TV: four files adopted | 602 | 503 | 302 | 220 |
| Audio: three chunks saved | 615 | 490 | 294 | 261 |
| Audio: fourth response not saved | 613 | 455 | 302 | 252 |
| Chapters: two decisions saved | 554 | 484 | 250 | 206 |

These timings include process startup, scheduler cadence, local fixture delays
and shutdown. The pilot implements a narrower path; the expired-lease run
also shared the machine with the full test suite. Treat the numbers as a
recovery smoke test, not a forecast for Plex, a CPU benchmark, or an SLA.

### What survives a crash

Median rows / serialized payload bytes in the immediate-restart series.
Reflow counts step outputs; pilot counts the current cursor plus child values.

| Interruption | Reflow | Pilot |
| --- | ---: | ---: |
| TV probes | 16 / 5,350 | 5 / 2,732 |
| TV adoption | 24 / 8,936 | 5 / 6,632 |
| Saved transcription chunks | 7 / 1,469 | 1 / 79 |
| Unsaved response | 7 / 1,469 | 1 / 79 |
| Chapter judgments | 15 / 3,619 | 3 / 147 |

The 79-byte cursor is **not the transcript**. Both engines rely on files
outside these measurements. Domain tables, indexes, WAL, file artifacts and
audit history are excluded. Reflow may not have journaled all three chunks
at the instant their files are ready. Both can still use the cache.
The pilot drops intermediate results on success, so it loses detail that
Reflow retains. Keep a bounded history of meaningful events if adopting it.

## Limits and next decision

- This tests a single instant-complete pack with a fixed offer and one parent
  per run, not competing requests, upgrade rollback, daily feed routing, real
  transfer waits or multiple simultaneous parents. The TV handler deliberately
  fails rather than publish a partial or changed pack. It is not a second
  production implementation of all TV policy.
- Chapter inputs are synthetic and single-container. The test exercises
  parallel calls and a real cache, not accuracy, real costs, long provider
  timeouts or the full curation agent. Compact fixture verdicts fit in child
  rows. Keep real transcripts and large agent evidence in artifacts.
- Before cutover: share production handlers instead of duplicating policy;
  test conflicting workers, cancellation during actual sibling I/O and
  restart across a changed build; check invalidation on edited books and
  changed pack membership; rehearse migration of active jobs and rollback.
  Keep existing Reflow execution and history until those checks pass.

## Reproduce

From the repository root, after installing dependencies:

```sh
bun test test/integration/parallel-pilot.test.ts test/integration/movie-machine.test.ts
PODIBLE_PARALLEL_SAMPLES=5 bun test test/integration/parallel-pilot.test.ts
PODIBLE_PARALLEL_SAMPLES=5 PODIBLE_PILOT_EXPIRE_LEASE=1 bun test test/integration/parallel-pilot.test.ts
```

The [controller](../test/integration/parallel-pilot.test.ts) emits one JSON
object per measured sample when the sample count is set. The two source-change
controls are additional assertions, not benchmark samples.
