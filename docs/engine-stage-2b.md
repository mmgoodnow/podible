# Stage 2B · New episodes and later audiobook parts

This is a review of incremental discovery on the isolated integration
checkout. Compare it with [Stage 2A](engine-stage-2a.md), tree
`017479d147a5`. Keep the running service on its existing release. These
tests create disposable databases at schema revision 58.

## How soon can a download start?

Two tests begin with a real season request and an empty search. The job
is sleeping until its next search. At 1,000 ms on the test clock, a clear
episode and an ambiguous title arrive by authenticated push or RSS.
A different indexer is already reading a page and cannot return.

1. Leave the clock frozen. Let the ordinary worker process the new offers.
   The download client must accept the clear episode after one file list
   and one add. The ambiguous title cannot trigger either operation.
2. Kill the worker after the client accepts the add, before its reply is
   saved. The episode must still be private. Release the slow indexer,
   advance past the lost lease and restart.
3. Check the existing client registration, verified publication and queued
   notice. Repeat the offer from a second provider. Both receipt records
   must survive, with one transfer, one active version and one notice.
   A separate run offers a future episode and must produce no add.

The tests also record elapsed time outside the frozen clock. They start at
submission of the push request or return of the first RSS page and stop at
the simulated client's acceptance. This includes starting a local worker
process. It excludes time from the original release announcement until
Podible receives it. The frozen clock checks whether waiting is required.
It does not measure actual latency.

## Other intervening work

| What is still happening | What the test checks |
| --- | --- |
| The same job is searching for the episode | A second tick of the same dispatcher delivers the push to the running job. The client accepts it while the search is blocked. When the old search returns another eligible release, it cannot cause a second add. |
| Episode 1 is halfway through its download | Deliver a repeat of 1 followed by 2, both as separate pushes and on one RSS page. Episode 2 starts at receipt, before episode 1 finishes or its next status check runs. The original deadline stays intact. Both episodes become available after verification. |
| A movie feed has another page | A wanted release on page 1 is assigned while page 2 is held. Rate limiting on page 2 leaves the previous cursor intact. The pending assignment remains after reopening SQLite. This test ends at assignment. |
| A listener is playing parts 1–3 | The scheduler polls RSS. Part 4 extends the same stream after a lost add reply. A second source causes no extra download. No new library request or title search triggers the extension. |
| Part 5 arrives before part 4 | The old stream stays intact. A different performance cannot fill the gap. The next feed page supplies the correct 4 before the scheduled search and the same job publishes 1–5. |
| The listener has withdrawn | The inbox keeps the release. Its arrival creates no job or transfer. The three original files remain. |

## Architecture review

The inbox retains provider entries and first receipt times. Feed matching
uses the registered deterministic reader to identify relevant live demand.
A durable row connects each assigned inbox entry to its owner. The owner's
journal records the exact set consumed on each turn. Reopening SQLite can
therefore recover a delivery that arrived before the owner ran.

A signal can wake an outstanding title search on the same database connection.
The signal alone authorizes nothing. A committed assignment must still
exist, and a lease change or rollback cannot transfer that signal to a new
worker. Other consumers can keep using a shared HTTP request. The interrupted
job saves the feed origin and stops using the late search result.

The engine controls inspection, selection, capacity checks, adds,
reconciliation and publication. A batch may include earlier listings for
context without waiting for new ones. Independent transfers retain separate
polls, and capacity checks include unfinished bytes. A partially downloaded
recording cannot be split into independent episode requests.

## Limits

- Models are disabled in the worker demonstrations. A separate engine test
  holds a search and an optional assistance request open in the saved state.
  Live model enrichment remains untested.
- Another job may retry a delivery after one second if the same owner is
  committing a change it cannot interrupt, or if the delivery would exceed
  100 pending rows. Sustained load and large catalogs remain unmeasured.
- The fast path concerns download start. Publication of independent episodes
  within the same active group can still wait for the other transfers.
- Existing library conversion, local file rescans, reuse, retirement and the
  full [acceptance plan](engine-acceptance.md) remain separate work. The new
  checks supplement the existing requirements. They do not replace old proofs.

## Reproduce

Use Bun 1.4.4, frozen dependencies, FFmpeg and ffprobe. Stage the intended
tree first and keep the checkout unchanged for the entire measurement.

```sh
tree=$(git write-tree)
bun run check:db-types
bun run acceptance:plan
bun scripts/stage-0b/architecture/check.ts --static-gate --verbose
STAGE1_CAPTURE="$PWD/tmp/proof/$tree" bun run acceptance:stage2b
bun check
bun run acceptance
```

The Stage 2B command includes the existing indexer integration suite. Keep
its failures visible. For comparison, the same 32 indexer tests on the
archived Stage 2A tree reported 25 passes and seven failures. Compare by
test name so a new failure cannot be hidden by fixing an unrelated one.

Review the two `S02.push` and `S02.rss` captures alongside the search,
adjacent episode and audiobook runs. Each includes an external call log and
the observed state. Replay uses a fresh process with readers, providers,
models and network access blocked. External catalogs, indexers, the
download client and Plex are simulated. The server, worker, SQLite and
temporary media files are real. Notifications remain queued.
