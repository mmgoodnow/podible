# Application architecture: acceptance contract

Podible runs as one service with one SQLite database. Application operations
decide what people can request, play or safely remove. The endpoints and
background handlers call those operations. [History](http://127.0.0.1:8765/#application)
tracks the measured state of each commit. Production rollout is separate.

The [contract](../scripts/history/application-contract.json) is the source of
truth for 18 application checks and five simplification checks, their exact
Bun test names, required zero counts and net application size limit.
The architect delegates whole slices: take a real entry point through its
decision and effects to the result people see, including what must not happen
on failure. A phase is complete only when all its checks pass together.

| Phase | Question the evidence must answer |
| --- | --- |
| A1 Application ownership | Do clients, webhooks, live streams and scheduled work use the same decisions, even when Seerr and a viewer ask twice? |
| A2 Dependency inversion | What can each RPC and service actually do with the values it receives? Narrow types alone are insufficient. This is not a sandbox for arbitrary code. |
| A3 Persistence and recovery | Can another edit, a lost lease or an uncertain external result survive a restart without overwriting data or repeating work? |
| A4 Media families | Do audio and ebooks, movies, TV and a test-only album use one registered integration from admission through cleanup, without shipping music? |
| A5 Read models | Can every page use the same verified availability while keeping each account's requests, progress and permitted actions separate? |
| A6 Retirement and enforcement | Can the service start, run mixed work and recover with the old paths deleted, and will a disguised bypass fail review checks? |
| S Simplification | Do the same saved facts drive every family, with fewer implementations and at least 3,000 fewer application lines? |

## Simplification: what counts

History starts this comparison at `5b376315` (96,160 app lines), not the
earlier A1-A6 baseline. Select **Net app lines removed** to see each measured
commit. Old reports keep their own grades. The five checks require 14 cases:
positive and negative evidence for each, separate coverage for discovery and
provider recovery, plus restart and off-page request regressions.

| Check | What has to change | What to reject in review |
| --- | --- | --- |
| S1 | Every worker sees the saved items, their policy, who still wants them and the versions and files we already have. | Rebuilding that state from just “initial” or “upgrade”, or filling it in after validation. |
| S2 | Build the common worker operations once. Give each service only the reads and guarded writes it needs. | A shared name around several copies of the same work, or passing a whole store to avoid wiring individual capabilities. |
| S3 | Process raw feed results through shared discovery, including the test family. Honor provider outages for both downloads and cross-seeds. | Requiring a fourth family to supply already matched releases, charging a retry during a provider hold, or changing the selected torrent on retry. |
| S4 | Use the same viewer-specific facts for what can be played or requested everywhere. | Blocking my request because someone else asked first, leaking their activity, or hiding a usable copy during an upgrade. |
| S5 | Retire replaced paths. Let the next manual repair run even after 256 commands. Remember previous results. | Forgetting old receipts, repeating a repair, or meeting the size limit through line packing, moving code out of the count or dropping product behavior. |

S5 remains open above **93,160 app lines**, even if all the behavioral cases
pass. Test and tooling changes never offset application growth. Review the
actual deleted implementations alongside the measurement before signing off.

## Where decisions live

For example, a person asks for season two and a moment later Seerr asks
for the same episodes. Both requests matter. The second request should
not start a second download.

```text
JSON-RPC / tRPC / HTTP       Seerr sync / scheduled work
          |                              |
    authenticate, decode         verify source, resolve IDs
          |                              |
          +------ admit requested items --+
                             |
             one short SQLite transaction
              save claims + queue missing work
                             |
               worker claims a generation
               record intent, do external I/O
               check lease and save result together
                             |
                verified coverage per item
                             |
          viewer-specific pages, events and actions
```

- The transport owns protocol details. The application decides whether
  the actor can do this to these items and what changes together. A route
  is not an alternative entry point to persistence.
- Server and worker startup connect operations to implementations. Each
  operation declares what it needs. Supply only those functions and data,
  including on nested values. A method bound to read a title is sufficient;
  the store that can also remove it is not. Do not pass the assembly through
  a narrower type, proxy or generic lookup function.
- The worker dispatcher owns lease issuance and renewal. An operation can
  use its own guarded writes but cannot claim other work. A lost reply is
  settled by inspecting the original effect before making another decision.
- A family supplies its evidence, codecs and provider effects. The shared
  engine decides when to admit, discover, execute, verify, publish, recover,
  reuse and clean up. The same registration governs reads and writes.

## How to follow a request

1. Start in [RPC dispatch](../src/runtime/rpc/dispatch.ts). The binding
   selects an [operation](../src/application/) and the functions it can
   call for this request. [Persistence modules](../src/runtime/persistence/)
   build those functions at startup. There is no shared `BooksRepo` to pass
   down, even behind a narrower type.
2. For background work, follow [dispatch](../src/worker/operation-dispatcher.ts)
   into the [service bindings](../src/worker/bindings/). A delayed result from a
   worker that lost its lease must not overwrite the new worker's decision.
   The [recovery checks](../test/architecture/application-persistence.test.ts)
   also exercise a crash after an external service succeeds but before
   Podible records the reply.
3. Check [verified items](../src/db/lifecycle/availability.ts) before
   [viewer-specific requests](../src/db/lifecycle/publication-reads.ts).
   A verified 1080p movie is playable while its 4K copy is pending. Two
   people can watch the same episode without seeing each other's requests.
4. To [add a media family](adding-a-format.md), start with [static registration](../src/media/formats.ts)
   and the [server and worker bindings](../src/runtime/family-host.ts).
   [The four-family example](../test/architecture/application-families.test.ts)
   links an album only in tests. The normal build serves books, movies and TV.

The new code spends lines on explicit per-operation bindings and on
distinguishing playable items from pending requests. The old repository,
shared worker proxy and alternate dispatch paths are gone. The graph checks
cover both runtime and type-only edges; zero runtime cycles does not mean
all type dependencies are acyclic.

## What counts

Exercise production wiring locally: real server, dispatcher and stores,
isolated SQLite and temporary files. Record external calls at the provider
boundary. Assert responses, durable state and forbidden effects; use runtime
probes to check who made the decision. Break the relevant assumption in
each negative case. A helper-only test, rename or smaller graph is not proof.

Each check needs **every** named case under `test/architecture/` and every
listed `zero` metric at zero. Missing, skipped
or assertion-free proof or an unmet zero target leaves it **open**. A failed
case makes it **failed**. The planned names are not passing tests.

### A4 completion bar

Each A4 check keeps its two original family cases and adds a positive and
negative [integration case](../test/architecture/application-integration.test.ts).
All four are required. Other A-series checks require two cases each.

Trace each production family, including **both** book formats, and the test
album through the same operation at each stage. Check the actual evidence
consumed and effects produced, not just membership in a registry. Adding
the album must require no central edits. Delete the indexed/catalog split:
no separate built-in and extension paths, no adapter that calls an old
workflow and no fallback by family or service kind. Historical names on receipts
are wire identifiers. Only the service registry supplies executable service kinds.

- **A4.1 Admission to publication.** Follow normal server requests, search
  and feed results into dispatched work, provider calls and verified publications.
  With search empty, restart between polling and matching. For every family
  trace the retained release through admission to the published transfer hash.
  Replay the feed without another acquisition. Preserve book edition and format,
  movie copy, TV episode coverage and track order. Remove, duplicate or mismatch
  a registration and try bypassing dispatch, including on a queued feed match.
  No request, work or provider effect may slip through.
- **A4.2 Verified reads.** Follow library, detail and request responses back
  to the publishing integration. Exercise the web client's normal tRPC inputs
  **without** a family parameter as well as explicit family queries. Break
  publication evidence and verify that only the affected items lose readiness:
  audio and ebook are independent, but tracks may share a file. A
  missing or wrong registration must not disclose even a previously verified
  item. The ordinary build must expose no music catalog, player or workflow.
- **A4.3 Identity through cleanup.** Follow the same items and transfers
  through restart and reuse without repeating effects. Compare observed use
  on one device, count reclaimed bytes once and preserve history. Recheck
  renewed demand, shared files and seed obligations; eviction alone cannot
  start acquisition. Remove a family with persisted work outstanding and
  prove there is no alternate route to recovery, reuse or deletion.

Keep the [51 lifecycle outcomes](lifecycle-requirements.md), 42 architecture
checks and 49 applicable journeys green. These are safeguards, not A1-A6
credit. The separate [scope guard](../test/architecture/application-surface.test.ts)
pins **133 registered JSON-RPC methods** with auth and read/write flags,
**118 tRPC procedures** including subscriptions, and **18 service kinds**.
The dispatch check verifies each route name and transport against that list.
The retired comparison services account for eleven removals from each API
and four retired job kinds. Seven further names remain readable only on old receipts.
Local file verification is a service. Acquisition and reuse each run as direct operations.

## Baseline and audit

The comparison point is commit `520b5ff3fca4a65389c847bd66e785545f199426`,
tree `9ccfbdccd0d5d2e1bcdf498594b37b3c10937544`. The Bun probe reads that
snapshot for the nine source metrics. `repoConsumers` counts **2 direct
importers** of `src/repo.ts`, not all three files naming `BooksRepo`: the
third defines it. Consumer counts include type-only imports.

[consolidation.sizes](../scripts/history/consolidation.py)
counts complete Git blobs for application (85,576 lines) and tests (91,616).
Explain growth against this split: what new behavior or protection needs the
lines, and what duplication went away? The S-series uses the same counting
method against its own starting commit. There is no credit for deleting coverage.

From the repository root, inspect the snapshot and verify all eleven numbers
without writing a score:

```sh
bun scripts/history/application-metrics.ts 520b5ff3
python3 -B scripts/history/application.py --verify-baseline
```

Omit the ref for a working-copy diagnostic. For attribution, stage the
intended tree and leave the checkout unchanged during the run:

```sh
bun run acceptance
bun run acceptance --require-application
```

Normal acceptance allows open checks, not failed cases, a missing or broken
scope guard or new runtime cycles. Use the strict form for final acceptance;
all 23 checks must pass **in addition** to the existing safeguards.

Each measured tree's `architecture.json` keeps its rows, journeys and sizes.
The added `application` field records the contract version hash, pinned
baseline, current metrics and check results. The expanded A4 proof list
changes the hash. Earlier two-proof A4 results describe their own contract
only; they neither satisfy nor fail the new checks. Compare like versions. A tree
without application evidence is **unmeasured**, not 0/18. Never grade old
trees retroactively.
