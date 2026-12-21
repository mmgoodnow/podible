# Application architecture: acceptance contract

**For approval.** Keep one service and one SQLite database. Move decisions
out of transports and broad repositories without changing what people can
request, play or safely remove. This sets the evidence bar, not a refactor,
new goal or production rollout.

The [contract](../scripts/history/application-contract.json) is the source of
truth for 18 checks, their exact Bun test names and any required zero counts.
The architect delegates whole slices: take a real entry point through its
decision and effects to the result people see, including what must not happen
on failure. A phase is complete only when all three checks pass together.

| Phase | Question the evidence must answer |
| --- | --- |
| A1 Application ownership | Do clients, webhooks, live streams and scheduled work use the same decisions, even when Seerr and a viewer ask twice? |
| A2 Dependency inversion | What can each RPC and job actually do with the values it receives? Narrow types alone are insufficient. This is not a sandbox for arbitrary code. |
| A3 Persistence and recovery | Can another edit, a lost lease or an uncertain external result survive a restart without overwriting data or repeating work? |
| A4 Media families | Can a fourth, test-only family join books, movies and TV from discovery through cleanup by static registration alone, without shipping music? |
| A5 Read models | Can every page use the same verified availability while keeping each account's requests, progress and permitted actions separate? |
| A6 Retirement and enforcement | Can the service start, run mixed work and recover with the old paths deleted, and will a disguised bypass fail review checks? |

## What counts

Exercise production wiring locally: real server, dispatcher and stores,
isolated SQLite and temporary files. Record external calls at the provider
boundary. Assert responses, durable state and forbidden effects; use runtime
probes to check who made the decision. Break the relevant assumption in
each negative case. A helper-only test, rename or smaller graph is not proof.

Each check needs **both** named cases from its phase file under
`test/architecture/` and every listed `zero` metric at zero. Missing, skipped
or assertion-free proof or an unmet zero target leaves it **open**. A failed
case makes it **failed**. The planned names are not passing tests.

Keep the [51 lifecycle outcomes](lifecycle-requirements.md), 42 architecture
checks and 49 applicable journeys green. These are safeguards, not A1-A6
credit. The separate [scope guard](../test/architecture/application-surface.test.ts)
pins **144 registered JSON-RPC methods** with auth and read/write flags,
**129 tRPC procedures** with types including subscriptions, and **29 durable
job kinds**. It checks identities, not just totals. The 148 RPC declaration
sites in the source measurement are not a count of registered methods.

## Baseline and audit

The comparison point is commit `520b5ff3fca4a65389c847bd66e785545f199426`,
tree `9ccfbdccd0d5d2e1bcdf498594b37b3c10937544`. The Bun probe reads that
snapshot for the nine source metrics. `repoConsumers` counts **2 direct
importers** of `src/repo.ts`, not all three files naming `BooksRepo`: the
third defines it. Consumer counts include type-only imports.

[consolidation.sizes](../scripts/history/consolidation.py)
counts complete Git blobs for application (85,576 lines) and tests (91,616).
Explain growth against this split: what new behavior or protection needs the
lines, and what duplication went away? There is no line budget or credit for
deleting coverage.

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
all 18 checks must pass **in addition** to the existing safeguards.

Each measured tree's `architecture.json` keeps its rows, journeys and sizes.
The added `application` field records the contract version hash, pinned
baseline, current metrics and check results. Compare like versions. A tree
without application evidence is **unmeasured**, not 0/18. Never grade old
trees retroactively.
