# Stage 0B behavioral acceptance

This folder defines scenarios and runs assertions against captured behavior. The application driver belongs to Stage 1. Today the default check validates the specification and challenges its assertions with deliberately bad observations. **Zero replacement runs are claimed.** The checker never writes History results.

From the project root, run any of these commands.

```sh
python3 -B scripts/stage-0b/behavior/check.py
python3 -B scripts/stage-0b/behavior/check.py --list
python3 -B scripts/stage-0b/behavior/check.py --plan
python3 -B scripts/stage-0b/behavior/check.py --traces observations.jsonl --tree "$(git rev-parse 'HEAD^{tree}')"
```

Use the tree of the actual build under test. The example assumes a clean committed checkout. Replay checks consistency of the supplied tree IDs. The caller must establish where the capture came from.

## What gets exercised

The [product requirements](../../../docs/lifecycle-requirements.md) define the outcomes. `cases.py` gives each scenario initial conditions, actions, pauses, injected failures and exact observations. `--list` prints applicability by requirement and the reason for each exception. Every applicable format runs on both a new database and a converted copy. The fictional album has its own fixture and shares a workload with all three production families.

### Examples worth reviewing first

- `F02.extension` starts with playable parts 1–3 and no known end. A repeated part 4 arrives after restart. Preserve the current recording and listener position, then switch once without another notice. `F02.declared` holds 1–3 when five parts are known. `F02.late-gap` keeps existing playback while a missing middle part is recovered.
- `S02.push` and `S02.rss` deliver an eligible episode with the next poll, another source and optional model work held open. Drain runnable work without advancing the scheduler clock. The client must accept the episode before any barrier is released. Repeat delivery after restarting. The test does not depend on an arbitrary wall-clock cutoff.
- `F04.anime` and `F04.numbers` use a supplied catalog without a Sonarr installation. Include both requested and unrequested subjects in its number tables. A request cannot break a tie between numbering conventions.
- `F06.mixed` overlaps a shared pack, audiobook recovery, movie promotion and a shared seed. `O01`, `T01`, `P03`, `X04`, `R03` and `R07` isolate different crash boundaries. Race ownership and demand changes while effects are outstanding.

## Connecting the future driver

`--plan` emits one JSON object per line. It supplies the case ID, format, database, setup description, ordered commands, field names to observe and a timing flag. It omits expected values and effects. Implement each case by its stable ID. The descriptions guide fixture construction rather than serving as an executable command language.

1. Use synthetic provider results, disposable files and an isolated SQLite database. Exercise setup through real intake and requests. For conversion, create the starting conditions through the old application and migrate a separate copy. Preserve the original for the restore check.
2. Drive the real authenticated server and dispatcher. Record external integrations at their boundaries. Assign stable fixture names to actual IDs, paths, requests, source registrations and versions. Never seed the desired winner, a ready version or a successful effect directly in the new tables.
3. Pause the named integration or worker, inject the specified failure and drain only eligible work. Reopen the same isolated database on restart. Retain a recording of external effects across process death, including calls whose acknowledgments were lost. A blocked step that fails to reach its checkpoint fails the run.
4. At each checkpoint read the actual user-visible state, durable relationships, client calls and filesystem changes. Keep ordered lists in playback order. For sets, use the fixture’s stable ID order. Report observations for the explicitly named subjects. Default fixtures have notifications disabled unless the case exercises them, no unrelated demand and no periodic maintenance unless requested.
5. Send the checker the complete capture. Preserve underlying evidence for review. A passing comparison alone cannot prove real integration or architectural ownership.

## Capture format

Each JSON line identifies a unique `case`, `format`, `database` and 40-character Git `tree`. Its `steps` array contains one object per checkpoint. For example, one checkpoint of `F02.extension` looks like this.

```json
{
  "facts": {"playing": [1, 2, 3], "progressSeconds": 83, "missing": [4]},
  "effects": ["add:p4"]
}
```

Each checkpoint includes all measured fields named by its plan and all observed operations since the previous checkpoint. The recording begins after setup. Each operation has the form `operation:fixture-id`. Count actual attempts, including duplicates. Use `add` for a download, `seed` for a protected registration using existing data and `activate` for an observable switch.

- Every step checks exact multiplicity and target for `add`, `seed`, `activate`, `notify`, `stop`, `detach`, `hide`, `unlink`, `shared-write` and `rehash`. Omission from the expected list forbids that effect.
- Record `file-list:A` when requesting the declared file list for release A, including a call whose reply is held. Record `inspect:A` when examining physical files already local or received from A. An acquisition can legitimately produce `file-list:A`, `add:A`, then `inspect:A`.
- Other operations are `search`, `reconcile`, `publish`, `prove`, `measure` and `observe`. The checker watches these and the two file operations throughout a case when they occur in an expectation or in `watch`. This lets a case forbid a search without prescribing every unrelated observation.
- Separate checkpoints enforce ordering across waits. Within a checkpoint, `order` names specific pairs of expected effects. For example, `prove:4k` must precede `activate:4k` and cannot authorize `activate:cut`. Independent transfers may finish in either order. Unknown operations, duplicate JSON fields, extra or missing runs, mixed trees and missing checkpoints fail replay.

For plans with `measureMs` set, also supply a nonnegative integer `elapsedMs` at the top level of the record. Use elapsed monotonic time across the original interval, independent of simulated scheduler time. S02 measures first receipt to client acceptance. Keep trustworthy source timestamps separately to diagnose feed delays. O04 measures client completion to exact availability, including the last requested episode in a batch. Replay reports observations above the 12-second movie and 20-second TV targets for review. The controlled clock case checks interval boundaries for all four formats.
