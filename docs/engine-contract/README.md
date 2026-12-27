# Who decides what to acquire?

**Stage 0A contract, revision 3.1.** The declarations and illustrative examples describe the intended boundary for the [engine replacement](../engine-adoption.md). They are independent of the running application. The [acceptance plan](../engine-acceptance.md) defines what will count as evidence against the [product requirements](../lifecycle-requirements.md).

**If parts 1–3 are verified and there are no known gaps, play them.** When part 4 of the same recording turns up, automatically acquire it and extend the same book. The listener keeps their place and can keep playing while the new version is checked. [See the exact cases](WALKTHROUGHS.md#when-another-part-turns-up).

Consider a request for the dramatized *Salt Road*. A search returns two titles.

> GraphicAudio - Nora Keene - Salt Road 1 of 2
>
> SR II [NK][GA]

A reader can use both titles to suggest that the second is part 2. Podible can now consider a complete pair. **It fetches the file list for just one release first.** In this example it checks the abbreviated one. If its files identify a different recording, the clear part 1 remains useful. If both check out, their files can form one ordered version.

The reader explains what each release might contain. The engine chooses what to try, spend, keep and replace. The host performs the work and brings back evidence. These boundaries still hold with every model call disabled.

[Walk through the decisions and counterexamples](WALKTHROUGHS.md) · [Check the interface examples](#checking-the-contract)

## 1. Two questions for each family

```ts
interface Reader {
  readListings(input: ListingInput, hints?: Hints<BatchKey>): ListingReading
  readFiles(input: FileInput, hints?: Hints<FileKey>): FileReading
}
```

One book family covers audiobook and ebook registrations. Movie and TV each supply one registration. Anime uses the TV registration. Each registration also declares its fields, supported values, default profiles, schema and reader versions. Both calls are pure. No settings, previously selected release, credentials, database, clock, model client or lifecycle callbacks enter either call.

| | `readListings` | `readFiles` |
|---|---|---|
| Question | What could these offers supply together? | Which files in this one release supply each item, and in what order? |
| Input | Catalog and a bounded group of titles, sizes, labels and discovery history | Catalog, one release's indexed paths, sizes and available observations. Related titles can give context. |
| Output | One row per listing, including unrecognized listings. A prospect can describe an entire item, specific parts or unknown coverage. | All supported file bundles, unresolved alternatives and conflicts scoped to particular files and items. |
| Authority | Supports a decision to inspect. | A declared list can support an add. Observed files can support staging after physical checks. |

The same file reader handles a torrent's declared list and a later observation of the downloaded files. Each has its own revision. Existing local files enter at the second call directly. A file bundle is one way to supply an item. All its members are required in the given order. Two bundles for the same item are alternatives. Two episodes can point to the same member.

**How we decide what to read.** The host retains the results of every eligible source, including separate empty, unavailable and disallowed outcomes. Scope a batch to a work, format and related queries. Deduplicate only on source identity and release revision. Keep each query that found it. The reader sees neighboring results before any title-based rejection. A hit for “GraphicAudio” is evidence about discovery, never proof of performance.

Use stable ordering and a configured size limit. Keep overflow in additional batches, with common anchor titles where available. Retain the full result set for fallback. End of a page never implies end of a recording. Search, RSS and rescans can revise an affected group. Reread that group, with old readings kept for history. A feed miss alone schedules no broad search.

### New episodes can start immediately

**Never hold an eligible episode for a future batch.** On each accepted push or RSS result, use the relevant listings already available. A batch can contain just one release. Run the deterministic reading promptly and let the engine start the ordinary inspection and add steps as soon as the evidence permits. No waiting for the next poll, another indexer, a better release, a quiet period or an optional model call.

- Keep push intake independent of RSS polling. A later copy from another source still passes through the same request, in-flight ownership and client checks. A repeat notification cannot start a second download for the same need.
- Give fresh wanted releases priority over background enrichment and rechecks. Keep dispatch capacity available for urgent work. No second acquisition workflow or shortcut around identity, air date, approval, space or transfer checks.
- If evidence is insufficient, inspect the selected lead promptly when allowed. A genuinely ambiguous mapping can await more evidence. Batch optional background work for unresolved cases. A clear episode in the same batch proceeds independently. New arrivals never reset a timer on earlier actionable work.
- Measure source announcement to first receipt when trustworthy timestamps exist, then first receipt to client acceptance. Keep queue time, decision time and external waits visible. The first receipt survives duplicate delivery and restart. Download completion to playback remains a separate measurement under O04.

[Walk through a staggered episode release](WALKTHROUGHS.md#episodes-arriving-one-at-a-time).

## 2. Catalog names carry scope

The catalog holds stable subjects, such as an episode, and requestable items, such as an English version of that episode. It includes nearby subjects outside the request. Otherwise a request for episode 13 could make episode 1 disappear as a possible interpretation. Only explicit demand authorizes acquisition.

A `TitleGroup` binds names to a work, a particular run or an edition. A `NumberTable` belongs to one group and one versioned source. Its entries map labels to stable subjects. It can represent exceptions, gaps and specials. Retain competing tables separately. A display-number change leaves the subject and its existing file links intact.

The host can build this catalog from cached public data. For TV, start with the aired roster and stable TVDB episode IDs. Add scoped Anime-Lists mappings, titles, alternate numbering and counts where available. Fetch counts on **both sides** of overlapping runs first. Ship query variants for scoped names and local episode numbers with the catalog. The engine schedules allowed query IDs. The provider executes them. No installed Sonarr is required. A cold lookup still needs series identification and a roster source.

For one printed label, retain every subject allowed by a plausible scheme. For two labels describing the same episode, intersect those sets. A uniquely supported result can bind. An empty intersection is a conflict. Several remaining subjects mean unresolved. Explicit ranges and multi-episode markers describe multiple subjects. A hyphen by itself does not. A global alias can help search without erasing a more specific run title.

## 3. A model can suggest a reading

```text
new batch or file revision → save the deterministic reading
  ├─ actionable · compare eligible sets immediately
  └─ optional assistance · validate the cited proposals
       → call the same reader with hints → save a separate reading
       → reconsider the affected choices
```

Assistance defaults to off. A configured batch mode can ask once about a whole bounded group, even if the reader missed the ambiguity. An unresolved-only mode spends fewer calls. The engine issues `assist`. The host sends just the relevant catalog and sanitized evidence. The returned hints can point to title words, a supplied number table and label, a part marker, a property or two titles that may describe the same edition. This allows a new interpretation beyond the baseline's shortlist. No rank, target episode ID, approval, download or readiness field exists in a hint.

The host validates the reply against the exact input, model, prompt and schema revisions. Validate closed fields, sizes, IDs, offsets, citations and allowed properties. A reader must recheck the proposed reading against the original text, tables and **all** independent constraints. It must preserve baseline alternatives and conflicts. A model cannot drop a second printed number, invent an ending, turn a sample into a feature or infer an English audio track from subtitles. A bare proposal cannot count as observed evidence.

Apply the assistance budget and deadline once per input. On refusal, invalid output, timeout or outage, use the baseline. Discard stale proposals for decision purposes. An assisted result cannot start another assist for that input. Persist a validated reply reference so replay needs no provider. A preference change can reuse saved readings immediately. Disabling assistance permits a baseline-only replay.

## 4. Selection is ordinary code

```ts
step(state: Slice, input: { id: Id, at: Instant, event: Event }): Decision
apply(state: Slice, decision: Decision): Slice
```

A `Slice` contains relevant saved readings, policy, demand, attempts, ownership and current observations. The engine sees references and typed facts. Text, paths and model replies stay with the host. The host builds the slice from relational stores and includes the revisions that guard it. Only the composition root links readers to the dispatcher.

1. **Establish authority.** Resolve the current demand, item, pin, approval, admission limits and available space. Check known identity conflicts, exclusions, scoped failures and consent before ranking. An unknown can justify a bounded inspection. Required evidence must be present before activation.
2. **Build compatible sets.** Group contributions by item and compatible edition. Apply declared join fields such as recording and format. A shared nickname alone cannot establish a match. Combine stated totals only when consistent. Cover each required position once, choosing between duplicates. Count a shared transfer once. Preserve incomplete contributions across arrivals and restarts.
3. **Choose deterministically.** Prefer covering more authorized playable items, then supported endings, then the profile, then fewer new transfers and bytes, then stable source and member identities. Prefer verified reuse over a new acquisition for equivalent quality. For unresolved sets, try a coherent open-ended sequence from 1 ahead of isolated guesses. Bound enumeration with a stable traversal and a plan budget. Budget exhaustion never proves absence or completeness.
4. **Inspect one release.** Within the preferred set, check a contribution that depends on a hint before one with direct labels. Break ties by stable source identity. Reject only the contradicted mapping and recompute using saved alternatives. Charge actual attempts to the acquisition. An outage defers work. A failed manual pin produces a reason and stays pinned.
5. **Recheck at every costly boundary.** Re-evaluate after declared files, before adding, after inspection and just before switching. A successful physical check binds exact file revisions to observed members. Apply the sequence rule below and require exact destination proof. Recompare the current copy when two upgrades finish close together. Ties and unknown comparisons preserve a working copy.

**When the title reveals almost nothing.** A `Lead` cites a related title, a collection or a scoped search hit. It contributes zero positions. When supported choices run out, try leads in that order, then by stable ID, skipping conflicts and previously checked revisions. For example, the reader may know that two volumes could contain a story without knowing which one does. The engine can inspect the first, then the second if needed. A listing with no lead or prospect stays saved for later context.

A thin `Acquisition` remembers the goal, affected items, remaining budgets and phase. `Attempt` links a candidate and item to that acquisition and, when applicable, a shared transfer. One acquisition can span several transfers. One transfer can serve several acquisitions. Demand, bindings, defects, publications and seeding commitments have independent lifetimes.

### Playback and later discoveries

The audiobook default is `gap-free`. Other ordered formats default to `require-end`. Both rules use the same engine code and require a compatible recording, ordered verified members, and exact publication proof. A title alone cannot make a part playable.

**Separate two questions.** What can the listener play right now? How far do we know this recording goes? The active version answers the first. A revisioned `SequenceExtent` for the item and recording answers the second. It survives completed attempts, restarts and empty searches.

- Derive `knownThrough` from all currently supported positions for that recording and any supported total, including reliable evidence outside the selected offers. For parts 1–3 and a trusted “of 5” label, it is 5. A supported part 5 alone also establishes that the recording runs at least that far. Deduplicate positions. Keep a genuinely unknown total open.
- At staging and activation require every position from 1 through `knownThrough` exactly once. With consistent end evidence, the sequence is complete. With an open end, a gap-free audiobook qualifies as `best-effort`. An unresolved conflict about the recording or count cannot be treated as an unknown end. A lead, a model suggestion alone or another performance cannot establish a new part.
- On a new reading from a feed, search, rescan, local file or catalog change, reconsider affected wanted items even when their earlier acquisition is satisfied. The engine saves the revised extent and opens or updates one `extend` acquisition. Target the missing positions. Reuse compatible files, saved alternatives and work already in flight before searching. The normal admission, inspection and retry rules apply. No user report, preference improvement or new request is required.
- Coalesce repeated observations by item and recording. Reconcile an uncertain add before retrying. Fresh demand, extent and active-version guards prevent a stale switch. Withdrawal or eviction stops new work when nobody still wants the item. A failed attempt or an empty result cannot erase known coverage. Corrected evidence may invalidate a mistaken match.
- Keep the current version available while a known gap is being filled. Expose which parts are pending. Stage the longer sequence privately and switch once the exact files are proven accessible. Preserve the stable item, playback position and unchanged files. Do not send a second first-availability notice. If the only change is confirmation that the current last part was final, update the evidence without republishing.

The original acquisition may finish when playback starts. Ordinary discovery can trigger an extension later. An unknown ending alone schedules no recurring search for a hypothetical next part.

For independent items the engine can publish a verified subset and continue searching for the rest. The first publish command records both lists in `handoff`. Storage checks that the files cover exactly the selected items and that both lists together cover the original reservation exactly once. Only the remaining items pass to the next acquisition. For example, two separate episodes can play while a third is missing. A gap inside an ordered recording still blocks that recording.

### Comparing a replacement with what already plays

A higher-quality recording can arrive in one file or in parts. The engine checks the replacement on its own. If parts 1–3 already play, new parts 1 and 3 cannot borrow part 2 from the previous recording. All three must be verified together before playback switches. An extension of the same recording can keep the existing files.

**Integration addendum to revision 3.1.** The optional `itemSets` field on `Catalog` and `CatalogIndex` lists the items known to belong together at this catalog revision. For example, a season might contain episodes 1–10 even when a viewer has requested only 1–3. Membership grants no permission to acquire anything. If episode 11 appears later, the catalog revision changes. Each wanted episode can still be acquired and played independently.

For S06, reject any plan that violates a pin, loses known coverage, mixes incompatible editions or lowers the quality of an item it replaces. Each required group of terms must have at least one match. An excluded term rules out the candidate. A field requiring direct observation cannot be proved by a listing label.

Compare the resulting library in this order.

1. Cover more wanted items. A gap in an ordered item prevents it from counting as playable.
2. Prefer higher absolute quality, comparing the weakest item first. The first matching tier wins. Within a tier, each preferred property outranks all later ones combined. A copy has the same rank regardless of what arrived earlier.
3. Prefer fewer distinct transfers. A single release can replace several equivalent parts. A complete set can replace separate transfers at equal quality when all known members are wanted, eligible and verified together. A partial set or an unknown membership list grants no such preference.
4. Prefer fewer new bytes, then fewer changes. Keep an equivalent incumbent. Resolve a fresh tie by stable release identity after accounting for ordered positions.

Movie and TV profiles use the exact order of the saved source and resolution pairs. The settings page shows the most preferred pair first. Unknown matches only a release without a source label at that resolution. The default order prefers 1080p WEB over 1080p Unknown, then 720p WEB. Moving 720p WEB above 1080p Unknown reverses that comparison for new requests. Existing requests retain their saved profiles. A source restriction still needs matching evidence. An unlabeled cut defaults to the normal edition. A request for a different cut needs an explicit label. Conflicting listing and file labels block selection. File probes establish resolution, codec, dynamic range and audio languages.

Use bounded alternatives when comparing overlapping covers. Execute only the next action, then reconsider the plan with the new evidence. A new episode can start immediately. When the finale and a full pack arrive together, compare both against the same existing episodes.

Try verified local files first when they match the incoming layout. A different size or a conclusive piece mismatch before any side effect allows the engine to authorize an isolated download. An uncertain client reply or a failed check after registration grants no such permission. Keep the old playback and seeding records until publication succeeds, and honor the old seeding obligations after the switch.

### Seeding an additional torrent from files already in use

Suppose a reader is listening to *Salt Road* from tracker A. Tracker B lists a renamed copy. Its torrent can have a different info hash and a different quality label. Podible can seed both copies while the reader keeps the same edition, playback position and URL.

1. **Choose what to inspect.** Saved results, a feed, a backfill and a manual request supply the same listing evidence. The engine checks the current catalog, wanted items, active versions and file revisions. It rules out known registrations, blocked releases, the original tracker for each item, incompatible editions and missing parts. It compares the advertised size with the distinct files already held. The configured minimum reuse fraction and maximum extra bytes bound the difference. Distinct retained files with the same length are ambiguous at this stage. If a quality label conflicts, the size must match exactly. A batch already assigned to a playback operation waits until publication. Within the inspection budget, the engine chooses the closest size per tracker and item, breaking ties by stable release ID. A `queue-reuse` change records the exact versions, source releases and reading key.
2. **Check the file list.** The worker rechecks demand and the active files before fetching the chosen torrent metadata. The engine binds each member to a particular file and revision. An exact size can identify a renamed file. When several sources have that size, one matching basename can resolve the tie. An ambiguous match stops here. These matches are optimistic. Podible does not read or rehash media payloads to start another seed.
3. **Protect the originals.** A complete match can use a read-only layout with zero downloads. A partial match would need an isolated writable copy and a client able to enforce the download cap. Charge every piece touching missing data once, including bytes shared with neighbouring files. The current seed adapter supports the read-only case only. A mismatch cannot turn this operation into a download.
4. **Confirm the registration.** If the client reply is lost, reconcile the original identity, placement and bindings. Only a matching managed registration records a transfer. The existing acquisition, publication and notifications remain unchanged.

An acquisition and an additional seed use the same scheduler, lease checks and worker loop. A worker on another connection sees the same target locks. The same `runEffect` function executes one committed action and constructs its receipt in all three paths. Feed lookups and view repairs complete synchronously. The leased worker can wait for network I/O. If a worker stops after committing a repair, the next pass rechecks the original grant before touching the link. A new file in the same place invalidates the grant. Run `bun run acceptance:cross-seeding` to exercise these boundaries and the existing pack replacement cases.

### Which work runs next?

A newly released episode can start while Podible is working on a movie. Suppose the episode arrives during the movie search. The worker saves the search result, gives up its lease and lets the feed match run. The episode can then reach the download client before the worker inspects a movie torrent. When the movie resumes, it reads the saved search result. A client add takes a different path. The worker records the reply and its effect on the library together so a withdrawal cannot overlook the transfer.

The scheduler sees an operation ID, a due time, priority, resource keys and limits. Each registration supplies those facts. A single SQLite transaction checks current holders and leases the next eligible operation. A blocked item can leave room for unrelated work. An operation with no competition can finish several steps in one turn. Run `bun run acceptance:scheduler` to check contention, restart and prompt episode delivery.

## 5. One place to change state

`Decision` returns guarded `changes`, one-action `effects`, timed `wakes` and `reasons`. `apply` folds the explicit changes and records the pending work. A distinct `activate` change names the previous version and the proofs. It cannot be hidden in a generic update. Registering a new seed never implies activation.

The host checks read revisions, including the complete owner set, and commits the event ID, changes, reasons, wakes and stable intents together. If a guard fails, reload and decide again. Dispatch checks current authority and the post-commit guards before I/O. A receipt must match its reserved action, target and evidence. Save real external observations even after demand changes. Reconcile an uncertain add against the original client, target and location before any competing add. Reload the new facts before promotion or deletion.

Use the event stream for lifecycle milestones. `LiveProgress` is a separate authorized, disposable view of client telemetry while someone is watching. Bytes and ETA cannot declare completion. Explicit wakes expose the remaining polls, deadlines and retries. [Examples](WALKTHROUGHS.md) show what survives a restart.

## 6. Product defaults

| Situation | Rule |
|---|---|
| Consecutive audiobook parts from 1, end unknown | Make the verified sequence playable if it covers every known position. Automatically acquire later parts and keep playback available during the extension. |
| Exact defect report | Treat an authorized report about the delivered item and version as confirmation for automatic repair under S08. Scope it to the named part if supplied. Keep the reason and reject that mapping for the affected request. No reviewer or second model call is required. |
| Ambiguous automatic match | Try the next eligible alternative or wait for new evidence with a reason. Protect unidentified existing holdings and keep optional confirmation available under D06. |
| Conflicting requests | Use one library policy per shared item. A different hard requirement creates another item. Respect acquisition pins and expose incompatible pins. |
| Re-request after eviction | Preserve history. Only an explicit new request opens a new generation and first-availability notice. Ordinary sync and upgrades stay silent. |

**Keep** the typed stores, adapters, probes, provider clients, asset writers and exact destination checks. **Adapt** the prototype's interpretation, ordering, ranking and reducer around these values. **Retire during replacement** the separate book, video and ordered workflows, per-family selectors, alternate promotion and cleanup decisions, single-writer assumptions and whole-snapshot lab storage. Playback, enrichment and delivery services remain consumers of stable version events.

## Checking the contract

Run `node_modules/.bin/tsc -p docs/engine-contract` from the repository root. The local configuration type-checks only these declarations and examples and emits no files.

| File | What to read |
|---|---|
| `family.d.ts` | The two reader methods and the format registration |
| `evidence.d.ts` | Catalog, discovery sources, proposed readings, scoped hints and member coverage |
| `engine.d.ts` | State, typed events, decisions, changes, effects and proof references |
| `examples.ts` | Listings, one inspection decision, anime numbering and an extension from three parts to four |
| `boundaries.ts` | Invalid combinations that must remain unrepresentable |

`Some<T>` means one or more entries. A `Term` pairs a registered field with a value. `Coverage<T>` separates the order of the parts from their source. A listing advertises coverage. A file bundle identifies the required members. A version binds each member to an inspection and a physical file revision.

At runtime, validate closed keys, sizes, IDs, offsets, file indices, evidence revisions and registered values. Require one result per input listing. Check each label against the relevant tables before filtering by demand. Verify roles, positive positions, ordering, compatibility and completeness against the current extent. Check approval, authority, file identity and destination proofs again at the point of use. The type checker cannot establish these facts.
