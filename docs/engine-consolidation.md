# One lifecycle, four callers

Baseline: `f005bc1c`. This supersedes the previous architecture completion
assessment. A passing behavior suite does not prove shared execution.

## Completion contract

1. One production controller for demand, discovery, selection, acquisition,
   upgrades, recovery, multipart, inspection, publication, reuse and retirement.
   No second loop in adapter callbacks. Resume, wait and retry belong to the engine.
2. Book, movie and TV knowledge lives in independently checked private packages.
   Families return facts and decisions. No client control, writes, scheduling,
   application imports or cross-family dependencies, including through types.
3. One authoritative store per lifecycle relationship and transition. Family
   metadata may describe an item but cannot decide its lifecycle state.
4. Delete each displaced controller and obsolete compatibility path. Record
   deletion commits below. Reduce 83,421 application lines materially; aim for
   65-70k without formatting tricks or lost product behavior. Explain any excess.
5. Record architecture evidence for each measured tree in History. Treat an
   unmeasured revision as unknown, not as the last passing revision.
6. All 51 reviewed behaviors pass. Exercise applicable cases through one harness
   including partial, shared, multipart, restart, upgrade, cross-seed and cleanup.
   Only external integrations are substituted for the synthetic album.
7. Rehearse migration and rollback in isolation. Verify the deployed revision and
   twelve completed lifecycle journeys on Cyprus. Confirm actual results, not
   request submission. Use marked test requests and honor minimum seed times.
8. Obtain an independent review without prior grades or conclusions. Resolve
   material findings on execution, obsolete paths and fourth-family cost.

## Execution design

Separate three decisions: what is wanted, what an offer covers, and which
effects are safe. Only the first two need family knowledge. The controller
works with a set of concrete items, a ranked collection of offers with ordered
parts and coverage, and a publication destination per item. An attempt is not
the same as a transfer or a user request.

Persist the selection and each part's intended registration before touching the
client. Reconcile by client and transfer identity before repeating a call. A
lease controls a turn, not the transfer's lifetime. On wake, load the committed
state and observe before acting. Shared files, existing versions and unrelated
demand remain protected. A successful ebook is not undone by an audio failure.
Report success per verified item; a finished attempt is not proof of availability.

Start with one production path across the existing book split, movie replacement
and pack coverage. Use the existing attempt and activation primitives. Move
durable decisions out of family implementations, not into differently named
callbacks. Replace the synthetic implementation with the same controller.
Remove old entry points and state readers in the same slices as their callers.

## Evidence

Run `bun run acceptance` on the staged tree. It records the existing behavioral
gate and the separate architecture matrix. `python3 -B scripts/history/consolidation.py`
returns nonzero until all architecture checks pass. The baseline was 6/22; 51/51 behavioral
checks were green on that revision. Neither number alone proves completion.

| Check | What would fail it |
| --- | --- |
| DL1-4 | Retained controller blocks, including moved copies. Review matches for legitimate extracted domain knowledge. |
| BD01-08 | Missing packages, incomplete independent typechecking, forbidden dependencies or engine family dispatch. |
| BD09-11 | Worker internals reachable outside the worker and its bootstrap, packages importing `src`, or package dependency cycles. |
| BD12-14 | Application contracts not private and independently typed, dependencies outside the allowlist, or direct cross-family or database-to-adapter imports. |
| WR01-06 | Missing authority, competing writers, parallel state or unresolved writes. |
| EX01-04 | Album publication fails or real request handlers instantiate a different acquisition program. |
| CT01–05 | Stalled recovery with saved or late alternatives uses a different controller or changes the order of effects. |
| CT06–08 | Competing writers commit admission (reservation, job link, receipt), transfer registration, assignment and release pairing, or verified item activation. |

The runtime comparison checks program identity at entry. It does not rule out
delegation after entry. Review downstream effects, not just the entry point.
The deletion scanner detects substantial matching blocks, not semantic clones.
Check the ledger against the diff and the independent review.

## Verified file deletions

Selected deletions from baseline through `b8046a91`:

- `aaae8707`: movie version-target module.
- `0c8529ef`: movie and TV acquisition search, ports, transfer, import and publication modules (ten files).
- `83b17483`: standalone worker downloads runner.
- `dc316117`: worker transfer-group module.
- `b264c38e`: worker item-selection and item-publication modules.
- By `b8046a91`: `worker/item-operation` module.

File removal alone does not prove control flow was retired. The ledger records
historical changes and limitations at each revision, not current guarantees.

## Retirement ledger

| Before | Replacement | Deletion commit |
| --- | --- | --- |
| Per-format registration checkpoints and separate pending-add detection | One register stage across all workers. The remaining reservation identifies the format, not a second copy of the queue. | `6ed9b217` |
| Book-only ranked retry generator, custom fourth-family seed controls and reuse routing by job name | One bounded candidate runner and one seed controller. Reuse locks and dispatch follow the persisted acquisition or offer. | `e6d4f1b2` |
| Scheduled monitor limited to supplied offers | Completed acquisition-backed registrations now use the same mismatch journal and record-only removal, preserving acquisition history. | `81c15e63` |
| Separate controllers for seed adds and lost replies | Saved alternatives, feeds and item-bound offers use the same pending add, reconciliation, observation and settlement sequence before another discovery call. | `f7f8e024` |
| Separate seed records and single transfer waits | One registration journal identifies existing transfers, and both single and multipart observations subscribe before reading. | `84d358ef` |
| Delegated multipart assignments and recovery journal | One writer owns the ordered group. Upgrade refuses unsettled child work; completed grants remain readable, not executable. | `e2236c63` |
| Separate book transfer job, sibling recovery and ranking handoff | One acquisition keeps ordered contributions and commits each ready part | `8f9e5b07`, `dc316117` |
| Book-specific loop that supplied a different import program per part | One arrival contract. The engine inspects each ready inventory and rejects or parks the group. | `375bfd61` |
| Test-only timer loops, direct movie and TV adapter execution and unscoped TV checkpoint | Durable observation, worker leases and request-scoped restart | `3c892afc` |
| Download layouts in generic settings | Immutable transfer layout persisted at reservation | `854151cc` |
| Unlocked registration helper that resumed before a worker committed | Tests enter the production lock and explicitly start transfers when needed | `8785b270` |
| Separate seed activation and receipt writers | Shared admission and recording with the original attempt and registration time | `631e211a`, `cb379cdc` |
| TV-only disk pressure job, child executor and restart marker | One job per removal, resumed by reservation across books, films and seasons | `e0d17b08` |
| Separate cached progress per movie request | One live movie snapshot; a late queue response cannot overwrite a worker update | `b6bac8cc` |
| Staging-only claim followed by a second turn for the fourth family | Checkpoint the files and continue through the common publication phase | `a4e42e06` |
| Standalone repair handler and per-adapter program factories | Dispatcher constructs the program; repairs enter at inspection | `48e35a89` |
| Offline seeding proof of concept | Removed; registration and removal order exercised through the live code path in isolation | `4415628f` |
| Book selection loop and repeated private ranking writes | Engine advances a ranked list and reconciles submitted parts; book dispatch still assembles its own registration and handoff | `1d16392`, `4e092b3` (partial) |
| Pre-ranking video recovery via the cross-seed inventory | One immutable ranking checked against selection history | `1d16392` |
| Publication-only bypass after restart | Same engine publication transition as a fresh import | `33de06e` |
| Book download controller and standalone import loop | Shared attached transfer and inspection/claim, including manual repairs | `83b17483` |
| Worker replay journal and alternate execution mode | SQLite operation checkpoints only | `cc59edec` |
| Independent polling decisions and eager cross-seed hashing | Shared observation; seed-only registration without payload reads | `8ad9bb52` |
| Movie search, transfer, import and publication controller | Shared video selection, attachment, inspection and publication | `0c8529ef` |
| TV pack, transfer, import and publication controller | Same video pipeline; pack coverage and prefill remain inputs | `0c8529ef` |
| Synthetic-only item controller and service composition | Shares approval, ordered part submission, publication and retirement pass. Still has its own service composition. | `2d8a12f4`, `33de06e`, `4e092b3` (partial) |
| Job execution, publication inventory and separate attempt coordination writes | Shared job, inventory and attempt stores | `aaae8707`, `cb43de71` |
| Per-family decision columns, book torrent owners, separate eviction plans | Acquisition decisions, transfer permissions and custody, and one eviction journal | `5293da15` |
| Settings-backed selections, recovery commands and reuse registrations | Shared checkpoint tables | `202b06e1` |
| Family-specific feed, cleanup and recovery orchestration | Shared inbox lookup and pending-first retirement pass; inventory enumeration and dispatch remain separate | `1d16392`, `4e092b3` (partial) |
| Separate checks when joining an existing download | One read-only inspection of identity, ownership and layout. A join cannot resume a paused transfer by adding it again. | `1efb9ce6` |
| Second admission decision during withdrawal | Both read the same writer evidence. | `20c6d39f` |
| Test cleanup shortcut and settings-based test markers | The maintenance sweep releases test demand and respects seed time. The lifecycle database owns the receipt. | `cf75bb98` |
| In-process polling for a missing source | The worker saves the recheck deadline before calling the client, then resumes without repeating the check. | `cf75bb98` |
| Separate book download registration | Books and video share registration, capacity checks, storage preparation and client confirmation. Book reservations and the fourth-family client still differ. | `967eff3d` (partial) |
| Settings-based admission and removal records, redundant binding index | Lifecycle journal with a unique binding constraint | `b244494e` |
| Movie-only registration and transfer checkpoints in selection decisions | Shared worker checkpoint and atomic cancellation of a rejected subscription | `59ed0be0` |
| Numeric torrent table plus trigger deleting the corresponding transfer | One transfer row contains registration, location, observation and authority. Only the issued ID counter survives deletion. | `5249d53c` |
| Cancellation disguised as a book failure and progress inferred from enrollment | Explicit cancellation and progress based on confirmed observations | `24fd1182` |
| Timer-only seed admission | Subscribe to the exact transfer before reading the client. The old checkpoint is still readable until rollout. | `65c7d123` (partial) |
| Two retirement dispatch state machines | One engine dispatches and reconciles record-only removal. Candidate discovery still differs. | `b087a180` |
| Disc seed fixture accepted file IDs alone | The real metadata parser and layout planner now run before registration. Registration interfaces still differ. | `b087a180` (partial) |
| Independent stall replacement decisions | Shared attempt budget, disjoint transfer and coverage checks. Discovery of alternatives still differs. | `b1e83562` (partial) |
| Separate item decision history and record retirement | Full candidate history and the engine's registration journal replace both shortcuts. | `9469d090` |
| Separate movie and TV Plex controllers | One lock, staging, verification, promotion, rollback and view cleanup sequence. Family packages name links. Scope-specific persistence still differs. | `68566edc` |
| Unprotected item sends | Shared dispatch holds retirement until binding commits. The fourth family still uses a distinct client contract. | `61cf6f4b` (partial) |
| Duplicate movie and TV transfer repositories | One implementation for attempt reads, client links, interruption rights, event writes and batch lookup. Catalog and promotion rules remain distinct. | `a7acbb77` |
| Unscoped fourth-family attempts | The same batch scope fences version writes and interrupted attempts across families. | `72f7f34b` |
| Separate seed-only sends and partial bindings | The same admission holds cover both modes. An interrupted bind rolls back the entire binding and retains the hold until reconciliation. | `4d1fed76` |
| Separate fourth-family add API | Removed. The transfer manager checks metainfo and sends to the same client interface in all four request journeys. | `6620be86` |
| Separate observation response and missing-client signal | One torrent snapshot and explicit absence; interrupted downloads reject a changed client directory. | `21e83a2b` |
| Independent request admission and season allocation | Shared admission checks every item before dispatch. Retrying a specific recording after a lost reply resumes its existing operation. | `aeae2df4` |
| Audiobook request settings and duplicate part records | Removed. The discovery decision and actual writer assignments determine the requested recording and ordering. Cancelled parts cannot authorize publication. | `3f610db4` |
| Book upgrade and repair settings; direct fourth-family download submission | Removed. The shared store owns publication reviews. Four recovery journeys now observe saved selections, actual client calls under the download manager, reconciliation and verified promotion. | `611b1e89` |
| Separate checks for joining an existing writer and resuming a selection | Both require a complete reservation and a saved ranking that identifies the exact release and part. | `78f1d8f6`, `c585d8bf` |
| Rebuilding book file membership during reads; optional download approval | Removed. Publication reads ordered version files and new transfers require a saved approval. | `11afdfbc` |
| Direct cross-seed execution outside the worker | Both on-demand and discovered matches use the same durable seed-only job. | `62df3545` |
| Separate movie, episode and book removal transactions and completion formats | Shared reservation, exact file outcome check and completion transaction. Restoring a selection is still specific to the inventory. | `f07a67f2` |
| Different admission guards for downloads and seeds; separate waits for Plex and independently submitted items | One guard through lost replies; a shared publication wait owns checkpoints, wake-ups and expiry. The same commit removed 1,068 lines of unreachable chapter matching, not evidence of shared lifecycle behavior. | `64adaf6d` |
| Separate decisions about skipping previously tried releases | The engine reads the saved position, stops for fixed selections and advances only after rejection | `daa4e761` |
| Manual book requests adding a torrent directly from the API | Save the exact selection for the acquisition worker, including the order of parts | `01ae1b91` |
| Family package running a media probe; synthetic-only descriptor storage | Host runs the probe. The fourth family uses the shared cache even after a lost add reply | `920d7033` |
| Direct activation of a movie without staging; separate book, movie and episode restoration decisions | Shared promotion requires a staged version. When a request returns during removal, restore only complete, unoccupied items. | `0091604d` |
| Offline pre-38 converter, legacy SQL bootstrap and 13 duplicate conversion fixtures | Run the archived revision 38 build on isolated storage, reopen via current startup, and rehearse restoration under the same archived build | `8a9b0edf` |
| Separate recovery for an interrupted client add | One registration stage records an uncertain add before proceeding. | `6ed9b217` |
| Family-specific withdrawal decisions | One policy decides which acquisitions to stop and which to keep for other requests. | `db354d0b` |
| Separate book acquisition for each release in a multipart download | Each new source belongs to the actual acquisition. Reusing it for another version preserves the original file and transfer links. Existing standalone imports keep their identities. | `094dcbfe` |
| Parallel seed-only planning and execution | All four families use the same file and layout checks, client registration and recovery. The old receipt reader remains necessary for existing seeds. | `e8818552` |
| Temporary book holds on lost replies and independent seed acknowledgement | Recovery of a bound torrent creates no extra hold. A single transaction binds the observed torrent, records the outcome and releases the original hold. | `fd4eae8a` |
| Stopping recovery at the end of the saved alternatives | All four families can use a later replacement after an outage and restart. Inspection protects reservations without a final binding. | `cc9e9380` |
| In-memory TV retry and resetting the receipt publisher on a change of demand | The job resumes from its last submitted version and original verification deadline, without spending a failure. | `503c1e64` |
| Separate eligibility on restart, ranking checkpoint code and simulated final files | All families use one download plan. The fourth family adopts real torrent members with the same inspection as movies and TV. Its command adapter still exists. | `b264c38e` |
| Separate transfer and release lists for each version | A single ordered origin links each part to its exact acquisition, transfer and release. The database rejects mismatched pairs. | `f2b04906` |
| Separate direct item claim lookup and unprotected seeds awaiting first observation | One demand submission store. Every registered seed holds its file links before confirmation; a mismatch can remove the record without removing content. | `bb4eed7b` |
| First availability inferred from separate movie, TV, performance and item reads | The active publication write reports the exact newly available items. Replays and upgrades do not send another availability event. | `f1c7123f` |
| Unguarded replay of torrent changes after session expiry | Real Transmission and rTorrent clients revalidate at dispatch. | `bd0b9b9e` |
| Unrecorded download locations for item jobs and a second book edition constructor | Lost replies restore a durable transfer registration for every family. Single releases and ordered groups reserve an edition before dispatch. | `0d0eacb3` |
| Test client choosing the destination of a download | The worker reserves canonical storage before the client receives the torrent. | `1bd2a3d3` |
| Separate decisions about whether to retry a rejected release | Candidate history records the decision once. Replay respects it without repeating the family write. | `b811fe90` |
| Fourth-family torrent client contract, obsolete book asset picker and unused metadata module | Standard client snapshots and canonical files, with book quality and file selection in the book package. | `a76a93d8` |
| Video-only wait and completion layers, independent multipart submission loops | The worker observes the entire group before allowing partial output. One registration controller revalidates every slot and reconciles the last reply. | `e13111af` |
| Separate interpretations of missing or stalled transfers | One observer preserves the cause for recovery. A missing transfer can widen an eligible search without changing a fixed choice. | `ab61711c` |
| Group submission and observation in callers | Shared download plan; restart compares submitted and dispatched groups after a lost reply | `aadd756d` |
| Separate pressure discovery and restart cleanup wiring | One policy registry; album fixture answers Transmission RPC instead of implementing removal | `b70d5f2b` |
| Item-specific removal | Production Transmission session and tracker checks | `8fc15231` |
| Separate book and video provider retries | Shared discovery and cooldown policy | `10afd33e` |
| Caller-side completion sealing | Observer secures partial groups and checks local reuse before resume; imports revalidate files and torrent and can recover missing receipts | `c1163069` |
| Separate member file checks | Shared inspection, adoption and daemon identity checks for record-only removal | `afcde9c0` |
| Caller-selected restart offsets | Ordered receipts must match every position, including the final add | `0042ad2c` |
| Divergent seed recovery and control checks | Verify manifests and receipt identity across families | `9b18b969` |
| Duplicate replay, interrupted download inspection and promotion decisions | Shared ranking replay, transfer inspection and verified publication decisions | `7675a1c7` |
| Separate seed recovery waits | Shared provider and transfer waits | `fd606443` |
| Per-family `Unit`/`prepare` paths | Shared admission, transfer joins and feed handling | `ba7143ab` |
| Video replacement probe controller and duplicate selection | Shared discovery and recovery | `ba7143ab` |
| Direct book promotion at claim | Shared publisher sequence verifies readiness before promotion | `ba7143ab` |
| Test-only candidate garbage collector | Registered eviction path; maintenance-to-worker backedges removed | `ba7143ab` |
| Alternate admission via `startAcquisition` | Retired across 51 files. Family policy checks exercised injected coverage denial. | `9d2870b3` |

## Historical local results

Checks are behavior / architecture. A dash means not reported here.
Journey counts refer to local substitutes, not deployed integrations.

| Revision | App lines | Checks | Evidence and limits |
| --- | ---: | --- | --- |
| `5293da15` | 83,872 | 51/17 | Four paths enter one program; video ports (`a7b5805e`) and book routing (`1cccfa7b`) still delegate control. |
| `202b06e1` | 84,260 | 51/18 | Six writer checks passed; checkpoint schema, generated types and settings conversion added code. |
| `0c8529ef` | 84,153 | 51/20 | Video choices remain; book and album controller checks outstanding. |
| `83b17483` | 83,644 | 51/20 | Seven flagged controllers down to five; multipart delegation and album checkpoints remain. |
| `4e092b3` | 83,535 | 51/22 | First joint pass. Four [journeys](../test/architecture/journeys.test.ts) lose an add reply, reopen SQLite and verify transfer and item IDs. |
| `e0d17b08` | 82,788 | 51/22 | Four duplicate and shared demand journeys; TV admission below public catalog UI. |
| `967eff3d` | 83,019 | 51/22 | Four upgrades verify partial progress across two restarts, prior access and replacement bytes. Disc attachment requires client confirmation; album wiring separate. |
| `5249d53c` | 83,141 | 51/22 | Table and delete trigger retired. |
| `72f7f34b` | 83,243 | 51/22 | Revision 47 rehearsal below. |
| `b1e83562` | 83,316 | - | Stall, restart, lost replacement reply and restart; verify bytes, origin and one add per offer. |
| `8f9e5b07` | 83,265 | - | Book ranking through import; stalled volume advances without sibling search. Interrupted first-file import retries without search or add. |
| `64adaf6d` | 82,457 | - | Chapter matcher exceeded net reduction. Four families retained one ambiguous-add guard across reopen and none after reconciliation. |
| `920d7033` | 82,572 | 51/22 | Separate planning and publication still possible; album not registration-only. |
| `8a9b0edf` | 82,577 | 51/22 | 214 checks; 86,370 test lines. Mostly tooling and test deletions. |
| `e6d4f1b2` | 82,590 | 20 journeys | Monitor removes late mismatches without touching published bytes; not early mismatch or age retirement. Plans still separate. |
| `cc9e9380` | 82,783 | 24 journeys | Local pass only. |
| `b264c38e` | 82,967 | - | Album rejects truncated and redirected files; adoption does not prove command consolidation. |
| `0d0eacb3` | 82,989 | - | Four lost replies verify registration and location; album fixture still created layout until worker preparation became mandatory. |
| `ab61711c` | 83,029 | 51/22 | 24 journeys; quality extraction and wait removal offset by ownership, restart and storage checks. Family inputs still separate. |
| `c1163069` | 83,201 | 51/22 | 24 journeys before retirement coverage. |
| `0042ad2c` | 83,293 | 51/22 | 28 journeys including four retirement checks on both sides of minimum seed time, preserving files. Only 128 lines below baseline. |
| `ba7143ab` | 84,018 | 51/27 | 214 checks covering 51 requirements, 49 applicable journeys, 3,352 tests and 89,772 test lines. |

From `5e315ec3`, History tracked five scenarios per family separately from
the entry checks. Earlier blanks are unknown. Standalone book child jobs,
sibling recovery and ranking handoff were removed; historical job IDs still
identify files. Returning readers can publish committed sets without search,
but partial imports are not complete editions.

## Isolated migration and rollback evidence

Isolated Cyprus rehearsal: the revision 38 snapshot upgraded to 39 and
reopened successfully. A separate snapshot went directly from 38 to 40.
Both restored the original database under the old image. For 40 the snapshot
contained 605 attempts, 486 transfers, 2,616 files, 379 versions, 1,966
publications and 140 requests. Counts, foreign keys, integrity, and comparison
of custody, decisions, cleanup plans, saved copies and seed receipts passed.
These are rehearsals, not evidence of deployment.

The revision 41 rehearsal checked the approved download layouts against the
original storage roots, reopened the candidate with the dispatcher and restored
revision 38 under the old image. The four local journeys now lose the worker
lease after publication proof and restart before promotion. Each requires the
same verified files and only one version after restart.

At `5249d53c`, revision 38 to 45 compared registrations both ways,
preserved the ID sequence and both TV references, reopened the worker
and restored the old database on the original image.

At `72f7f34b` the isolated Cyprus rehearsal upgraded revision 38 to 47,
initialized the dispatcher and restored revision 38. The copy retained 605
acquisitions, 486 transfers, 2,616 files, 379 versions, 1,966 publications,
140 requests, 326 admissions and one removal intent. This was not a live
cutover.

The isolated revision 38 to 54 rehearsal compared both directions of
job-to-asset history and active destination grants, verified test markers,
started the candidate dispatcher and reopened the untouched backup on
revision 38. The upgrade fixture retries a failed two-format request with
only audio still reserved. This tested migration, not a new acquisition.
The seed receipt rehearsal read 2,721 saved operations and reproduced every
command fingerprint. The four local seed journeys check that file matching
happens inside the shared executor, not just that registration passes through
it. The selected-release path still uses its own job discovery and settlement.
No live rollout is implied by a rehearsal or local checks.

The isolated Cyprus revision 38 to 55 rehearsal matched all 347 source
records in both directions. It retained 606 acquisitions, 486 transfers,
2,616 files, 379 versions, 1,966 publications and 140 requests. The candidate
dispatcher initialized and the previous build reopened the restored revision
38 backup. The rehearsal opened the live database read-only.

At `ba7143ab`, an isolated Cyprus copy upgraded from 38 to 55 and reopened.
Counts held at 609 acquisitions, 486 transfers, 2,616 files, 379 versions,
1,966 publications, 140 requests, 2,616 version-file links and 550 source
pairs. After restoring the pristine copy, the old build reopened it at 38.

## Earlier checkpoint: `9d2870b3` (tree `96b04c0c59b7`)

Across `f005bc1c`, `fd606443` and `ba7143ab`, runtime dependency links
numbered 1,047, 1,028 and 1,031 respectively. Links into the worker fell
from 67 to 39 to 22. All three graphs were acyclic.

At `9d2870b3`: 1,055 runtime links, 22 into the worker, zero cycles.
Application: 84,773 lines (+1,352 from baseline); tests: 90,417 lines.
Local passes: 3,380 tests, 51/51 requirements, 49/49 applicable journeys
and 27 architecture checks.

Normal CI run `50555286707` passed all six validations. Receiver DNS failure
(`gaierror`) prevented publishing. Cyprus: `f005bc1c`, 0/12 journeys.

Remeasuring archived
`9d2870b3` separately: CT06 (admission) passed; CT07 (registration, assignment
and release pairing) and CT08 (verified item activation) failed.

## Committed checkpoint: `b8046a91` (tree `d6c8e56e742c`)

One writer activates verified versions. Admission, multipart handling,
eviction and recovery from content loss use common paths.

Local typecheck and `check:db-types` passed. The full suite had 3,412 passes
and zero failures. All 214 checks covering 51/51 requirements, 49 applicable
journeys and 30 architecture checks (including CT06–08) passed.

The runtime graph had 1,066 links, 22 into the worker and no cycles.
Application code reached 85,387 lines, 1,966 above the 83,421 baseline;
tests reached 91,139 lines. The size reduction target remains unmet.

The isolated Cyprus rehearsal passed: the copy upgraded from revision 38
to 56 and reopened. Counts matched the `ba7143ab` rehearsal above. Selected
choices, alternatives and coverage matched the source. Rollback restored
a byte-identical revision 38 database.

At this checkpoint CI still needed a fix for the historical Plex crash fixture.
`e7c2616b` fixed the Tailscale join in ordinary CD preflight. Neither the
preflight fix nor the isolated rehearsal proves deployment. Live Cyprus
remained at `f005bc1c`, with 0/12 production journeys verified.

## Verified checkpoint: `618077a0` (tree `875e0f144fea`)

One shared durable seed job per offer replaced the selected-only receipt,
acquisition reservation and continuation. Families supply explicit evidence.
Mandatory publication intents and shared restart handling replaced separate
movie and TV recovery selection and promotion during review.

Local passes: 3,418 tests, typecheck, DB types, runtime scripts, 214 checks
covering all 51 requirements, 49 common journeys, 30 architecture gates,
18 History tests and 8 boundary/writer regression tests. The corrected
SIGKILL worker upgrade gate covered rollback at both daemon acceptance
and Plex verification.

Compared with `f005bc1c`, runtime links rose from 1,047 to 1,072; links into
the worker fell from 67 to 22. Neither graph had cycles. Tests reached
91,252 lines. Application code grew to 85,380 lines (+1,959: 19,451 added,
17,492 removed). **This is not a material reduction.**

| Application path | Net lines |
| --- | ---: |
| `src/movies` | -915 |
| `src/tv` | -1,776 |
| `src/library` | -1,805 |
| `packages/lifecycle` | +2,015 |
| `packages/engine` | +1,637 |
| Other paths, including policy, host and bridge code | +2,803 |

Moving the rTorrent test lab would only reclassify code. The unrelated
chapter algorithms appear unused, but deleting them would be cleanup,
not lifecycle consolidation.

The isolated Cyprus rehearsal passed for `618077a0`. The snapshot upgraded
from revision 38 to 56, and the dispatcher reopened it. All counts matched
the `ba7143ab` rehearsal above. Rollback restored a byte-identical copy of
the pristine database, which the old binary reopened at revision 38.

Live deployment of `618077a0` remains unverified. The last confirmed live
Cyprus revision was `f005bc1c`.

## Committed checkpoint: `a2174811` (tree `e830121f1539`)

This commit retired the separate `reviewedChoices`, `snapshotRanking`
and `worker/book-selection` paths. An independent source-only review traced
shared admission, reviewed pages, recovery, multipart handling, activation,
seeding, retirement and durable retries. It found no material competing
writer or surviving controller.

The sole blocker was that album tests supplied ranking and coverage.
The private album package now owns ordering, completeness and coverage.
The reviewer rechecked reversed disc inputs and the fallback-first
integration case and withdrew the blocker. This review establishes neither
production journey results nor a material reduction in application lines.

At this commit: 85,319 application lines, 91,446 test lines, 1,071 runtime
links (22 into the worker), zero cycles. Passed: 51/51 requirements (214
checks), 49/49 applicable journeys and 30 architecture gates. All six
validation jobs in Actions run `50563247202` passed. Deployment failed
the reachability check before image publication. No rollout occurred.

An isolated Cyprus copy upgraded from revision 38 to 56 and the dispatcher
reopened it. Counts matched `ba7143ab`. Rollback restored a byte-identical
revision 38 copy. Live remains at `f005bc1c`, revision 38, with no completed
production journeys on the replacement.

Read-only aggregate (2026-12-20 UTC): six marked test requests, five
released and one still testing. Three were one day old and three were
five days old. None reached 30 days. Each had a linked registration with
fresh evidence of fewer than 30 actual seed days. None qualified for test
retirement; the seed requirement cannot be bypassed.

## After `a2174811`: isolated snapshot

**S02 regression:** After an empty search, a matching registered-catalog
RSS offer started no acquisition (expected 2 lifecycle jobs, got 1).
After the fix, 68 focused tests passed. They verified publication of the
missing album across restart without another title search, exactly one
registration, and safeguards against duplicate work on replay and
acquisition after withdrawal.

The snapshot uses one shared download binding, checks filesystem and seed
eligibility, and makes web forwarding explicit and typed. Bridge removal
remains pending until after schema 56 is deployed.

**S02 shared retry (red to green, rechecked):** Withdrawing the original
requester could strand RSS acquisition despite remaining demand. Retries
now follow the surviving shared item across restart.

**D06 adoption (focused verification):** Manual import now
admits the release and writer atomically, rejects changed files, preserves
explicit volume order and handles replay after a lost acknowledgement.
The scanner adopts ordered audio in place without replacing a published
edition on rescan.

An independent re-trace cleared both blind audit findings. All 372 focused
tests passed, including the archived-worker case. The books and
library-performance Chrome suites passed, covering a real worker and
the refreshed edition.

Application size is 85,214 lines against an 83,421-line baseline. Removing
the deferred converter would leave 84,384 lines. The audit found no large
lifecycle deletion. The size goal remains unmet; that does not justify
removing unrelated features.

## Committed checkpoint: `05472378`

Removed direct synchronous RPC publication, scanner writes, the registration
success wrapper and video intent, the TV audit cache, duplicate tRPC handlers
and requester-pinned RSS retries.

Full main passed 3,436 tests, 219 checks covering 51/51 requirements,
49 local journeys and 30/30 architecture gates. The dashboard confirmed
these results. Runtime graph: 1,073 edges, 22 into the worker, no cycles.

The isolated Cyprus rehearsal upgraded revision 38 to 56 and restored
the pristine revision 38 copy. Counts held: 609 acquisitions, 486 transfers,
2,616 files, 379 versions, 1,966 publications, 140 requests, 2,616
`version_files` rows and 550 source pairs.

All six validation jobs in CI run `50566889314` passed, but the reachability
preflight timed out before deployment.

## Production evidence: 2026-12-20

Confirmed live SHA `484f0fdc`, schema revision 56, no active fence. **4/12 passed.**

| Journey | Live evidence |
| --- | --- |
| Ebook | Pass. Book 82, job 370737 seeding. Podible's `loadEpubEntries` opened imported asset 162 and read 16 text entries. Kindling UI not tested. |
| Audiobook | Failed. Book 82, job 370736: invalid selection. No playback proof. |
| Movie | Pass. Job 370731: verified the exact linked file, Plex identity, path and size. HTTP 206 returned the requested 16 bytes. |
| TV pack | Pass. Job 370732 paused the stalled transfer. One replacement supplied all six episodes. Each active episode matched its linked file and the exact Plex identity, path and size. |
| Partial fulfillment | Not passed. Book 82 test released after ebook success; continued actionability of missing audio not verified. |
| Shared demand | Unverified: second request without a redundant transfer. |
| Recovery | Unverified: resumption without a duplicate client effect. |
| Upgrade | Unverified: replacement verified before promotion with prior copy protected. |
| Local reuse | Unverified: new claim fulfilled from an existing version without downloading. |
| Cross-seed | Unverified: same content registered and seeding without repair downloads. |
| Seed protection | Pass. All seven registrations across six earlier tests had under 30 actual seed days and were present before and after a completed stewardship run. |
| Retirement | Unverified: eligible registration retired with unrelated content and claims intact. |

**Local only:** `bun scripts/history/boundaries.ts` passed BD01-14, including
the new checks on `packages/application` contracts, capabilities and providers.
Startup now accepts fresh databases or valid revision 56 installations only;
it no longer migrates pre-56 databases.
