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

At `0042ad2c`, 51 requirements, 22 architecture checks and 28 local
journeys passed. The four added journeys checked retirement on either
side of the seed-time limit without deleting the files. App size was
83,293 lines, just 128 below baseline. The checks do not establish that
every family uses the same controller or that Cyprus runs this build.

At `c1163069`, the shared observer took over sealing completed downloads.
All 51 requirements, 22 architecture checks and 24 local journeys passed.
The app was 83,201 lines. The next journey checks retirement separately:
an early attempt must leave the seed alone, and an eligible removal must
preserve the files. Earlier revisions have no result for this journey.

At `ab61711c`, all 51 product requirements, 22 architecture checks and 24
local journeys pass. The app is 83,029 lines, only 392 below the baseline.
Moving quality rules out of the book service and removing duplicate waits
did not offset most of the new ownership, restart and storage checks.
The family workers still assemble their own acquisition and publication
inputs. The package-only extension goal and code reduction are not met.
Local journeys are not Cyprus verification.

At `e6d4f1b2` the 20 local journeys include a late piece mismatch after
each family's successful seed job. The scheduled monitor removes the bad
registration and leaves published bytes intact. This is not evidence of
age-based retirement or of handling a mismatch before the job finishes.
The tree has 82,590 app lines (831 below baseline). The size target remains
open. The common acquisition runner still receives independently assembled
plans from book, video and item workers. Passing through that runner alone
does not prove those adapters contain only domain knowledge.

Run `bun run acceptance` on the staged tree. It records the existing behavioral
gate and the separate architecture matrix. `python3 -B scripts/history/consolidation.py`
returns nonzero until all architecture checks pass. See History at
http://127.0.0.1:8765/#acceptance. The baseline is 6/22; 51/51 behavioral
checks were green on that revision. Neither number alone proves completion.

| Check | What would fail it |
| --- | --- |
| DL1-4 | Retained controller blocks, including moved copies. Review matches for legitimate extracted domain knowledge. |
| BD01-08 | Missing packages, incomplete independent typechecking, forbidden dependencies or engine family dispatch. |
| WR01-06 | Missing authority, competing writers, parallel state or unresolved writes. |
| EX01-04 | Album publication fails or real request handlers instantiate a different acquisition program. |

The runtime comparison checks program identity at entry. It does not rule out
delegation after entry. Review downstream effects, not just the entry point.
The deletion scanner detects substantial matching blocks, not semantic clones.
Check the ledger against the diff and the independent review.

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

At `0d0eacb3`, 82,989 application lines remain. The four lost-reply
journeys check the database registration and location. The album fixture
was still creating the download layout instead of checking it at that
revision. Its read-only replacement now requires the worker to prepare
the files before the client writes anything.

At `b264c38e`, 82,967 app lines remained (454 below baseline). The fourth
family now rejects truncated and redirected files in the inspection test.
Neither moving selection and publication code nor testing actual file adoption
constitutes retirement of its independent command path.

The isolated Cyprus revision 38 to 55 rehearsal matched all 347 source
records in both directions. It retained 606 acquisitions, 486 transfers,
2,616 files, 379 versions, 1,966 publications and 140 requests. The candidate
dispatcher initialized and the previous build reopened the restored revision
38 backup. The rehearsal opened the live database read-only.

At `cc9e9380`, all 24 local journeys passed. App size was 82,783 lines,
638 below baseline. Local execution still does not establish live rollout.

At `8a9b0edf`, the unchanged matrix passed 214 checks covering 51
requirements and 22 architectural checks. The deletion mostly affected
test and migration tooling: 86,370 test lines and 82,577 app lines remained.

At `920d7033`, 82,572 app lines remained, 849 below baseline. All 22
architecture checks and 51 behavior checks passed locally. These checks
still allow separate planning and publication wiring behind the shared
controller. The fourth family is not yet a registration-only change.

At `64adaf6d`, 82,457 app lines remained, 964 fewer than baseline. The
chapter matcher alone accounted for more than the entire reduction. The
four-family stalled transfer test now observes one guard after an ambiguous
add, the same guard after reopening SQLite and none after reconciliation.

At `72f7f34b` the isolated Cyprus rehearsal upgraded revision 38 to 47,
initialized the dispatcher and restored revision 38. The copy retained 605
acquisitions, 486 transfers, 2,616 files, 379 versions, 1,966 publications,
140 requests, 326 admissions and one removal intent. This was not a live
cutover. The local checks passed (22/22 and 51/51); app size was 83,243
lines, only 178 below baseline.

At `4e092b3`, all 22 architecture checks and all 51 behavior requirements
passed together for the first time. The app still had 83,535 lines (+114).
The four local [request journeys](../test/architecture/journeys.test.ts)
lose an add reply, reopen the database and check the actual transfer and
verified item IDs. They substitute external clients. They do not establish
production rollout or rule out independent control inside worker callbacks.

At `5293da15`, 51/51 behaviors and 17/22 architecture checks passed.
The four acquisition paths enter the same program, but substantial control
flow still lives in the callbacks. Moving movie and TV code to ports in
`a7b5805e` and routing books through the program in `1cccfa7b` did not retire
those controllers. App size was 83,872 lines (+451).

At `202b06e1` all six writer checks passed, moving architecture to 18/22.
All 51 behavior checks passed. Checkpoint schema, generated types and the
conversion from settings storage raised app size to 84,260 (+839). This is
not a retirement of the controllers or of all conversion code.

At `0c8529ef`, 20/22 architecture checks and 51/51 behaviors passed.
Ten movie and TV modules were removed. The app still had 84,153 lines
(+732). The video pipeline still contains format-specific choices. The
execution probes show a common program at entry, not full end-to-end parity.
The two remaining controller checks cover books and the synthetic family.

At `83b17483`, all 51 behaviors passed. Architecture remained 20/22, with
five flagged controllers instead of seven. The app measured 83,644 lines
(+223). Removing the standalone download runner does not eliminate book
coordination: delegating a multipart transfer still has a separate path.
The album still has separate selection and registration checkpoints.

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

At `e0d17b08`, the 51 behavior and 22 architecture checks pass. The
82,788 app lines are down only 633 from baseline, not a material reduction.
All four local journeys now exercise duplicate demand and a second person
sharing the published files. The TV test uses request admission below the
catalog selector; it does not prove a second viewer can use the public UI.

At `967eff3d`, the checks still pass but app code grew to 83,019 lines,
only 402 below baseline. The four local upgrade journeys now check partial
progress through two restarts, continued access to the previous version and
the contents of the replacement. A selected disc is no longer counted as
attached until the client confirms it. The fourth family still supplies its
own client interface, selection and publication wiring.

At `5249d53c`, all 51 behavior and 22 architecture checks passed.
Application code measured 83,141 lines, just 280 below baseline. The missing
table and its delete trigger are progress on ownership, not a substantial
reduction in size. The isolated upgrade from revision 38 to 45 compared
registrations both ways, preserved the ID sequence and both TV references,
reopened the worker, and restored the old database on the original image.

At `b1e83562`, 83,316 app lines remained, down 105 from baseline.
The local recovery journeys exercise a stalled transfer and worker restart,
then lose the reply to the replacement add and restart again. They check
the published bytes and their transfer of origin, and require exactly one
add for each offer. The external clients are substitutes, not Cyprus.

At `8f9e5b07` (83,265 app lines), new book requests no longer finish at torrent registration. One worker owns
the ranking, downloads and imported files, including partially finished sets.
A stalled volume can advance the same ranking, not schedule a second search
in competition with its siblings. The interrupted import test cancels after
the first file and retries without another search or torrent add.

The worker no longer accepts standalone book downloads. Removed the child
job, sibling recovery queue, and ranking handoff. Historical job IDs still
identify imported files. A reader returning after all files were committed
can publish them without another search. Partial imports are not complete
editions. This does not yet unify book and video selection.

As of `5e315ec3`, History displays five local scenarios for each of four
families, separately from the original 22 architecture checks. The entry
checks only compare generator identity. The journeys run the worker across
restarts and check actual outcomes. A blank history before that commit is
not a failure or a pass. Neither suite proves the absence of a second
implementation, or that any particular build is running on Cyprus.

At `aadd756d`, the common download plan became the sole caller of group
submission and observation. Restart tests compare the actual submitted
group with the one dispatched by the shared plan, including a lost reply.
At `b70d5f2b`, pressure discovery and restart cleanup use a single registry.
The album fixture now answers Transmission RPC rather than supplying its
own removal proof and removal implementation. Its separate item selection
and retirement inventory still need consolidation.

At `8fc15231`, the fourth family stopped implementing removal itself.
At `10afd33e`, provider outages stopped taking separate book and video
retry paths. The shared observer now secures completed downloads before
inspection, including partial batches. It also owns the checks before
resuming a download that reuses local bytes. Imports still validate that
the files and torrent have not changed since observation. A restart or
direct import without a receipt can recover it from storage.

At `afcde9c0`, shared member inspection and adoption replaced separate
file checks, and removal uses the same daemon identity check for all four
families. At `0042ad2c`, the shared transfer group took over restart
position. Callers no longer choose how many transfers to skip: each saved
receipt must match its position, including after the final add.

## Production evidence required after rollout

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

Record revision, safe request identifier, verified outcome and cleanup state.
Count each scenario once. An external outage or unavailable source is not a pass.

| Journey | Required end state |
| --- | --- |
| Ebook | Imported file opens through the reader |
| Audiobook | Playable audio bytes and correct requested recording |
| Movie | Verified file in Plex and successful range read |
| TV pack | Each requested episode verified against its file |
| Partial fulfillment | Independent success retained; missing item still actionable |
| Shared demand | Second request causes no redundant transfer |
| Recovery | Interrupted operation resumes without a duplicate client effect |
| Upgrade | Replacement verified before promotion; prior copy protected |
| Local reuse | Existing version fulfills a new claim without downloading |
| Cross-seed | Same content registered and observed seeding without repair downloads |
| Seed protection | Ineligible test registration retained through a cleanup pass |
| Retirement | Eligible test registration retired; unrelated content and claims intact |
