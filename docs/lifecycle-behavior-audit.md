# Lifecycle behavior audit

Start with what a person requested and what we know about the files, not
which worker happened to receive the job. A family can interpret the evidence.
It should not choose the polling interval, retry budget or transaction boundary.
An old test of a job count is not evidence that the user needs that many jobs.

## Changes in the worker

| Same situation | Previously | Common behavior |
| --- | --- | --- |
| A request ends after another person or a manual choice joins | Book downloads read a job flag; video maintenance checked request membership | [Check the acquisition](../packages/lifecycle/attempts.ts) and the complete transfer before intervening. A manual choice can keep a download alive while the request still identifies the other parts to resume. Missing members are not withdrawals. |
| A transfer loses a consumer link | A surviving owner could look exclusive, or an empty registration could look abandoned | [Check the exact set](../packages/lifecycle/inventory.ts) before pause, recheck, reassignment or retirement. Intentional detachment updates that set; missing evidence blocks control. |
| Restart after selecting a release | Books copied the tail into a separate record, video embedded it in cross-seed evidence and album jobs carried it inline | [One private ranking](../src/worker/selection.ts) binds the position and complete choices to the acquisition and baseline. Ordered parts belong to one choice. An interrupted registration is not permission to advance. |
| Exhausted ranking | A failed book transfer could start another three attempts | [One search budget](../packages/engine/choices.ts) follows the choice across jobs. Duplicate offers and parts are not extra attempts. A child recovery job and its interrupted parent cannot independently advance the same submitted edition. |
| The client reports that a seed doesn't match the local files | The feed entry disappeared before the client stopped, so a failed stop could make the source look safe to retire | [Keep the file links](../src/media/cross-seed-state.ts) until confirmed removal. A pending download add, another owner or unresolved source blocks the operation. Confirmation releases only that operation's links, even after restart. |
| A second download or a changed decision after import | A movie decision could replace the source recorded for an existing file | [Record the actual transfer and offer](../packages/lifecycle/inventory.ts) together. A late attachment must match the original claim. Changing an edition's files still requires permission to use the registration. |
| A second consumer appears while inspecting a stalled transfer | Movie and TV controls only saw other attempts from their own catalog | [Check every binding](../src/db/lifecycle/transfer-links.ts) before and after inspection. Require an open owner for recovery. A missing owner, unrecognized consumer or seed link blocks pause and recheck. Movie withdrawal also requires evidence that requests ended. |
| No results yet and an indexer is unavailable | Books waited, video could review nothing, and TV could cache the outage | [Wait for missing results](../packages/engine/choices.ts) without spending a review on an empty batch. Accept a good result without waiting for every indexer. |
| No completion events, 90 seconds left, 5 second poll setting | Ebook checked every second, audiobook every two, video every five | [Use remaining bytes and speed](../src/worker/media-completion.ts) for all: two seconds. Event-driven waits are unaffected. |
| An event or deadline wakes a download | Some paths could reuse an earlier recovery decision | [Subscribe before reading](../src/worker/transfer-wait.ts). Keep progress and outage timing across restarts, not the verdict. Recheck the client even after a completion event. |
| Another batch is already downloading the right pack | A test worker waited but the SQLite worker could skip straight to another search | [Bind the second consumer](../src/worker/attach-download.ts) and checkpoint together after rechecking the live job and matching evidence. The original writer still starts and seals the download. A second consumer can read completed files, not stop or restart the writer. |
| Plex notification or timer fires | Retried behind different completion hooks | Check the exact path again in both cases. A missing path can still appear; a provider failure is not a missing path. |
| Download finished | Books scheduled a separate import, video continued | [Checkpoint inspection](../src/worker/downloads.ts) and continue. If the worker dies, resume without another transfer. Keep the requested edition and part order. |
| A confirmed bad release | Individual handlers chose whether to search again | [One replacement rule](../packages/engine/acquisition.ts). A fixed selection cannot silently become a different release. A storage outage is not a rejection. |
| Several releases would fulfill one request | Books could enqueue every edition; video could discard the rest of the review | [Rank distinct choices](../packages/engine/choices.ts). Start one complete choice, including all its parts. Only a confirmed rejection can advance to a reviewed backup. A possible cross-seed is not permission to download. |
| Several parts of a book fail | Each part could start a new recovery search | [Bind recovery to the edition](../src/worker/book-selection.ts) before starting the first part. Even with no backups, both failures share a single search. A failed registration with no active download isn't a successful handoff. |
| Restart during a search | A different indexer could offer the rejected torrent again; a resumed TV inspection could strand the job | [Remember rejected offers](../packages/engine/choices.ts) by key and torrent hash within the same acquisition on shared storage. Reuse the saved probes only for the original transfer. A different search can reconsider the same files. |
| Restart after selection but before registration | Movie and TV could repeat search and review; books saved the search but not the quality review | [Resume the approved choice](../src/worker/selection.ts) only with the same comparison rules and intact evidence. Check release health again before use. |
| Client accepted a download but the reply was lost | Books could submit it again or forget it after a hold | [Inspect the exact registration](../src/media/transfer-manager.ts) before changing course. Account for an accepted transfer even if the request is no longer eligible. Do not fetch an already submitted part again. |
| Reusing files from a known defective release | Books and TV could miss evidence checked for movies | [Check release and transfer identity](../src/media/release-health.ts) during selection, before starting a transfer and when reusing files. Prefer proven file origins to failed sibling attempts. Ambiguous evidence can veto reuse, never authorize replacement. |
| Same file and torrent, second consumer | Movie and TV retention could miss versions outside their catalog views | [Check every version membership](../src/db/retention-relations.ts) before proposing removal and again before executing it. |
| Cleanup after many searches | TV execution stopped after 20 historical attempts, TV previews after 100, movie previews after 5,000. A closed attempt could hide a running job at the final check. | [Check conflicting writers](../src/db/lifecycle/retention-claims.ts) at preview, admission and execution. Terminal jobs and historical membership are not conflicts. An unowned open acquisition, live or unverifiable job, pending publication or library rebuild blocks cleanup. |
| Combined audiobook and ebook on shared storage | Only one format could use the torrent | [Join one registration](../src/media/book-torrents.ts) for the same book when the files support both formats. Inspect and publish each separately. A late join cannot restart a seed-only transfer. |
| Last ordinary request ends during discovery | Books could create a new library claim and keep acquiring | [Preserve the withdrawal](../src/db/lifecycle/request-reads.ts). Settle any pending add but don't start a new download. Recheck for returning demand in the terminal write. |
| A new item request arrives during cleanup | Catalog history missed independent claims and dated a new episode by the original series request | [Read the item's own demand](../packages/lifecycle/demand.ts). Respect grace at planning and execution, even after restart. Restore proven bytes; never report an unlinked copy as present. |
| Last ordinary request ends after handoff | Only movies reconciled a running download | [Pause only an incomplete, unneeded transfer](../src/media/transfer-controls.ts). Recheck claims after client inspection. Keep the registration. A manual choice, unknown consumer, seed or still-wanted part protects the transfer. |
| Replacing a rejected release | Permission could change between checking demand and writing a replacement | [Decide and record together](../packages/engine/acquisition.ts), with the same transaction boundary for each family. |
| Removing a completed torrent after a crash | A matching hash and files could let the item worker remove a replacement. An orphan retry could forget seed time since the last collection. | [Pin the registration and tracker set](../packages/engine/retirement.ts) and reject regressing counters across dispatch attempts. Only a proven unused, all-tracker-unregistered orphan can waive the minimum. A lost reply is not proof of absence. |
| A second item uses the old file | Pack cleanup counted links. Test withdrawal could miss other claims and shared publications. | [Follow ownership through the files](../packages/lifecycle/retirement.ts). Prove exact history, reject missing membership and check the entire withdrawal before changing a selection. A registration can be retired without deleting data. |
| Two workers want the same torrent | Item retirement and maintenance had separate pending lists and could miss each other's work. | [Claim the registration once](../packages/lifecycle/registration.ts). Wait for producers, block reuse until removal is settled, and recover from the claim itself after restart. |
| A retry submits different files for the same acquisition | TV refused the conflict; movies returned the old ID. | [Compare the recorded version](../src/db/lifecycle/video-members.ts), including order, coverage and facts. Only identical retries may reuse the ID. |
| Another publication uses a lost file | Recovery checked only selected movies and episodes. | [Check the published items](../packages/lifecycle/versions.ts), including other families and staged versions, before invalidating a selection. |

On isolated converted databases, a [synthetic published version](../test/fixtures/shared-version.ts)
used a movie or episode file and its exact transfer. Both previews still
allowed eviction. Adding the consumer after queuing also passed both final
checks. All four cases now block eviction. This does not establish whether
such a file exists on a live installation.

## Open differences

These are code-review findings, not counts of production failures. Reproduce
each with the same inputs across consumers before marking it fixed.

| Situation | Difference to eliminate | Product rule to test |
| --- | --- | --- |
| Same files, different discovery trigger | [Backfill](../src/media/cross-seed-backfill.ts), RSS, explicit performances and season promotions do not always retain or use the same matches | Use retained files and proven coverage, regardless of discovery path. A seed-only registration never authorizes downloading missing pieces. |

Keep ordered book parts, explicit performances, independent formats and
quality choices, episode coverage, aired status, season consent, indivisible
files and publisher-specific verification. Do not extend automatic eviction
to items without a policy and sufficient evidence of eligibility.
