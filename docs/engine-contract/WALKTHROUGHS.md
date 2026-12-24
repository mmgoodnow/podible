# What the engine would do

[Stage 0A contract](README.md) · [Interface examples](README.md#checking-the-contract) · [Acceptance plan](../engine-acceptance.md)

These examples describe the decisions the replacement must make. The example records in `examples.ts` illustrate the interfaces. Runtime verification is pending.

## Episodes arriving one at a time

Suppose a viewer wants the next season. These are illustrative arrival times.

| Time | Observation | Required response |
|---|---|---|
| 20:00:00 | An approved source pushes a clear match for the first aired, missing episode. | Begin the ordinary checks now. Once eligible, dispatch the add without waiting for more releases. |
| 20:00:10 | A second listing has two plausible episode numbers. | Keep its uncertainty local. It cannot delay the first episode. |
| 20:00:30 | The next episode arrives with a clear label. | Evaluate it now, even with an optional model request still outstanding. |
| 20:05:00 | Twelve episodes have arrived. | A background pass can revisit unresolved relationships using the accumulated context. No actionable episode waited for this pass. |
| Next RSS poll | The first release reappears under another provider ID. | Recheck source evidence, current coverage and in-flight work. Preserve the first receipt time and avoid a duplicate add. |

A timing check should hold the model and the next feed response open while the first eligible episode reaches the client. Confirm that unrelated work cannot keep deferring it. Record actual latency separately. No numeric deadline is assumed here.

## Two torrents for one recording

In the example records, `A/41` says “Salt Road 1 of 2” and `A/42` says “SR II [NK][GA]”. Here is one possible run with optional assistance enabled.

| What arrives | What Podible saves | What the engine asks for next |
|---|---|---|
| Results for the same work and format | Batch `b7` with both original titles and discovery queries | `read-listings(b7)` |
| First reading | A likely part 1 and an unresolved second listing | One `assist(b7)` and its deadline |
| Two cited suggestions | A possible relation between titles and the span containing `II` | `read-listings(b7, h7)` |
| Second reading | Positions 1 and 2 in one group. Only the first actually states a total. | `get-file-list(A/42)` only. Its interpretation depends on the extra context. |
| Declared list for A/42 | Exact release revision, indexed paths and sizes | `read-files` on this one release |
| A different narrator is named | Conflict against the second contribution for this recording | Reconsider the remaining listings. Keep A/41. No transfer is started for the rejected mapping. |
| A compatible replacement for part 2 | A new batch revision with the original and replacement leads | Read that batch. Check just the selected replacement and remaining uninspected contribution, one at a time. |
| Both lists support the pairing | The intended location, client target, file list and reservations for each add | A separate `add` for each missing transfer, subject to fresh authorization |
| Reply lost for the second add | Unknown outcome for its exact intent | `reconcile` against the same client, target and location. No competing replacement. |
| Both transfers complete | Per-member completion and observed physical bindings | `inspect` and `read-files` on each observed revision. Recheck identity, membership, ordering and format. |
| Both parts check out | One private version with ordered positions 1 and 2 | `publish`, then `check-publication` if needed |
| Destination proves those exact files playable | Proof, current winner and owner revisions | `activate` once and queue eligible first-availability notices |

With assistance off, save the first reading. A still-plausible unrecognized hit can consume one inspection slot. If the filenames do not establish the pairing, try another lead within budget. There is no model dependency and no guarantee of equal recall.

Suppose a GraphicAudio search returns numbered releases without the word “GraphicAudio” in their titles. Preserve the search association as a clue. Check the actual performance and count any duplicate part once.

### What “enough parts” means

| Saved evidence | Decision |
|---|---|
| One offer covers 1–5. Five other offers each cover one of those five parts. | Both cover five positions. With equal quality and no existing data, prefer the single transfer. |
| Parts 1 and 3 of 3 are present. | Keep both. Seek position 2. Never activate a gap. |
| Parts 1–3 with no end marker and no known gap | After verification, publish 1–3 as best effort. Keep the end open. If a supported “3 of 5” is already known, seek 4 and 5 before first publication. |
| MP3 parts 1 and 3 plus M4B part 2, with a single-format rule | No compatible set. Preserve each contribution for a later arrival. |
| Two incompatible advertised totals for the same run | Keep the conflict scoped to that interpretation. Check the selected release's files before joining. Taking the larger total cannot resolve it. |
| One complete M4B and one complete MP3 set | A preference change can reverse the winner from the same readings. A profile change never needs another model call. |

A group is a proposed relationship, scoped to the work and recording evidence. Reconcile a group across revisions using stable contributing identities and compatible edition evidence. A model-generated name, a publication year or the last seen number alone cannot join two recordings.

### When another part turns up

In these examples, parts 1–3 of one recording are verified and already playing. The user still wants the book. The original acquisition has finished.

| Later discovery | What happens |
|---|---|
| Part 4 of the same recording | Fetch or reuse only part 4. Keep 1–3 playing while it is checked. Prove the longer version at the destination, then switch to 1–4 and preserve the listener’s place. The end may still be unknown. |
| Part 5 appears before 4 | Keep 1–3 available. Retain 5, seek 4 automatically and switch only when 1–5 are ready. |
| Part 4 says “4 of 6” | Seek 4–6. Keep 1–3 available. The known missing ending prevents publication of just 1–4. |
| The same feed entry appears again after a restart | Reuse the saved attempt. Reconcile a lost add reply with the client. No duplicate download. |
| An alternate narrator’s part 4 | Keep it separate. It creates no gap in the current recording. |
| A trusted source confirms part 3 was final | Record the end. No transfer, file rewrite, new version or repeated availability notice. |
| Part 5 appears while 1–4 is awaiting publication proof | The extent revision changes. Recheck the pending switch against the latest evidence, reuse part 4 and continue through 5. |

Before **first** publication, a recording with positions 1, 2, 3 and 5 has a known gap. Hold it until 4 is present. A recording with only part 2 also waits. The continuity rule protects listeners who already have a playable version.

## Why an anime title can change the episode

These illustrative examples assume the catalog contains the indicated scoped names and mappings. The reader can validate a proposed interpretation against that evidence even when a model helped recognize the name.

| Input | Useful hint or local parse | Deterministic check | Expected |
|---|---|---|---|
| Tower of Druaga – Sword of Uruk – 04 | Match the run title with omitted articles | The supplied run table contains local 04 and no competing scoped match | S02E04 |
| Code Geass R2 TV [20 of 25] | Associate R2 with the run and 20 with the local episode | 25 is a count. The row for 20 belongs to R2. | S02E20 |
| Tegami Bachi (REVERSE) – Letter Bee – 29 (04) | Reordered alias, two labels | Overall 29 and local 04 agree on one subject | S02E04 |
| Attack on Titan The Final Season Part 2 – 01 | Identify the second run of the final season | Confirm the supplied title relationship and local row. A guess from “01” alone is insufficient. | S04E17 |
| SPY x FAMILY Part 2 – 01 | Bind the complete scoped name to the second run | Local 01 refers to 13. The shorter series name alone cannot override the explicit run. | S01E13 |

A missing table or unsupported alias leaves the corresponding case open. No new episode ID can come from the model.

**Several numbers do not necessarily mean several episodes.** For *Kuroko's Basketball* the possible matches for 51 were `{S02E24, S03E01}`. The explicit season label S03E01 narrows that to one. With just 51, keep both unresolved. With S02E01 and an overall number that maps only to S02E02, reject the pair. Never erase the inconvenient number.

- `S02E02 - 014` can be the same episode labeled twice. `S02E02-E14` explicitly names a range. A decimal special stays separate from regular episode numbers.
- Ignore samples and patch archives for primary coverage even when their filenames identify a real episode.
- “Dual Audio” and English subtitles leave the spoken languages unconfirmed. Probe the tracks. A hard English speech requirement fails with Japanese and French speech only.
- If a catalog update renumbers an episode, retain its stable subject ID. Reread affected candidates. A changed display number alone cannot detach a playable file.

## What happens after selection

**Shared pack.** Alice requests episodes 1–5 and Bob requests 4–8. A pack covers 1–5 and one file contains 4 and 5. Save two bundle claims for that member and count one transfer. Seek 6–8. Alice withdrawing removes her demand and future notices. Bob's ownership still protects the pack.

**Progress.** While a viewer watches, sample the client for live bytes, rate and ETA. An absent value is unknown. Persist milestones, per-member last progress, checking, moves, failures and completion. A scheduled `transfer-poll` recovers a missed event after restart. A `no-progress` wake can revisit a stalled part while another advances. Reporting 100% in the UI grants no publication authority.

**Same files, another tracker.** Use a saved offer and compare names, sizes, layout and trusted bindings. Keep distinct source and client registrations. Add with protected read-only access to existing files only after a precise match. Skip uncertain bindings. Never assume shared tracker hashes, redownload into a shared file or scan every byte. Once seeding, both registrations are ordinary transfers with separate authority and obligations. Losing write protection can stop the affected managed registration. Neither registration owns the active edition.

**Bad copy.** Run cheap deterministic safety and identity checks on every candidate. If a listener reports that part 2 of version 7 plays the wrong book, verify that the listener received that version. Save the report against the exact mapping. Reuse the valid first part and try another second part, without requiring a quality improvement or human confirmation. If version 8 has already fixed it, retain the report as history. Repackaging the same rejected file under a new URL cannot reset the attempt budget.

**Upgrade race.** A movie is streaming from version 4. Version 5 and version 6 are being checked. Version 6 wins first. A late proof for 5 cannot switch from 4 anymore. Reload the current policy, demand, files and winner and compare against 6. The user's separately requested 4K copy has its own item. A delayed Plex scan causes another publication check, never an extra download.

**Unplug the readers.** Save both EPUB and PDF bundles, then reverse the preference. Selection from the same saved readings can change. Turning off `step` instead prevents a rescan, manual import, report, feed or cleanup operation from activating or retiring a copy.
