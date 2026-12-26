# Stage 2C · Who decides whether to start work?

This checkpoint uses the isolated replacement checkout and new SQLite
databases at schema revision 59. The comparison is [Stage 2B](engine-stage-2b.md),
tree `dce476ed00a8`. The existing release stays in service.

## What changed

Previously the feed query skipped movies and episodes with a playable
version. It made an exception for audio. Admission could then decide that
an item was already satisfied. The decision function could only see what
survived both filters.

Now the feed finds items covered by live, unsuspended requests. Its matching
function sees only item references from prospects, leads, conflicts and
unresolved alternatives. The database adapter loads the current copy, request
and ownership facts separately. Each relevant group goes to the same pure
`step` entry point with a `consider` event, even if no acquisition exists.

| Evidence | Recorded outcome |
| --- | --- |
| A 1080p release while the search for a missing item is asleep | Deliver to the waiting owner |
| The same 1080p release over an active 720p version | Open one replacement |
| A second source during the replacement | Deliver to the existing owner |
| A tie, then a weaker copy after the switch | Ignore both, with no new acquisition or file list |
| An item with an unverified current copy or uncertain eligibility | Remember the evidence without authorizing a replacement |
| A matching book part beyond the playable prefix | Reconsider the recording under the same edition and coverage rules |

This decision can open work, deliver evidence, retry delivery, remember or
ignore it. The ordinary acquisition still needs to check the file list, space,
authority and the actual files. Its recorded effect is the only permission
to contact the download client. The database keeps the discovery input and
result, including no-ops. Reservation and assignment commit with them. A
replayed, altered or escaped grant cannot start another acquisition.

## What was deleted

The former book, TV and movie feed handlers and the callback-based dispatcher
are gone. The old work and retained-feed handlers, independent book demand
and family policy helpers, and unused movie and TV selection and promotion
code are gone too. The old reuse feed was already disconnected. Its job name
is retained to make unfinished integration visible. Backfill still has live
callers and its matching and duplicate protections remain tested.

The tests that required the old handlers now inspect the shared worker's
actual grants and committed decisions. Imports of the isolated provider,
publication wait and video maintenance helpers from production are rejected.
These helpers still support tests of unfinished recovery and reconciliation.

## What could falsify this design?

1. Run a movie and an episode through RSS. Pause the engine before evaluating
   an improvement and a downgrade. Check the engine was reached with the
   original acquisitions still intact. No new work may have escaped.
2. After resuming, lose the client's add reply and restart. Hold confirmation
   from Plex. Check the old file's bytes and availability until the replacement
   is verified. Each request gets one initial notice.
3. Compare the same release against a waiting request. Replay the saved
   decisions in a fresh process without providers, readers or models. Reverse
   the quality tiers and check that the replacement decision changes.
4. Restore the old SQL filter in a disposable copy. Then try an early return
   in the worker adapter. Both versions must fail because the equal offer
   never reaches the engine. An unrelated test error does not count.
5. Rerun the immediate episode, multipart recording and withdrawal cases.
   Also check an ebook requested by the library itself, without a personal
   request, and the exact boundary of a shared episode reservation.

## Reproduce

Stage the intended tree. Keep it unchanged until the measurements finish.
Use Bun 1.4.4, the frozen dependencies, FFmpeg and ffprobe. The mutation
command needs a Git index and creates disposable copies under `tmp`.

```sh
tree=$(git write-tree)
bun run check:db-types
bun run acceptance:plan
bun run acceptance:mutate-discovery
STAGE1_CAPTURE="$PWD/tmp/proof/$tree" bun run acceptance:stage2c
bun run acceptance:stage2b
bun check
bun run acceptance
```

Stage 2C includes the static boundary checks. Keep earlier suites and missing
results visible. The new checks supplement the product requirements.

## Limits

The worker tests use real routing, SQLite, worker processes and temporary
media files with simulated providers, download client and Plex. They cover
the default 720p and 1080p rankings. They do not establish arbitrary user
profiles, simultaneous 4K requests, re-ranking two independent replacements
that finish out of order, defect repair or conversion of an existing library.
A second source for an active download is a different case from two completed
copies competing for publication. An unnamed ordered family is tested at the
decision boundary. Its full feed and retirement journey remains open. The
tests do not measure sustained load on a large library.
