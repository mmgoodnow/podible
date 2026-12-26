# Stage 2A · One recording, several downloads

This checkpoint covers assembly in the isolated integration checkout. Compare
against [Stage 1](engine-stage-1.md), tree `270f76370c5e`. Keep the earlier
build available. The replacement is still unsuitable for a live library.

## What a listener or viewer can observe

| Situation | Result checked through the application |
| --- | --- |
| Three parts have no stated total | The first three play in order. The separate ebook is available. A rescan sees part 4 twice. Killing the worker after the client accepts it leaves the original stream intact. Restart finds that download and extends the same link once. |
| Part 5 shows up before 4 | An incompatible performance of part 4 cannot fill the gap. The original link still plays 1–3. A later scheduled search finds the right 4 and uses the retained 5 even after its listing disappears. |
| The first part or a declared ending is missing | Parts 2 and 3 alone stay private. So do 1 and 3 of 5. The ebook stays available. A scheduled search fills each gap without downloading any earlier part again. |
| One pack competes with five individual releases and a duplicate | Only one audiobook file list is fetched and one audio transfer is added. The files arrive as 2, 5, 1, 4, 3 and play as 1, 2, 3, 4, 5. |
| The previous files change order or the listener withdraws before activation | Storage refuses the stale extension. The original file references and notification count stay intact. |
| Two viewers overlap | Three downloads cover four episodes. The double episode uses the same file for both entries. One viewer has three episodes, the other has four and keeps them after the first withdraws. Each gets one queued notice. |
| Nobody offers episode 3 yet | Episodes 1 and 2 are available from the double episode. The worker closes the first job and reserves only episode 3 in one transaction. Its later arrival leaves the first two versions unchanged. |
| A fictional album needs three tracks | The first file covers two tracks. The work stays private until the final track arrives. The library then shows one ordered work with three positions backed by two verified files. |
| All five formats arrive together | Stopping the decision function on a database copy prevents every job from proceeding. In the control run, one dispatcher recovers from a lost add reply, makes seven items available and queues five notices. |

The tests use authenticated server requests, real worker processes, fresh
SQLite databases and temporary files. FFmpeg decodes the authenticated
stream at fixed offsets. For example, 83 seconds still lands in part 3
after the append, while 98 seconds now lands in part 4. Resume position
belongs to the player. No player bookmark or external notification delivery
is simulated. The catalog, tracker, download client and Plex are test doubles.

## Architecture review

Readers describe the positions, compatible edition fields and possible
endings they see. The engine keeps the highest supported position separate
from a stated total. It chooses releases, checks the files, distinguishes a
complete episode from a portion of one recording and decides what can go
live. Storage verifies the exact files, transfer origins and current authority
before exposing them. The worker records those decisions before acting.
Fresh processes repeat the saved decisions with readers, providers, network
access and models blocked.

Stage 1 needed a general way to register a catalog and publish ordered
audio. Stage 2A adds that capability to the existing item request and
worker route. The album's declaration, catalog, reader and sample releases
live in the tests. There is no production album case, music catalog or
player. This demonstrates one ordered audio item per declared work.
It does not prove support for every future storage destination. The old
mixed demonstration still supplies the former callback registration and
fails. The new mixed run uses the declarative interface.

## Bounds of the result

- A normal acquisition rescan introduces new evidence for an already
  available audiobook. A known gap schedules another search after 30
  minutes. Tests advance the clock. Unattended first discovery by RSS or
  push, including the immediate episode path, remains open.
- The worker currently allows eight release inspections and eight attempts
  per acquisition. At that boundary, verified independent episodes can
  publish and pass the remaining episode IDs to a new job. An ordered work
  that still needs a ninth release stays private. Recovery beyond that
  limit needs further work.
- These checks cover assembly. The complete [acceptance plan](engine-acceptance.md)
  also requires races with newer evidence, repair, reuse, retirement and
  conversion of existing libraries. The new checks supplement F02, F05
  and F06. They do not replace the older proof requirements.

## Reproduce

Use Bun 1.4.4, the frozen dependencies, FFmpeg and ffprobe. From the
isolated checkout with all intended changes staged, run the following
without changing the checkout.

```sh
tree=$(git write-tree)
bun run check:db-types
bun run acceptance:plan
bun scripts/stage-0b/architecture/check.ts --static-gate --verbose
STAGE1_CAPTURE="$PWD/tmp/proof/$tree" bun run acceptance:stage2a
bun check
bun run acceptance
```

Keep the type check and whole-suite failures alongside the focused result.
The capture includes the original request and upgrade runs and nine new
replayable runs. The interrupted, withdrawn extension is checked separately
because the worker is deliberately killed before its final decision commits.
The staged tree identifies the local measurement until the replacement can
pass the normal release checks.
