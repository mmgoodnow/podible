# Stage 1 · Four requests through the same worker

This is the first review point in the [approved plan](engine-acceptance.md).
Use the isolated integration checkout. Keep the original build at `1fc3937c`
available for comparison. Do not point this checkout at an existing library.

## Reproduce the demonstration

Use Bun 1.4.4 with the frozen dependencies, FFmpeg and ffprobe. Stage the
intended tree before collecting evidence. The tests use disposable SQLite
databases and synthetic files. The tracker, catalog providers, download
client and Plex are simulated. Models are off. Email stays in the outbox.

```sh
tree=$(git write-tree)
bun run check:db-types
bun run acceptance:plan
bun scripts/stage-0b/architecture/check.ts --static-gate
STAGE1_CAPTURE="$PWD/tmp/proof/$tree" bun run acceptance:stage1
bun test/architecture/lifecycle-mixed.ts
```

The last command exposes the first unsupported route and currently exits
with an error. Run `bun run acceptance` separately on the same staged tree.
Keep both results. The focused checks alone cannot establish release readiness.

## What happened

The authenticated library request created the audio and ebook jobs.
Two more requests asked for a film and a season. Each job saved two alternatives,
selected one, fetched its file list and checked the declared files before
adding the download. The worker was killed immediately after each client
acceptance, before the response reached SQLite. A new process found each
registration at the expected destination, inspected the files and published
the verified copy. Four accepted downloads yielded five active items and
four queued notices.

| Job | First choice | Reversed preference | Independently observed result | Decisions replayed |
|---|---|---|---|---|
| 1 · Audiobook | M4B | MP3 | Authenticated stream returned the original bytes | 9 |
| 2 · Ebook | EPUB | PDF | Authenticated download returned the original bytes | 9 |
| 3 · Movie | 1080p | 720p | Verified Plex path and available request | 9 |
| 4 · TV | 1080p pack | 720p pack | Two distinct Plex paths and two ready episodes | 10 |

Fresh processes replayed saved observations from the first selection through
the final decision with reader imports and model calls blocked. Reversing
the quality tiers changed the metadata request in all four cases. Denying
the new favorite restored the original choice even with a saved hint for the
denied release. Renaming the format or reversing the listing order had no
effect. The alternate choices stop at the metadata provider.

Copies of the database with the decision function stopped reached that
function on initial requests, interrupted adds, an upgrade and its later
verification. They made no external calls and left ownership, publications
and notices unchanged. In the upgrade control, the original 720p file stayed
readable while Plex withheld confirmation. After verification the 1080p
copy became active without a second notice.

The optional capture contains separate request and upgrade directories.
Each holds raw decisions, the external call log and a snapshot of committed
events, file ownership and the observed results. The request capture also
identifies each replay process and which release reached the provider.

## What remains

The initial deletion tree `e9054f065428` broke the existing integration journey
at the retired acquisition import. The book, video and ordered selection,
transfer, recovery and publication workflows, their binding factories and
the callback-based acquisition engine were removed. Their replacements use
the shared decision function and a SQLite journal. Catalog lookup, file
inspection, storage and publisher protocols stay outside that function.

Adding the fictional album to the same set of requests stops at
`item_lifecycle`. Nine routes still explicitly refuse work, covering ordered
items, imports, reuse, movie and TV reconciliation, and feed matching.
Maintenance and diagnosis still have separate handlers. Older tests depend
on removed modules. The new schema has only been exercised on fresh databases.
Conversion, retirement, the full scenario matrix and deployment remain open.
