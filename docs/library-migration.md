# Library migration

**Settings > Library migration** has an administrator-only migration planner.
It uses
`movies.radarrUrl` / `radarrApiKey` and `tv.sonarrUrl` / `sonarrApiKey`.
Existing Radarr credentials move out of the retired comparison settings automatically.
The planner only reads `/api/v3/movie` or `/api/v3/series`, respecting configured URL bases.
There are no upstream calls until Scan and review is clicked, no periodic refresh,
no redirects, and no new credentials to configure.

The plan compares exact TMDB movie and TVDB series IDs with Podible's recorded
media. It counts wanted titles and ambiguous identities, prioritizes up to 30
review rows per source, and checks available space at the configured shared root.
A recorded version is not a fresh filesystem or Plex check. Sonarr's file count
does not prove season coverage. Capacity is not a hardlink or copy estimate.
Credentials and source filesystem paths are excluded from the result.

Reads are bounded per source at 30 seconds, 16 MiB and 25,000 records. A failed
source is reported separately, never as an empty successful library. Nothing is
saved, adopted, requested, downloaded or deleted.

## Import inventory

**Sources > Existing files and seeds** is separate from preview. Select a directory
visible to Podible, its configured Transmission client, or both. Each import
records up to 100,000 files in one transaction. Scan additional directories
separately. Existing managed jobs stay managed; newly discovered torrents
stay on their original paths and are protected from automatic retirement.

Files sharing an active library file's device, inode, size and modification
time link automatically. **Needs review** lets you associate other accessible
files with existing library items. Scan again after adding a missing title or
when incomplete files finish. Confirmations are catalog associations, not
playback verification, publication or permission to write. Import never
downloads, moves or removes files and does not switch request routing.

## Stage one title

Scan the sources, open **Stage a title**, then select a movie or series and
confirm the legacy media directory Podible can see. **Prepare file plan** reads
the exact Arr file records and matches the selected catalog ID. Sonarr files
also need unambiguous episode coordinates. Paths outside the approved root,
symlinks, unsupported files and copies across filesystems are rejected.

**Stage files** makes bounded, resumable hardlinks in a private
`.podible-migration` directory at the configured destination. It does not
write to the source, queue downloads, add torrents, publish media, or change
Plex. **Roll back rehearsal** removes the staged names only after retaining a
verified private link, so a concurrently removed legacy path can't cause data
loss. It does not reclaim storage. Only one rehearsal can be active at a time.

## Handoff remains blocked

Before the switch, the full library needs durable adoption and a verified handoff
and rollback across Plex, request routing, and torrent jobs. Adoption must
preserve exact season/episode membership, monitored and wanted
intent, quality mappings, and external-versus-managed ownership. Observing a
Radarr/Sonarr path must never grant permission to modify or delete it.

Existing cross-seeds are in scope, not disposable duplicates. Inventory the old
client first. Match its existing registrations by client and native identity,
then verify each registration's file layout and its links to shared payload
bytes. Do not infer registration identity or reuse from a release name. Keep
verified jobs, seed history, and tracker associations; when the client is staying
in place, relink the existing job instead of adding it again. Keep unmatched or
active jobs on their original paths until they can safely move. Keep the old
paths while Plex, the client, or rollback still relies on them.
