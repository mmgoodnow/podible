# Library migration

**Settings > Library migration** has an administrator-only migration planner.
It reuses
`movies.shadow.radarrUrl` / `radarrApiKey` and `tv.sonarrUrl` / `sonarrApiKey`.
It only reads `/api/v3/movie` or `/api/v3/series`, respecting configured URL bases.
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

## Handoff remains blocked

Before the switch, the planner needs a file-level staging and rollback executor.
Adoption must preserve exact season/episode membership, monitored and wanted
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
