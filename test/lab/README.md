# Isolated movie lab

The services have private named volumes and an internal-only Docker network.
No production configuration, Plex account, tracker passkeys or existing media
mounts are used. No service ports are published. Plex trusts only this private
network; this is not a production configuration.

## Full Movie Request

Requires Bun 1.4.4, Docker, ffmpeg and local Chrome (or Playwright Chromium in CI).

1. `bun install --frozen-lockfile`
2. `bun run build`
3. `docker build -t podible-movies-poc:local .`
4. `bun run test/lab/movie-stack.ts`

This opens the built SPA in real Chrome, requests a synthetic movie through
tRPC, searches a real Prowlarr Generic Torznab indexer backed by a local fixture
tracker, deliberately replaces a stalled torrent, transfers actual bytes through
rTorrent, probes them with ffprobe, adopts them into canonical storage, publishes
relative symlinks and verifies real Plex indexing plus a byte-range read. It then
requests and verifies a 720p-to-1080p upgrade. Old media/torrent records remain.
The worker uses the shared engine for release and file decisions.

An optional lab comparison sends the synthetic titles and measured stream
properties to the model after the worker finishes. It checks whether the model
independently chooses the 1080p upgrade. To run this comparison,
explicitly authorize a local `OPENAI_API_KEY`, then run:

```sh
bun run test/lab/movie-stack.ts --live-agent
```

This costs real API usage. The key stays on the host; model calls are relayed over
a private stdin/stdout bridge, not by exposing a credential to Plex/rTorrent or
giving the Docker network internet access. No real tracker is contacted. The
runner never prints the key or raw model payloads. The normal test suite does
not call a paid model.

Artifacts are in gitignored `tmp/movies-lab`: `movie-stack-acceptance.json`,
`movie-stack-mobile.png`, and generated fixture clips. The report records whether the comparison ran, whether the model chose the upgrade, and the use of synthetic identity.
The Plex library is an offline personal-video section: exact paths and generated
payload hashes are verified, but no fake online TMDB GUID is injected. Real
online catalog matching/authentication requires separate authorized credentials.

## Smaller Contracts

- `test/lab/transfer-metrics-inner.ts` (inside the runtime container, network none):
  saved metrics from real private movie/TV/book transfers, paused-copy exclusion,
  and unknown-not-zero outage handling. No external tracker or credentials.
- `bun run test/lab/plex-acceptance.ts`: relative links, indexing and byte ranges,
  plus retained Plex identity/watch-state after declarative naming changes.
- `bun run test/lab/torrent-acceptance.ts`: neutral adapter against rTorrent,
  paused/idempotent add, recheck, file mapping and record-only removal of existing
  records; then actual transfer and multifile feature/nested-NFO layouts.
- `bun run scripts/smoke-movie-agent.ts --live`: small opt-in semantic-selection
  smoke using the authorized host key, without any real tracker download.
- `bun run test/browser/movies.ts`: faster fixture-backed full SPA flow, blocked
  acquisition/manual recovery, upgrade, mobile layout, withdrawal and expiry.

The full runner temporarily creates its own Prowlarr indexer and removes it at
shutdown. Synthetic Plex sections and paused torrent/content records remain for
inspection, because deletion of just-transferred records is not a safe cleanup
assumption for the lab's rTorrent 0.9.8. `docker compose -f test/lab/compose.yml down`
stops the services without deleting volumes. Never mount production paths here.
No cross-seed service is included.

## Seed-Only Symlink Reuse

Build the current runtime image, then run the real application/Reflow path with
tmpfs forcing native CoW to be unavailable. All metainfo and bytes are synthetic;
no production paths, credentials or external network are used.

```sh
docker run --rm --network none --tmpfs /tmp:rw,size=128m -v "$PWD/test:/app/test:ro" --entrypoint bun podible-movies-poc:local run test/lab/symlink-reuse-inner.ts
```

This checks exact-byte symlink fallback, zero downloads, unchanged canonical
bytes/selected version, and seed-only restart through the actual startup guard.
CI runs it against the freshly built runtime image.
Pass `--audio` or `--ebook` to exercise the same pipeline using actual registered
book canonical hardlinks, format-scoped inventory, and book Transmission ownership.
Both book modes also run in CI and leave manifestations/selected editions intact.

The lower-level peer-to-peer probe additionally proves a second daemon can
download the linked bytes, and corruption does not cause the seeder to repair
shared files. It requires a disposable bridge network (Transmission filters
loopback peers); its tracker, webseed and peers are entirely local.

```sh
docker run --rm --network bridge -e TRANSMISSION_BINARY=/usr/local/bin/transmission-daemon -v "$PWD/test:/app/test:ro" --entrypoint bun podible-movies-poc:local run test/lab/symlink-seeding-inner.ts
```

## Offline release interpretation

Run `bun test/lab/reader-evaluation.ts` to print counts by format and stage with
each disagreement. The matching CI test checks all 34 listings and 27 declared
file lists. The corpus uses public work names, synthetic labels and small
catalogs supplied directly to the registered readers. Sources and recreated
examples are identified in `reader-corpus.ts`. No tracker, model or credentials
are used.

A match requires exactly the expected items, positions and stated end, plus
the performance for audio or cut for movies. Withheld means the reader offered
no match on an expected negative. Missed means it withheld on a positive.
Any unexpected positive claim counts as a false positive, including a wrong
part or an incorrect claim of completeness. These are targeted regression
cases. They measure interpretation only. Catalog retrieval, final selection
and playback have separate integration tests.

## Private historical benchmark

The private runner uses an owner-only snapshot outside the repository. It has
no network or model client. Keep the snapshot on the collecting machine. Names
alone can disclose someone's library. Do not upload the data or check it in.

To capture from the pre-rewrite Podible database, run the exporter where the
database is mounted. For example, from a checkout on the Docker host, use a
fresh filename and owner-only permissions.

```sh
set -eu
set -o noclobber
umask 077
dir="$HOME/.local/share/podible-benchmarks"
mkdir -p "$dir"
sample="$dir/$(date -u +%F).podible-reader-cases.json"
docker exec -i podible bun - /config/podible.sqlite --private-stream \
  < test/lab/capture-reader-cases.ts > "$sample"
bun test/lab/reader-benchmark.ts "$sample" dev 5
```

The exporter opens SQLite read-only. It collects linked book releases and a
bounded sample of historical Radarr and Sonarr imports, including catalog names,
episode coordinates and file basenames. It skips blocked or incomplete rows
and duplicates. Only the listed fields leave the database host. An import
is historical evidence and can be wrong. The sample favors successful imports.

Keep the snapshot fingerprint fixed across comparisons. Develop against
`dev`. Once a change is frozen, run `bun test/lab/reader-benchmark.ts "$sample" holdout 5`.
A stable hash of the normalized title keeps a series, book formats and repeated
releases together. Refresh the holdout for future experiments after inspecting
its failures. The last argument controls repetitions. Each case counts once.
The runner checks that repeated selections and item assignments agree.

Each replay pairs an import with a competing release of another title in the
same format and split, favoring word and author overlap. The pairing and the
historical answer stay separate from the reader and reducer inputs. These
constructed alternatives are a check for accidental selection. They cannot
estimate a real tracker's false positive rate.

- `recognized` counts listings claiming every requested item.
- `filesRecognized` counts file sets where the reader found those items,
  including diagnostic reads after the engine stopped. This measures item
  identity only. It does not establish completeness, edition or playability.
- `choseLinked`, `choseContrast` and `withheld` count the first add decision or
  the absence of one. Each `inspections` entry is a simulated snatch of a
  metafile. `snatchesWithoutDownload` counts those left unused at first add
  or stop. This replay has no actual transfer or tracker accounting.
- `aliasCandidates` counts spellings the engine would send for confirmation
  with a configured key. The offline benchmark always supplies an empty answer
  locally, regardless of credentials. It never sends captured examples.
- Latency covers the production reducer and registered readers from the request
  through the first add decision or stop. Inputs are in memory. Catalog lookup,
  network, downloads, post-run diagnostic reads and publication are excluded.
  Size and free space are fixed test values. No action reaches a torrent client.

The public reader corpus can supply a complete list of relative paths per
release. Use it to test disc and part folders, competing members and numbered
episodes. Historical captures deliberately omit private directory names.

## Assistance during acquisition

A configured agent key enables one confirmation batch per new acquisition,
after deterministic candidates within the existing snatch budget are exhausted.
The book reader can ask about a shortened spelling, a small typo or a
possible subtitle or series label. The worker sends just the catalog title,
the proposed spelling or phrase and its role if applicable. It omits paths,
author fields, tracker details, account information and release URLs.
The reply can confirm up to eight proposals by index. A listing confirmation
can lead to a snatch. It grants no permission to download. The reader checks
the metafile and the observed files separately. With no key, on refusal or
after five seconds at most, ordinary discovery can continue.

Run `bun test/lab/book-decisions.ts` for labelled public examples with
constructed listings and filenames. This runs offline. Measure the fraction
of good opportunities taken (recall) alongside the fraction of picks that
are acceptable (precision). Picking a wrong release when a good one was
available counts against both metrics. The always-yes run measures exposure
to bad confirmations. It is not a prediction of actual model quality.
The separate series examples check the direction of book and series names.
The public experiment below uses a larger comparison catalog. Its accuracy
and latency cannot predict those of an individual acquisition.

## Public filename experiment

`bun test/lab/public-reader-trial.ts` fetches [Internet Archive item metadata](https://archive.org/developers/metadata.html)
for a fixed set of LibriVox works. It never fetches the media. A correct file set
and deliberately mismatched sets are tested against each listing. Compare
unmodified interpretation with a rule that recognizes compact spellings of a
title and preserves explicit part numbers.

`bun test/lab/public-reader-trial.ts --live-public` makes one paid request when
unresolved names remain and an approved `OPENAI_API_KEY` is available.
It accepts no dataset path. The public metadata must match a reviewed digest.
Only unpaired public aliases and public titles and authors go to the model.
The response maps observed aliases to catalog indices or abstains. The same
file reader and reducer make the simulated decision. The trial reports local
processing time separately from API latency, token counts and estimated cost.
The [model rates](https://developers.openai.com/api/docs/models/gpt-6-luna)
are applied by Podible's existing usage meter. Neither the benchmark nor
the model experiment changes production acquisition policy.
