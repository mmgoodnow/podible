import type { Database } from "bun:sqlite";
import { sql, typedAll, typedGet } from "@podible/database";
import { AttemptStore, InventoryStore, VersionStore } from "@podible/lifecycle/store";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "@podible/engine/observation";
import { reserveRelease } from "../../src/db/lifecycle/releases";
import { bindTransfer } from "../../src/db/lifecycle/bindings";
import { clearPublication, pendingPublications, promoteVideo, stagePublication } from "../../src/db/lifecycle/publications";
import { videoFiles } from "../../src/db/lifecycle/video-members";
import { assignPlexFile } from "../../src/runtime/persistence/engine-video-output";
import { reconcileLibraryView } from "../../src/media/library-view";
import { videoViewEntries, withPublicationLock, type ViewRoots } from "../../src/media/publication";
import { recordMovieVersion, recordTvVersion, versionHistory } from "../../src/db/lifecycle/video-versions";
import { TorrentRecordsRepo } from "../../src/db/torrent-records";
import { claimManagedFile } from "../../src/media/file-inventory";
import type { MovieRepo } from "../../src/movies/repo";
import { TvRepo } from "../../src/tv/repo";
import type { TvCatalogEntry, TvPolicy } from "../../src/tv/types";

type Video = MovieRepo | TvRepo;

export function reconcileFixtureView(repo: Video, roots: ViewRoots, assertActive: () => void = () => {}) {
  return withPublicationLock(roots.viewRoot, () => {
    assertActive();
    return reconcileLibraryView({ ...roots, entries: videoViewEntries(repo, roots), assertActive, onLinkApplied: assertActive });
  });
}

export function pendingVideo(repo: Video) {
  const db = repo["db"];
  return typedAll(db, sql<{target_id:number; version_id:number; expected_revision:number}>`
    SELECT target_id,version_id,expected_revision FROM ${sql.raw(pendingPublications(db, repo["kind"]))} ORDER BY target_id`);
}

// These fixtures arrange storage for read, retention and corruption tests.
// Acquisition and publication behavior must be exercised through the worker.
export function requestFixtureSeasons(repo: TvRepo, user: number, catalog: TvCatalogEntry, policy: TvPolicy, seasons: number[]) {
  const keys = catalog.episodes.filter(ep => ep.numbering.some(n =>
    n.scheme === "tvdb:aired" && n.season !== null && seasons.includes(n.season))).map(ep => ep.key);
  return repo.requestNativeSelection(user, catalog, policy, seasons, [], keys);
}

export function movieVersionFor(repo: MovieRepo, attempt: number) {
  return typedGet(repo["db"], sql<{version_id:number}>`SELECT version_id FROM ${sql.raw(versionHistory("movie"))}
    WHERE acquisition_id=${attempt}`)?.version_id ?? null;
}

export function finishVideo(repo: Video, id: number, status: "finished" | "cancelled" = "finished") {
  repo.transaction(() => new AttemptStore(repo["db"]).finish(repo["kind"] + ":" + id, new Date().toISOString(), status));
}

export function registerVideo(repo: Video, attempt: number, ref: TorrentRef, location: DownloadLocation, offer: string) {
  const db = repo["db"];
  return repo.transaction(() => {
    const { id } = new TorrentRecordsRepo(db).reserve(ref, location, offer, {
      ownership_tag: repo instanceof TvRepo ? "Podible TV" : "Podible Movies",
    });
    bindTransfer(db, repo["kind"], attempt, id);
    return id;
  });
}

export function observeVideo(repo: Video, id: number, snapshot: TorrentSnapshot) {
  return repo.transaction(() => new TorrentRecordsRepo(repo["db"]).observe(id, snapshot));
}

export function sealVideoSource(db: Database, version: string, registration: number, offer?: string) {
  db.transaction(() => {
    const row = db.query<{ owner: string; transfer: string; key: string }, [string, number]>(
      `SELECT v.acquisition_id AS owner,t.id AS transfer,t.offer_key AS key FROM lifecycle_versions v
      JOIN lifecycle_acquisition_transfers a USING(acquisition_id) JOIN lifecycle_transfers t ON t.id=a.transfer_id
      WHERE v.id=? AND t.registration_id=?`).get(version, registration)!;
    const inventory = new InventoryStore(db), release = "offer:" + (offer ?? row.key);
    reserveRelease(db, offer ?? row.key, row.owner);
    inventory.pair(row.owner, row.transfer, release);
    inventory.source(version, row.owner, row.transfer, release);
  })();
}

type ObjectFile = Parameters<typeof claimManagedFile>[1] & { episodeIds?: number[] };
export function storeVideo(repo: Video, attempt: number, facts: unknown, files: ObjectFile[]) {
  const db = repo["db"], now = new Date().toISOString(), json = JSON.stringify(facts);
  return repo.transaction(() => {
    const target = repo.acquisition(attempt)!.target_id;
    for (const file of files) claimManagedFile(db, file, now, JSON.stringify);
    return repo instanceof TvRepo
      ? recordTvVersion(db, repo.target(target)!, attempt, json, now, files.map(f => ({id:f.id, episodeIds:f.episodeIds!})))
      : recordMovieVersion(db, repo.target(target)!, attempt, json, now, files);
  });
}

export function stageVideo(repo: Video, target: number, version: number, fence?: number, episodes?: number[]) {
  const tv = repo instanceof TvRepo;
  const db = repo["db"];
  repo.transaction(() => {
    stagePublication(db, repo["kind"], target, version, repo.target(target)!.revision,
      episodes?.map(id => "tv:" + target + ":" + id), tv ? repo.version(version)!.acquisitionId : fence, tv ? fence : undefined);
    // These fixtures bypass the worker. Assign the same relative destinations
    // for Plex fixtures, leaving catalog-free storage tests without a view.
    if (tv) {
      const recording = repo.version(version)!;
      const entry = repo.entry(recording.entryId)!;
      if (!entry.tvdbId) return;
      for (const file of recording.files) {
        if (episodes && !file.episodeIds.some(id => episodes.includes(id))) continue;
        assignPlexFile(db, version, target, file, { entry, episodes: entry.episodes.filter(ep => file.episodeIds.includes(ep.id)) });
      }
    } else {
      const movie = typedGet(db, sql<{title:string|null;year:number|null;tmdbId:number}>`
        SELECT metadata_json->>'$.title' AS title, metadata_json->>'$.year' AS year, tmdb_id AS tmdbId
        FROM movies WHERE id=${repo.target(target)!.movie_id}`)!;
      if (!movie.title) return;
      for (const [index, file] of videoFiles(db, "movie", version).entries())
        assignPlexFile(db, version, target, file, { movie: { ...movie, title: movie.title }, index });
    }
  });
}

export function publishVideo(repo: Video, target: number, version: number, revision: number,
  { verified }: { verified: readonly string[] }) {
  const db = repo["db"], family = repo["kind"];
  return repo.transaction(() => {
    const batch = VersionStore.batch(db, family + ":" + target, family + ":" + version);
    return promoteVideo(db, family, target, version, revision, batch?.items ?? [], verified);
  });
}

export function clearVideo(repo: Video, target: number, version: number) {
  repo.transaction(() => clearPublication(repo["db"], repo["kind"], target, version));
}
