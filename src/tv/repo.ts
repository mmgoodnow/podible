import { assertPublicationLinks, checkSharedLinks, publicationReads, publicationSql, publishedItems } from "../db/lifecycle/publication-reads";
import { videoFileMembers, videoMembership, videoMembers, videoFiles, verifyRecordedVersion } from "../db/lifecycle/video-members";
import { canInterruptDownload, canPauseWithdrawnVideo, videoTransferSource, withdrawalCandidates } from "../db/lifecycle/transfer-links";
import { torrentReads } from "../db/lifecycle/transfers";
import { claimManagedFile } from "../media/file-inventory";
import { claimColumns, requestReads } from "../db/lifecycle/request-reads";
import type { RequestClaim } from "@podible/engine/demand";
import type { Database } from "bun:sqlite";
import { requests } from "../db/lifecycle/demand";
import { pendingPublications, promoteEpisodes, publicationScope, stagePublication, clearPublication, stagedEpisodes, publicationOwner, publicationRecovery, type PendingPublication } from "../db/lifecycle/publications";
import { usesLifecycle } from "../db/lifecycle/installation";
import { attributedVideoVersions, recordTvVersion, versionHistory, videoVersionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { recordTvRejectionRelease, recordTvVersionReleases } from "../db/lifecycle/releases";
import { allocateVideo, finishVideoAttempt, latestTvJob, openVideoJobs, recordVideoDecision, sharedVideoHistory, startVideoAttempt, tvAttemptDemand, videoAttempts, videoHistory, type ResumeVideo } from "../db/lifecycle/video-attempts";
import { bindTransfer } from "../db/lifecycle/bindings";
import { bindTvSource } from "../db/lifecycle/file-proofs";
import { versionDownloads } from "../db/lifecycle/origins";
import { decisionEpisodes } from "./decision";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";
import { createHash } from "node:crypto";
import { z } from "zod";
import { assertVersionContentAvailable } from "../media/content-loss";
import { ReleaseHealthRepo } from "../media/release-health";
import { backdropUrlSchema } from "../media/tmdb-artwork";
import { NotificationsRepo } from "../notifications/repo";
import { TV_SEASON_PACK_PROMOTION_MAX_TARGETS, TV_SEASON_PACK_PROMOTION_PILOT } from "./season-promotion-pilot";
import { TorrentRecordsRepo, type TorrentRecord } from "../media/torrent-records";
import { tvSeasonPromotionSchema } from "./season-promotion";
import { readTvNominationJson, tvPackRetirementNominationKey, tvPackRetirementNominationSchema, tvPackRetirementSource } from "./pack-retirement-nominations";
import type { JobRow } from "../app-types";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "../media/torrent-client";
import {
  tvCatalogEntrySchema, tvContentFileSchema, tvPosterUrlSchema, tvStages,
  type TvAcquisition, type TvActiveEpisode, type TvCatalogEntry,
  type TvContentFile, type TvEntry, type TvEpisode, type TvEvent,
  type TvExternalRef, type TvPolicy, type TvPublication, type TvRequest,
  type TvRequestOrigin, type TvRequestResult, type TvStage, type TvTarget,
  type TvVersion,
} from "./types";

function json(value: unknown): string {
  const result = JSON.stringify(value, (_key, item) =>
    item && typeof item === "object" && !Array.isArray(item)
      ? Object.fromEntries(Object.keys(item).sort().map((key) => [key, item[key]]))
      : item,
  );
  if (result === undefined) throw new Error("Expected JSON data");
  return result;
}
function ids(values: number[]): number[] {
  return [...new Set(z.array(z.number().int().positive()).parse(values))].sort((a, b) => a - b);
}
type TvPublicationFile = Pick<TvContentFile, "id" | "sizeBytes" | "episodeIds">;

function selectVersionFiles(version: TvVersion, episodeIds: number[]): TvVersion {
  const wanted = new Set(episodeIds);
  const files = version.files.filter(file => file.episodeIds.some(id => wanted.has(id)));
  if (!files.length || episodeIds.some(id => !version.episodeIds.includes(id)))
    throw new Error("Missing TV publication coverage");
  if (files.some(file => file.episodeIds.some(id => !wanted.has(id))))
    throw new Error("Cannot publish only part of a combined episode file");
  return { ...version, files, episodeIds };
}
export function nativeTvRequestKey(tmdbId: number, seasonNumbers: number[], specialEpisodeKeys: string[] = []): string {
  const seasons = json([...seasonNumbers].sort((a, b) => a - b));
  // Keep the native-seasons prefix used to schedule metadata refresh for native requests.
  return `native-seasons:${tmdbId}:${seasons}${specialEpisodeKeys.length ? `:${json([...specialEpisodeKeys].sort())}` : ""}`;
}
function keyRef(key: string, source: string): TvExternalRef | null {
  if (key.startsWith("ephemeral:")) return null;
  const split = key.indexOf(":");
  const provider = key.slice(0, split) as TvExternalRef["provider"];
  const rest = key.slice(split + 1);
  if (provider === "sonarr") {
    const end = rest.lastIndexOf(":");
    if (end < 1) throw new Error("Sonarr episode keys require an instance and ID");
    return { provider, instance: rest.slice(0, end), id: rest.slice(end + 1), source };
  }
  return { provider, instance: null, id: rest, source };
}

export type TvFeedInventory = {
  target: TvTarget;
  optedIn: boolean;
  demand: (RequestClaim & { episodeIds: number[] })[];
  active: Map<number,TvActiveEpisode>;
  retention: { desiredPresence: "present" | "evicted"; revision: number } | null;
};

export class TvRepo {
  constructor(
    private db: Database,
    private beforeWrite: () => void,
    private getJob: (id: number) => Pick<JobRow, "status"> | null,
  ) {}

  transaction<T>(fn: SyncTransactionCallback<T>): T {
    return immediateTransaction(this.db, this.beforeWrite, fn);
  }

  upsertEntry(input: TvCatalogEntry): TvEntry {
    const catalog = tvCatalogEntrySchema.parse(input);
    if (new Set(catalog.episodes.map((ep) => ep.key)).size !== catalog.episodes.length)
      throw new Error("Duplicate catalog episode key");
    const source = catalog.source ?? catalog.key;
    const primary = keyRef(catalog.key, source)!;
    for (const [provider, id] of [["tvdb", catalog.tvdbId], ["tmdb", catalog.tmdbId]] as const) {
      if (primary.provider === provider && id !== null && primary.id !== String(id))
        throw new Error("Catalog key conflicts with its provider ID");
    }
    return this.transaction(() => {
      const now = new Date().toISOString();
      const { episodes, relations, refs, ...metadata } = catalog;
      const previous = this.db.query("SELECT metadata_json FROM tv_entries WHERE catalog_key=?").get(catalog.key) as { metadata_json: string } | null;
      if (previous) {
        const artwork = JSON.parse(previous.metadata_json);
        metadata.posterUrl ??= tvPosterUrlSchema.parse(artwork.posterUrl);
        if (metadata.tmdbId === artwork.tmdbId)
          metadata.backdropUrl ??= backdropUrlSchema.parse(artwork.backdropUrl);
      }
      const row = this.db.query(`INSERT INTO tv_entries(catalog_key,metadata_json,updated_at) VALUES(?,?,?)
        ON CONFLICT(catalog_key) DO UPDATE SET metadata_json=excluded.metadata_json,updated_at=excluded.updated_at RETURNING id`)
        .get(catalog.key, json(metadata), now) as { id: number };
      const entryRefs = [primary, ...refs];
      if (catalog.tvdbId !== null) entryRefs.push({ provider: "tvdb", id: String(catalog.tvdbId), instance: null, source });
      if (catalog.tmdbId !== null) entryRefs.push({ provider: "tmdb", id: String(catalog.tmdbId), instance: null, source });
      this.storeRefs("entry", row.id, entryRefs);
      for (const ep of episodes) {
        if (new Set(ep.numbering.map((n) => n.scheme)).size !== ep.numbering.length)
          throw new Error("Duplicate episode numbering scheme");
        const identity = ep.identity ?? {
          stability: ep.key.startsWith("ephemeral:") ? "ephemeral" as const : "provider" as const,
          source,
        };
        const episode = this.db.query(`INSERT INTO tv_episodes(episode_key,metadata_json,updated_at) VALUES(?,?,?)
          ON CONFLICT(episode_key) DO UPDATE SET metadata_json=CASE
            WHEN json_type(excluded.metadata_json,'$.correspondences') IS NULL AND json_type(tv_episodes.metadata_json,'$.correspondences')='array'
            THEN json_set(excluded.metadata_json,'$.correspondences',json_extract(tv_episodes.metadata_json,'$.correspondences'))
            ELSE excluded.metadata_json END,updated_at=excluded.updated_at RETURNING id`)
          .get(ep.key, json({ key: ep.key, title: ep.title, airDate: ep.airDate, runtimeMinutes: ep.runtimeMinutes, identity,
            ...(ep.correspondences !== undefined ? { correspondences: ep.correspondences } : {}) }), now) as { id: number };
        this.db.query("INSERT OR IGNORE INTO tv_entry_episodes(entry_id,episode_id) VALUES(?,?)").run(row.id, episode.id);
        const ref = keyRef(ep.key, identity.source);
        this.storeRefs("episode", episode.id, [...(ref ? [ref] : []), ...ep.refs]);
        // Replace this entry's provider maps, never its episode identity or other memberships.
        this.db.query("DELETE FROM tv_episode_numbering WHERE entry_id=? AND episode_id=?").run(row.id, episode.id);
        for (const n of ep.numbering)
          this.db.query(`INSERT INTO tv_episode_numbering(entry_id,episode_id,scheme,season,episode,absolute,source)
            VALUES(?,?,?,?,?,?,?)`).run(row.id, episode.id, n.scheme, n.season, n.episode, n.absolute, n.source ?? source);
      }
      this.db.query("DELETE FROM tv_entry_relations WHERE entry_id=?").run(row.id);
      for (const rel of relations)
        this.db.query(`INSERT OR IGNORE INTO tv_entry_relations(entry_id,related_key,title,relation,source)
          VALUES(?,?,?,?,?)`).run(row.id, rel.key, rel.title, rel.relation, rel.source);
      return this.entry(row.id)!;
    });
  }

  private storeRefs(kind: "entry" | "episode", id: number, refs: TvExternalRef[]): void {
    for (const ref of refs)
      this.db.query(`INSERT INTO tv_${kind}_refs(${kind}_id,provider,instance,external_id,source) VALUES(?,?,?,?,?)
        ON CONFLICT(${kind}_id,provider,instance,external_id) DO UPDATE SET source=excluded.source`)
        .run(id, ref.provider, ref.instance ?? "", ref.id, ref.source);
  }

  private refs(kind: "entry" | "episode", id: number): TvExternalRef[] {
    return this.db.query(`SELECT provider,external_id AS id,NULLIF(instance,'') AS instance,source
      FROM tv_${kind}_refs WHERE ${kind}_id=? ORDER BY provider,instance,external_id`).all(id) as TvExternalRef[];
  }

  entry(id: number): TvEntry | null {
    const row = this.db.query("SELECT metadata_json FROM tv_entries WHERE id=?").get(id) as { metadata_json: string } | null;
    if (!row) return null;
    const metadata = JSON.parse(row.metadata_json);
    return {
      ...metadata, posterUrl: tvPosterUrlSchema.parse(metadata.posterUrl), backdropUrl: backdropUrlSchema.parse(metadata.backdropUrl),
      id, refs: this.refs("entry", id), episodes: this.episodes(id),
      relations: this.db.query(`SELECT related_key AS key,title,relation,source FROM tv_entry_relations
        WHERE entry_id=? ORDER BY related_key,relation,source`).all(id),
    } as TvEntry;
  }

  entryByKey(key: string): TvEntry | null {
    const row = this.db.query("SELECT id FROM tv_entries WHERE catalog_key=?").get(key) as { id: number } | null;
    return row ? this.entry(row.id) : null;
  }

  availableCatalog(query: string, limit: number) {
    return (this.db.query(`SELECT e.id,e.catalog_key,e.metadata_json,COUNT(DISTINCT a.episode_id) AS availableEpisodes
      FROM tv_entries e JOIN ${publicationReads(this.db).episodes} a ON a.entry_id=e.id
      WHERE instr(lower(json_extract(e.metadata_json,'$.title')),lower(?)) > 0
        OR EXISTS(SELECT 1 FROM json_each(e.metadata_json,'$.aliases') alias WHERE instr(lower(alias.value),lower(?)) > 0)
      GROUP BY e.id ORDER BY e.id DESC LIMIT ?`).all(query, query, limit) as { id: number; catalog_key: string; metadata_json: string; availableEpisodes: number }[])
      .map(row => {
        const metadata = tvCatalogEntrySchema.pick({ title: true, year: true, tmdbId: true, posterUrl: true, backdropUrl: true }).parse(JSON.parse(row.metadata_json));
        return { ...metadata, entryId: row.id, key: row.catalog_key, availableEpisodes: row.availableEpisodes };
      });
  }
  availableEpisodeCount(entryId: number): number {
    const {tvPolicies,episodes} = publicationReads(this.db);
    return this.db.query<{n:number},[number]>(`SELECT COUNT(DISTINCT a.episode_id) AS n
      FROM ${tvPolicies} t JOIN ${episodes} a ON a.target_id=t.id WHERE t.entry_id=?`).get(entryId)!.n;
  }
  publishedEpisodeIds(entryId: number): number[] {
    const {tvPolicies,episodes} = publicationReads(this.db);
    return this.db.query<{ id: number }, [number]>(`SELECT DISTINCT a.episode_id AS id
      FROM ${tvPolicies} t JOIN ${episodes} a ON a.target_id=t.id WHERE t.entry_id=?`)
      .all(entryId).map(row => row.id);
  }

  publishedEpisodeKeys(keys: Iterable<string>): Set<string> {
    return new Set(this.db.query<{ key: string }, [string]>(`SELECT e.episode_key AS key
      FROM json_each(?) keys JOIN tv_episodes e ON e.episode_key=keys.value
      WHERE EXISTS (SELECT 1 FROM ${publicationReads(this.db).episodes} a WHERE a.episode_id=e.id)`)
      .all(JSON.stringify([...keys])).map(row => row.key));
  }

  requestedEpisodeKeys(keys: Iterable<string>, excludingRequestId?: number): Set<string> {
    const history = requestReads(this.db);
    return new Set(this.db.query<{ key: string }, [string, number | null]>(`SELECT e.episode_key AS key
      FROM json_each(?) keys JOIN tv_episodes e ON e.episode_key=keys.value
      WHERE EXISTS (SELECT 1 FROM ${history.wanted} m JOIN ${history.tv} r ON r.id=m.request_id
        LEFT JOIN retention_resources p ON p.namespace='tv-target' AND p.resource_id=CAST(r.target_id AS TEXT)
        WHERE m.episode_id=e.id AND r.id IS NOT ? AND r.withdrawn_at IS NULL AND p.desired_presence IS NOT 'evicted')`)
      .all(JSON.stringify([...keys]), excludingRequestId ?? null).map(row => row.key));
  }

  showRequests(entryId: number, userId: number): TvRequest[] {
    return this.db.query<TvRequest, [number, number]>(`SELECT r.* FROM ${requestReads(this.db).tv} r
      JOIN ${publicationReads(this.db).tvPolicies} t ON t.id=r.target_id WHERE t.entry_id=? AND r.user_id=?
      ORDER BY r.id DESC`).all(entryId, userId);
  }

  showRequestedEpisodeIds(entryId: number, userId: number): Map<number, number[]> {
    const history = requestReads(this.db);
    const rows = this.db.query<{ requestId: number; episodeId: number }, [number, number]>(`SELECT r.id AS requestId,
      m.episode_id AS episodeId FROM ${publicationReads(this.db).tvPolicies} t JOIN ${history.tv} r ON r.target_id=t.id
      JOIN ${history.wanted} m ON m.request_id=r.id WHERE t.entry_id=? AND r.user_id=? AND r.withdrawn_at IS NULL`).all(entryId, userId);
    const result = new Map<number, number[]>();
    for (const row of rows) {
      const ids = result.get(row.requestId) ?? [];
      ids.push(row.episodeId);
      result.set(row.requestId, ids);
    }
    return result;
  }

  visibleShowId(tmdbId: number, userId: number): number | null {
    const history = requestReads(this.db);
    const publications = publicationSql(history.shared);
    const rows = this.db.query<{ id: number }, [number, number]>(`SELECT e.id FROM tv_entries e
      WHERE json_extract(e.metadata_json,'$.tmdbId')=? AND EXISTS (
        SELECT 1 FROM ${publications.tvPolicies} t WHERE t.entry_id=e.id AND (
          EXISTS (SELECT 1 FROM ${publications.episodes} a WHERE a.target_id=t.id)
          OR EXISTS (SELECT 1 FROM ${history.tv} r WHERE r.target_id=t.id AND r.user_id=?)))
      LIMIT 2`).all(tmdbId, userId);
    return rows.length === 1 ? rows[0]!.id : null;
  }

  showAcquisitions(entryId: number): TvAcquisition[] {
    return this.db.query<TvAcquisition, [number]>(`SELECT a.* FROM ${publicationReads(this.db).tvPolicies} t
      JOIN ${videoHistory(this.db,"tv").attempts} a ON a.target_id=t.id WHERE t.entry_id=? ORDER BY a.id DESC`).all(entryId);
  }
  showDownloadingAcquisitions(entryId: number) {
    return this.db.query<{ id: number; job_id: number }, [number]>(`SELECT a.id,a.job_id FROM ${publicationReads(this.db).tvPolicies} t
      JOIN ${videoHistory(this.db,"tv").attempts} a ON a.target_id=t.id WHERE t.entry_id=? AND a.finished_at IS NULL AND a.job_id IS NOT NULL
      AND (SELECT stage FROM tv_events e WHERE e.target_id=t.id AND e.acquisition_id=a.id ORDER BY e.id DESC LIMIT 1)='downloading'`).all(entryId);
  }

  showProgressEvents(entryId: number): TvEvent[] {
    return this.db.query<TvEvent, [number]>(`SELECT e.id,e.acquisition_id AS acquisitionId,e.stage,
      '' AS message,e.created_at AS createdAt FROM ${publicationReads(this.db).tvPolicies} t JOIN tv_events e ON e.target_id=t.id
      WHERE t.entry_id=? ORDER BY e.id`).all(entryId);
  }

  publishingEpisodeIds(acquisitionIds: number[]) {
    return this.db.query<{ acquisitionId: number; episodeId: number }, [string]>(`
      SELECT h.acquisition_id AS acquisitionId, f.episode_id AS episodeId
      FROM json_each(?) ids JOIN ${videoVersionHistory(this.db,"tv")} h ON h.acquisition_id=ids.value
      JOIN ${videoMembers(this.db,"tv")} f ON f.version_id=h.version_id
    `).all(JSON.stringify(acquisitionIds));
  }
  entries(): TvEntry[] {
    return (this.db.query("SELECT id FROM tv_entries ORDER BY id").all() as { id: number }[]).map((r) => this.entry(r.id)!);
  }

  missingArtwork(afterId: number, limit = 3) {
    return (this.db.query(`SELECT id,metadata_json FROM tv_entries WHERE json_extract(metadata_json,'$.posterUrl') IS NULL
      ORDER BY CASE WHEN id>? THEN 0 ELSE 1 END,id LIMIT ?`).all(afterId, limit) as { id: number; metadata_json: string }[])
      .map(row => ({ ...tvCatalogEntrySchema.pick({ key: true, tvdbId: true, tmdbId: true, posterUrl: true }).parse(JSON.parse(row.metadata_json)),
        id: row.id, refs: this.refs("entry", row.id) }));
  }

  updateArtwork(expected: ReturnType<TvRepo["missingArtwork"]>[number], posterUrl: string): boolean {
    const poster = tvPosterUrlSchema.parse(posterUrl);
    if (!poster) return false;
    return this.transaction(() => {
      const row = this.db.query("SELECT metadata_json FROM tv_entries WHERE id=?").get(expected.id) as { metadata_json: string } | null;
      if (!row) return false;
      const metadata = JSON.parse(row.metadata_json);
      if (metadata.key !== expected.key || metadata.tvdbId !== expected.tvdbId || metadata.tmdbId !== expected.tmdbId ||
          tvPosterUrlSchema.parse(metadata.posterUrl) !== null || json(this.refs("entry", expected.id)) !== json(expected.refs)) return false;
      return Number(this.db.query("UPDATE tv_entries SET metadata_json=json_set(metadata_json,'$.posterUrl',?),updated_at=? WHERE id=?")
        .run(poster, new Date().toISOString(), expected.id).changes) === 1;
    });
  }

  episode(id: number, entryId?: number): TvEpisode | null {
    const row = this.db.query("SELECT metadata_json FROM tv_episodes WHERE id=?").get(id) as { metadata_json: string } | null;
    if (!row) return null;
    if (entryId !== undefined && !this.db.query("SELECT 1 FROM tv_entry_episodes WHERE entry_id=? AND episode_id=?").get(entryId, id)) return null;
    return {
      ...JSON.parse(row.metadata_json), id, refs: this.refs("episode", id),
      numbering: entryId === undefined
        ? this.db.query(`SELECT entry_id AS entryId,scheme,season,episode,absolute,source FROM tv_episode_numbering
          WHERE episode_id=? ORDER BY entry_id,scheme`).all(id)
        : this.db.query(`SELECT entry_id AS entryId,scheme,season,episode,absolute,source FROM tv_episode_numbering
          WHERE entry_id=? AND episode_id=? ORDER BY scheme`).all(entryId, id),
    } as TvEpisode;
  }

  episodes(entryId: number): TvEpisode[] {
    const rows = this.db.query<{ id: number; metadata_json: string }, [number]>(`
      SELECT e.id,e.metadata_json FROM tv_entry_episodes members JOIN tv_episodes e ON e.id=members.episode_id
      WHERE members.entry_id=? ORDER BY e.id`).all(entryId);
    if (!rows.length) return [];
    const refs = new Map<number, TvExternalRef[]>();
    for (const { episodeId, ...ref } of this.db.query<TvExternalRef & { episodeId: number }, [number]>(`
      SELECT r.episode_id AS episodeId,r.provider,r.external_id AS id,NULLIF(r.instance,'') AS instance,r.source
      FROM tv_entry_episodes members JOIN tv_episode_refs r ON r.episode_id=members.episode_id
      WHERE members.entry_id=? ORDER BY r.episode_id,r.provider,r.instance,r.external_id`).all(entryId)) {
      const group = refs.get(episodeId) ?? [];
      group.push(ref);
      refs.set(episodeId, group);
    }
    const numbering = new Map<number, TvEpisode["numbering"]>();
    for (const { episodeId, ...number } of this.db.query<TvEpisode["numbering"][number] & { episodeId: number }, [number]>(`
      SELECT episode_id AS episodeId,entry_id AS entryId,scheme,season,episode,absolute,source
      FROM tv_episode_numbering WHERE entry_id=? ORDER BY episode_id,scheme`).all(entryId)) {
      const group = numbering.get(episodeId) ?? [];
      group.push(number);
      numbering.set(episodeId, group);
    }
    return rows.map(({ id, metadata_json }) => ({ ...JSON.parse(metadata_json), id,
      refs: refs.get(id) ?? [], numbering: numbering.get(id) ?? [] }));
  }

  target(id: number): TvTarget | null {
    return this.db.query(`SELECT * FROM ${publicationReads(this.db).tv} WHERE id=?`).get(id) as TvTarget | null;
  }

  targets(): TvTarget[] {
    return this.db.query(`SELECT * FROM ${publicationReads(this.db).tv} ORDER BY id`).all() as TvTarget[];
  }

  hasTargets(): boolean {
    return Boolean(this.db.query(`SELECT 1 FROM ${publicationReads(this.db).tvPolicies} LIMIT 1`).get());
  }

  activeRequestCount(targetId: number): number {
    return (this.db.query(`SELECT COUNT(*) AS n FROM ${requestReads(this.db).tv} WHERE target_id=? AND withdrawn_at IS NULL`).get(targetId) as { n: number }).n;
  }

  torrent(clientId: string, nativeId: string) {
    return new TorrentRecordsRepo(this.db, this.beforeWrite).get(clientId, nativeId);
  }

  bindDownload(acquisitionId: number, ref: TorrentRef, location: DownloadLocation, offerKey: string): number {
    return this.transaction(() => {
      if (!this.acquisition(acquisitionId)) throw new Error("Unknown TV acquisition");
      const { id } = new TorrentRecordsRepo(this.db, this.beforeWrite).reserve(ref, location, offerKey, { ownership_tag: "Podible TV" });
      bindTransfer(this.db, "tv", acquisitionId, id);
      return id;
    });
  }

  observeDownload(id: number, snapshot: TorrentSnapshot): void {
    new TorrentRecordsRepo(this.db, this.beforeWrite).observe(id, snapshot);
  }

  downloads(targetId: number) {
    const { shared, records } = torrentReads(this.db);
    return this.db.query(`SELECT t.* FROM ${records} t JOIN ${videoTransferSource(shared)("tv")} d ON d.torrent_id=t.id
      WHERE d.target_id=? ORDER BY d.acquisition_id DESC,t.id DESC`).all(targetId) as TorrentRecord[];
  }

  acquisitionDownloads(acquisitionId: number) {
    const { shared, records } = torrentReads(this.db);
    return this.db.query(`SELECT t.* FROM ${records} t JOIN ${videoTransferSource(shared)("tv")} d ON d.torrent_id=t.id
      WHERE d.acquisition_id=? ORDER BY t.id`).all(acquisitionId) as TorrentRecord[];
  }

  requestDownloadObservations(acquisitionIds: number[]) {
    return this.downloadBindings(acquisitionIds).filter((row): row is typeof row & { observation: string } => row.observation !== null);
  }

  downloadBindings(acquisitionIds: number[]) {
    const { shared, records } = torrentReads(this.db);
    return this.db.query<{ acquisitionId: number; torrentId: number; observation: string | null;
      client_id: string; native_id: string; location_json: string }, [string]>(`
      SELECT d.acquisition_id AS acquisitionId,t.id AS torrentId,t.observation_json AS observation,
        t.client_id,t.native_id,t.location_json
      FROM json_each(?) ids JOIN ${videoTransferSource(shared)("tv")} d ON d.acquisition_id=ids.value
      JOIN ${records} t ON t.id=d.torrent_id
      WHERE t.ownership_tag='Podible TV'
      AND NOT EXISTS (SELECT 1 FROM tv_acquisition_rejections r
        WHERE r.acquisition_id=d.acquisition_id AND r.torrent_id=t.id)
    `).all(JSON.stringify(acquisitionIds));
  }

  recordPackEvidence(torrentId: number, source: unknown): void {
    this.beforeWrite();
    this.db.query("INSERT OR IGNORE INTO tv_acquisition_pack_evidence(torrent_id,source_json) VALUES(?,?)")
      .run(torrentId, json(source));
  }

  canInterruptDownload(torrentId: number, acquisitionId: number): boolean {
    return canInterruptDownload(this.db, "tv", torrentId, acquisitionId);
  }
  canPauseWithdrawnDownload(torrentId: number): boolean {
    return canPauseWithdrawnVideo(this.db, "tv", torrentId);
  }
  withdrawalCandidates(client: string) {
    return withdrawalCandidates(this.db, "tv", client);
  }

  siblingPackEvidence(targetId: number, acquisitionId: number) {
    const { shared, keys } = torrentReads(this.db);
    return this.db.query<{ torrent_id: number; source_json: string; job_ids_json: string }, [number, number]>(`
      SELECT e.torrent_id,e.source_json,json_group_array(DISTINCT a.job_id) AS job_ids_json
      FROM ${shared ? sharedVideoHistory("tv") : "tv_acquisitions"} a JOIN ${videoTransferSource(shared)("tv")} d ON d.acquisition_id=a.id
      JOIN tv_acquisition_pack_evidence e ON e.torrent_id=d.torrent_id
      JOIN ${keys} t ON t.id=d.torrent_id AND t.ownership_tag='Podible TV'
      WHERE a.target_id=? AND a.id<>? AND a.finished_at IS NULL AND a.job_id IS NOT NULL
        AND NOT EXISTS (SELECT 1 FROM job_commands c JOIN jobs j ON j.id=c.job_id AND j.execution_generation=c.generation
          WHERE c.job_id=a.job_id AND c.kind='cancel')
      GROUP BY e.torrent_id ORDER BY MAX(a.id) DESC`).all(targetId, acquisitionId);
  }

  recordEpisodeRejection(acquisitionId: number, attemptKey: string, torrentId: number, offerKey: string, episodeIds: number[]): void {
    this.transaction(() => {
      const inserted = this.db.query(`INSERT OR IGNORE INTO tv_acquisition_rejections
        (acquisition_id,attempt_key,torrent_id,offer_key,episode_ids_json) VALUES(?,?,?,?,?)`)
        .run(acquisitionId, attemptKey, torrentId, offerKey, json(episodeIds));
      if (inserted.changes) recordTvRejectionRelease(this.db, acquisitionId, offerKey);
    });
  }

  episodeRejections(targetId: number, episodeIds: number[]) {
    if (!episodeIds.length) return [];
    const shared = usesLifecycle(this.db);
    const identity = shared ? "lifecycle_transfers t ON t.id='torrent:' || r.torrent_id" : "media_torrents t ON t.id=r.torrent_id";
    return this.db.query<{ offer_key: string; native_id: string }, [number, string]>(`SELECT DISTINCT r.offer_key,t.native_id
      FROM ${shared ? "tv_attempt_keys" : "tv_acquisitions"} a JOIN tv_acquisition_rejections r ON r.acquisition_id=a.id
      JOIN ${identity} WHERE a.target_id=?
      AND NOT EXISTS (SELECT 1 FROM json_each(?) wanted
        WHERE wanted.value NOT IN (SELECT value FROM json_each(r.episode_ids_json)))`).all(targetId, json(episodeIds));
  }

  request(userId: number, catalog: TvCatalogEntry, policy: TvPolicy, episodeKeys: string[]): TvRequestResult {
    return this.transaction(() => {
      const entry = this.upsertEntry(catalog);
      return this.requestEpisodes(userId, entry.id, policy, this.resolveKeys(entry, episodeKeys));
    });
  }

  /** Keep season intent in the durable request key, independently of known episode membership. */
  requestSeasons(userId: number, catalog: TvCatalogEntry, policy: TvPolicy, seasonNumbers: number[]): TvRequestResult {
    const seasons = [...new Set(z.array(z.number().int().nonnegative().safe()).min(1).max(500).parse(seasonNumbers))].sort((a, b) => a - b);
    const selected = catalog.episodes.filter((episode) => episode.numbering.some((n) =>
      n.scheme === "tvdb:aired" && n.season !== null && seasons.includes(n.season)));
    if (seasons.some((season) => !selected.some((ep) => ep.numbering.some((n) => n.scheme === "tvdb:aired" && n.season === season))))
      throw new Error("Selected TV season has no canonical episodes");
    return this.requestNativeSelection(userId, catalog, policy, seasons, [], selected.map(ep => ep.key));
  }

  requestNativeSelection(userId: number, catalog: TvCatalogEntry, policy: TvPolicy,
    seasonNumbers: number[], specialEpisodeKeys: string[], episodeKeys: string[]): TvRequestResult {
    const tmdbId = z.number().int().positive().safe().parse(catalog.tmdbId);
    return this.transaction(() => {
      const entry = this.upsertEntry(catalog);
      return this.requestEpisodes(userId, entry.id, policy, this.resolveKeys(entry, episodeKeys),
        undefined, nativeTvRequestKey(tmdbId, seasonNumbers, specialEpisodeKeys));
    });
  }

  requestApproved(input: {
    userId: number; entry: TvCatalogEntry; policy: TvPolicy; episodeKeys: string[]; origin: TvRequestOrigin;
  }): TvRequestResult {
    return this.transaction(() => {
      const entry = this.upsertEntry(input.entry);
      return this.requestEpisodes(input.userId, entry.id, input.policy, this.resolveKeys(entry, input.episodeKeys), input.origin);
    });
  }

  private resolveKeys(entry: TvEntry, keys: string[]): number[] {
    return ids(keys.map((key) => {
      const ep = entry.episodes.find((e) => e.key === key);
      if (!ep) throw new Error("Selected episode key is not a member of this entry");
      return ep.id;
    }));
  }

  requestEpisodes(userId: number, entryId: number, policy: TvPolicy, episodeIds: number[], origin?: TvRequestOrigin, nativeRequestKey?: string): TvRequestResult {
    const selected = ids(episodeIds);
    if (!selected.length) throw new Error("A TV request needs selected episodes resolved upstream");
    const policyJson = json(z.record(z.string(), z.unknown()).parse(policy));
    if (origin) {
      z.string().min(1).parse(origin.instance);
      z.number().int().positive().parse(origin.externalRequestId);
    }
    return this.transaction(() => {
      if (!this.entry(entryId)) throw new Error("Unknown TV entry");
      for (const id of selected)
        if (!this.episode(id, entryId)) throw new Error("Selected episode belongs to another entry");
      const demand = requests(this.db);
      const prior = origin && this.origin(origin.instance, origin.externalRequestId, entryId);
      if (prior) {
        const request = this.requestById(prior.requestId)!;
        const target = this.target(request.target_id)!;
        if (request.user_id !== userId || target.entry_id !== entryId || target.policy_json !== policyJson)
          throw new Error("Seerr origin conflicts with its original principal, entry or policy");
        demand.extendTv(request.id, selected);
        this.db.query("UPDATE tv_request_origins SET source_json=? WHERE instance=? AND external_request_id=? AND entry_id=?")
          .run(json(origin.source), origin.instance, origin.externalRequestId, entryId);
        return { requestId: request.id, targetId: target.id, entryId, episodeIds: this.requestedEpisodeIds(request.id) };
      }
      const now = new Date().toISOString();
      const target = publicationScope(this.db, "tv", entryId, createHash("sha256").update(policyJson).digest("hex"), policyJson, now);
      const requestKey = origin ? json(["seerr", origin.instance, origin.externalRequestId]) : nativeRequestKey ?? "direct";
      const requestId = demand.request({ family: "tv", userId, scopeId: target.id, requestKey,
        source: origin ? "seerr" : "direct", episodeIds: selected, at: now });
      if (origin)
        this.db.query(`INSERT INTO tv_request_origins(instance,external_request_id,entry_id,request_id,source_json,created_at)
          VALUES(?,?,?,?,?,?)`).run(origin.instance, origin.externalRequestId, entryId, requestId, json(origin.source), now);
      this.event(target.id, null, `tv-request:${requestId}`, "requested", "TV episodes requested");
      return { requestId, targetId: target.id, entryId, episodeIds: this.requestedEpisodeIds(requestId) };
    });
  }


  origins(instance?: string, externalRequestId?: number) {
    return (this.db.query(`SELECT instance,external_request_id AS externalRequestId,entry_id AS entryId,
      request_id AS requestId,source_json,created_at AS createdAt FROM tv_request_origins
      WHERE (? IS NULL OR instance=?) AND (? IS NULL OR external_request_id=?) ORDER BY instance,external_request_id,entry_id`)
      .all(instance ?? null, instance ?? null, externalRequestId ?? null, externalRequestId ?? null) as {
        instance: string; externalRequestId: number; entryId: number; requestId: number; source_json: string; createdAt: string;
      }[]).map(({ source_json, ...row }) => ({ ...row, source: JSON.parse(source_json) as unknown }));
  }

  origin(instance: string, externalRequestId: number, entryId?: number) {
    const origins = this.origins(instance, externalRequestId).filter((o) => entryId === undefined || o.entryId === entryId);
    if (origins.length > 1) throw new Error("Seerr origin spans multiple entries; specify entryId or use origins()");
    return origins[0] ?? null;
  }

  requestById(id: number): TvRequest | null {
    return this.db.query(`SELECT * FROM ${requestReads(this.db).tv} WHERE id=?`).get(id) as TvRequest | null;
  }

  requests(userId?: number): TvRequest[] {
    return this.db.query(`SELECT * FROM ${requestReads(this.db).tv} WHERE (? IS NULL OR user_id=?) ORDER BY id DESC`).all(userId ?? null, userId ?? null) as TvRequest[];
  }

  episodeClaims(targetId: number, episodeIds: readonly number[]) {
    const history = requestReads(this.db);
    return this.db.query<RequestClaim, [number, string]>(`
      SELECT DISTINCT ${claimColumns} FROM ${history.tvClaims} r JOIN ${history.episodes} m ON m.request_id=r.id
      WHERE r.target_id=? AND m.episode_id IN (SELECT value FROM json_each(?))
      ORDER BY r.id`).all(targetId, JSON.stringify(episodeIds));
  }

  feedInventory(includePromotion: boolean, targetId?: number) {
    const history = requestReads(this.db);
    const publications = publicationSql(history.shared);
    const rows = this.db.query<TvTarget & RequestClaim & {
      episode_id: number; opted_in: 0 | 1; version_id: number | null;
      desired_presence: "present" | "evicted" | null; intent_revision: number | null;
    },
      [number, string] | [number, string, number]>(`
      WITH pilot(ids) AS MATERIALIZED (
        SELECT CASE WHEN json_valid(value_json) THEN CASE
          WHEN json_type(value_json)='array' AND json_array_length(value_json)<=${TV_SEASON_PACK_PROMOTION_MAX_TARGETS}
          THEN value_json ELSE '[]' END ELSE '[]' END
        FROM app_state WHERE ? AND key=?
      ), allowed(id) AS MATERIALIZED (
        SELECT DISTINCT choice.value FROM pilot JOIN json_each(pilot.ids) choice
        WHERE NOT EXISTS (SELECT 1 FROM json_each(pilot.ids) invalid
          WHERE invalid.type<>'integer' OR invalid.value<1 OR invalid.value>${Number.MAX_SAFE_INTEGER})
      )
      SELECT t.id,t.entry_id,t.policy_json,t.revision,t.created_at,${claimColumns},m.episode_id,
        allowed.id IS NOT NULL AS opted_in,active.version_id,intent.desired_presence,intent.revision AS intent_revision
      FROM ${history.tvClaims} r JOIN ${history.wanted} m ON m.request_id=r.id JOIN ${publications.tv} t ON t.id=r.target_id
      LEFT JOIN allowed ON allowed.id=t.id
      LEFT JOIN ${publications.episodes} active ON active.target_id=t.id AND active.episode_id=m.episode_id
      LEFT JOIN retention_resources intent ON intent.namespace='tv-target' AND intent.resource_id=CAST(t.id AS TEXT)
      ${targetId === undefined ? "" : "WHERE r.target_id=?"}
      ORDER BY r.target_id,r.id,m.episode_id`).all(...(targetId === undefined ?
        [Number(includePromotion), TV_SEASON_PACK_PROMOTION_PILOT] : [Number(includePromotion), TV_SEASON_PACK_PROMOTION_PILOT, targetId]));
    const targets = new Map<number,TvFeedInventory>();
    for (const { requestId,userId,source,createdAt,episode_id,opted_in,version_id,desired_presence,intent_revision,...target } of rows) {
      let item = targets.get(target.id);
      if (!item) {
        const retention = desired_presence && intent_revision !== null
          ? { desiredPresence:desired_presence, revision:intent_revision } : null;
        item = { target, optedIn:Boolean(opted_in), demand:[], active:new Map(), retention };
        targets.set(target.id,item);
      }
      if (version_id !== null) item.active.set(episode_id,{ episode_id,version_id });
      let request = item.demand.at(-1);
      if (!request || request.requestId !== requestId) item.demand.push(request = { requestId, userId, source, createdAt, episodeIds: [] });
      request.episodeIds.push(episode_id);
    }
    return targets;
  }

  requestCards(userId: number) {
    const history = requestReads(this.db);
    const publications = publicationSql(history.shared);
    return this.db.query<{
      entryId: number; requestId: number; key: string; title: string; year: number | null; posterUrl: string | null; tmdbId: number | null;
      requestedEpisodes: number; availableEpisodes: number; futureEpisodes: number; evicted: 0 | 1; latestJobId: number | null;
      seasons: string;
    }, [number, number]>(`SELECT t.entry_id AS entryId,r.id AS requestId,e.catalog_key AS key,
      json_extract(e.metadata_json,'$.title') AS title,json_extract(e.metadata_json,'$.year') AS year,
      json_extract(e.metadata_json,'$.posterUrl') AS posterUrl,json_extract(e.metadata_json,'$.tmdbId') AS tmdbId,
      COUNT(m.episode_id) AS requestedEpisodes,COUNT(a.episode_id) AS availableEpisodes,
      SUM(CASE WHEN m.episode_id IS NOT NULL AND a.episode_id IS NULL
        AND COALESCE(unixepoch(json_extract(ep.metadata_json,'$.airDate')) > ?,1) THEN 1 ELSE 0 END) AS futureEpisodes,
      COALESCE(p.desired_presence='evicted',0) OR COUNT(m.episode_id)=0 AS evicted,
      ${latestTvJob(this.db)} AS latestJobId,
      json_group_array(DISTINCT n.season) AS seasons
      FROM ${history.tv} r JOIN ${publications.tvPolicies} t ON t.id=r.target_id JOIN tv_entries e ON e.id=t.entry_id
      LEFT JOIN ${history.wanted} m ON m.request_id=r.id
      LEFT JOIN tv_episodes ep ON ep.id=m.episode_id
      LEFT JOIN ${publications.episodes} a ON a.target_id=t.id AND a.episode_id=m.episode_id
      LEFT JOIN tv_episode_numbering n ON n.entry_id=t.entry_id AND n.episode_id=m.episode_id AND n.scheme='tvdb:aired'
      LEFT JOIN retention_resources p ON p.namespace='tv-target' AND p.resource_id=CAST(t.id AS TEXT)
      WHERE r.user_id=? AND r.withdrawn_at IS NULL GROUP BY r.id ORDER BY r.id DESC`)
      .all(Math.floor(Date.now() / 1000), userId);
  }

  canAccessTarget(userId: number, targetId: number): boolean {
    return Boolean(this.db.query(`SELECT 1 FROM ${requestReads(this.db).tv} WHERE user_id=? AND target_id=? AND withdrawn_at IS NULL`).get(userId, targetId));
  }

  withdrawRequest(id: number) {
    return this.transaction(() => {
      return requests(this.db).withdraw("tv", id, new Date().toISOString());
    });
  }

  requestedEpisodeIds(requestId: number): number[] {
    return (this.db.query(`SELECT episode_id FROM ${requestReads(this.db).episodes} WHERE request_id=? ORDER BY episode_id`).all(requestId) as { episode_id: number }[]).map((r) => r.episode_id);
  }

  wantedEpisodeIds(requestId: number) {
    return this.db.query<{ episode_id: number }, [number]>(`SELECT episode_id FROM ${requestReads(this.db).wanted}
      WHERE request_id=? ORDER BY episode_id`).all(requestId).map(row => row.episode_id);
  }

  requestedEpisodes(requestId: number): TvEpisode[] {
    const request = this.requestById(requestId);
    if (!request) return [];
    const entryId = this.target(request.target_id)!.entry_id;
    return this.requestedEpisodeIds(requestId).map((id) => this.episode(id, entryId)!);
  }

  missingEpisodes(requestId: number): TvEpisode[] {
    const request = this.requestById(requestId);
    if (!request) throw new Error("Unknown TV request");
    const available = new Set(this.activeEpisodes(request.target_id).map((ep) => ep.episode_id));
    const entryId = this.target(request.target_id)!.entry_id;
    return this.wantedEpisodeIds(requestId).filter(id => !available.has(id)).map(id => this.episode(id, entryId)!);
  }

  acquisition(id: number): TvAcquisition | null {
    return videoAttempts(this.db,"tv",{id})[0] ?? null;
  }

  acquisitions(targetId: number): TvAcquisition[] {
    return videoAttempts(this.db,"tv",{targetId});
  }

  openJobs(targetId: number) {
    return openVideoJobs(this.db,"tv",targetId,this.getJob);
  }

  sharesBatches() { return usesLifecycle(this.db); }

  batchDemand(a: Pick<TvAcquisition,"id" | "reason" | "target_id">) {
    // Season promotion requires a specific, still-authorized roster.
    if (a.reason === "upgrade") return null;
    return tvAttemptDemand(this.db,a.id,a.target_id);
  }

  private reservedEpisodes(a: TvAcquisition, requestId: number | null) {
    const batch = this.batchDemand(a);
    if (batch) {
      const items = [...batch].filter(([,claims]) => requestId !== null && claims.includes(requestId)).map(([id]) => id);
      return items.length ? { items } : null;
    }
    if (a.request_id !== requestId) return null;
    return { items: a.decision_json ? decisionEpisodes(JSON.parse(a.decision_json)) : undefined };
  }

  reservations(targetId: number, requestId: number | null) {
    return this.openJobs(targetId).flatMap(({attempt,active}) => {
      const reservation = active && this.reservedEpisodes(attempt,requestId);
      return reservation ? [{job:attempt,items:reservation.items}] : [];
    });
  }

  requestHistory(attempts: TvAcquisition[], request: {id:number;target_id:number}) {
    const shared = new Set(this.reservations(request.target_id,request.id).map(({job}) => job.id));
    return attempts.filter(a => a.request_id === request.id || shared.has(a.id));
  }

  allocate(targetId: number, requestId: number | null, ids: number[] | undefined, resume?: ResumeVideo) {
    // An unscoped search joins one existing reservation for this request.
    const requested = ids ?? [targetId];
    return allocateVideo(this.db, "tv", targetId, this.getJob, requested, attempt => {
      const reservation = this.reservedEpisodes(attempt, requestId);
      if (!reservation) return null;
      return ids && reservation.items ? reservation.items : requested;
    }, resume);
  }

  startAcquisition(targetId: number, reason: TvAcquisition["reason"], enqueue: (id: number) => number,
    requestId?: number, batchEpisodeIds?: number[], resume?: ResumeVideo) {
    return this.transaction(() => {
      if (!this.target(targetId)) throw new Error("Unknown TV target");
      if (requestId !== undefined) {
        const request = this.requestById(requestId);
        if (!request || request.target_id !== targetId || request.withdrawn_at !== null)
          throw new Error("Acquisition request does not belong to the active target");
      }
      if (batchEpisodeIds) {
        batchEpisodeIds = ids(z.array(z.number().int().positive()).min(1).max(64).parse(batchEpisodeIds));
        const requested = new Set(requestId ? this.wantedEpisodeIds(requestId) : []);
        if (batchEpisodeIds.some(id => !requested.has(id))) throw new Error("Episode batch is outside this request");
      }
      const { joined, needed } = this.allocate(targetId, requestId ?? null, batchEpisodeIds, resume);
      // A promotion is a single approved roster, never a smaller pack.
      if (!needed.length || (reason === "upgrade" && joined.length))
        return { acquisition: joined[0]!, shared: true };
      if (batchEpisodeIds) batchEpisodeIds = needed;
      const id = startVideoAttempt(this.db, { kind: "tv", targetId, reason, requestId },
        key => z.number().int().positive().parse(enqueue(key)));
      if (batchEpisodeIds) this.decision(id, { batchEpisodeIds });
      return { acquisition: this.acquisition(id)!, shared: false };
    });
  }

  decision(id: number, value: unknown): void {
    this.transaction(() => recordVideoDecision(this.db, "tv", id, json(value), decisionEpisodes(value)));
  }

  finishAcquisition(id: number, status: "finished" | "cancelled" = "finished"): void {
    this.transaction(() => {
      if (!this.acquisition(id)) throw new Error("Unknown TV acquisition");
      finishVideoAttempt(this.db, "tv", id, status);
    });
  }

  version(id: number): TvVersion | null {
    return this.versionsBy("id", id)[0] ?? null;
  }

  private versionsBy(column: "id" | "target_id", value: number): TvVersion[] {
    return this.db.query<{
      id: number; entry_id: number; target_id: number; acquisition_id: number; facts_json: string;
    }, [number]>(`SELECT v.id,v.entry_id,v.target_id,h.acquisition_id,v.facts_json
      FROM ${videoVersionKeys(this.db,"tv")} v
      JOIN ${attributedVideoVersions(this.db,"tv")} h ON v.id=h.version_id
      WHERE v.${column}=? ORDER BY v.id DESC`).all(value).map(row => {
      const files = videoFiles(this.db,"tv",row.id);
      return { id: row.id, entryId: row.entry_id, targetId: row.target_id, acquisitionId: row.acquisition_id,
        facts: JSON.parse(row.facts_json) as unknown, files, episodeIds: ids(files.flatMap((f) => f.episodeIds)) };
    });
  }

  versionDownloads(versionId: number, acquisitionId: number) {
    return versionDownloads(this.db, "tv:" + versionId) ?? this.acquisitionDownloads(acquisitionId);
  }

  versionSources(targetId: number) {
    return this.versionsBy("target_id", targetId).map(version => ({
      version, acquisition: this.acquisition(version.acquisitionId)!,
      downloads: this.versionDownloads(version.id, version.acquisitionId),
    }));
  }

  attemptVersionId(acquisitionId: number) {
    return this.db.query<{ version_id: number }, [number]>(
      `SELECT version_id FROM ${videoVersionHistory(this.db,"tv")} WHERE acquisition_id=?`,
    ).get(acquisitionId)?.version_id;
  }
  publishedItems(attempt: TvAcquisition) {
    return publishedItems(this.db,"tv",attempt);
  }

  recordVersion(acquisitionId: number, facts: unknown, rawFiles: TvContentFile[]): number {
    z.object({ identityVerified: z.literal(true) }).parse(facts);
    const files = z.array(tvContentFileSchema).min(1, "A TV version needs content files").parse(rawFiles)
      .map((f) => ({ ...f, episodeIds: ids(f.episodeIds) }));
    if (new Set(files.map((f) => f.id)).size !== files.length) throw new Error("Duplicate content file identity");
    return this.transaction(() => {
      const acquisition = this.acquisition(acquisitionId);
      const target = acquisition && this.target(acquisition.target_id);
      if (!target) throw new Error("Unknown TV acquisition");
      const prior = this.attemptVersionId(acquisitionId);
      if (prior !== undefined) return verifyRecordedVersion(this.db,"tv",this.version(prior),facts,files);
      for (const file of files) {
        for (const ep of file.episodeIds)
          if (!this.episode(ep, target.entry_id)) throw new Error("Content episode belongs to another entry");
        if (this.db.query(`SELECT 1 FROM ${videoMembers(this.db,"movie")} WHERE file_id=?`).get(file.id) ||
          this.db.query(`SELECT 1 FROM ${videoMembers(this.db,"tv")} WHERE file_id=? AND entry_id<>?`).get(file.id, target.entry_id))
          throw new Error("Content file is owned by another media entry");
        const previousCoverage = ids((this.db.query(`SELECT DISTINCT episode_id FROM ${videoMembers(this.db,"tv")} WHERE file_id=?`)
          .all(file.id) as { episode_id: number }[]).map((r) => r.episode_id));
        if (previousCoverage.length && json(previousCoverage) !== json(file.episodeIds))
          throw new Error("Content file already has different episode coverage");
      }
      const now = new Date().toISOString();
      if (usesLifecycle(this.db)) {
        for (const file of files) claimManagedFile(this.db, file, now, json);
        const id = recordTvVersion(this.db, target, acquisitionId, json(facts), now, files);
        recordTvVersionReleases(this.db, acquisitionId, json(facts));
        bindTvSource(this.db,id,acquisitionId,json(facts));
        return id;
      }
      const row = this.db.query("INSERT INTO tv_versions(entry_id,target_id,acquisition_id,facts_json,created_at) VALUES(?,?,?,?,?) RETURNING id")
        .get(target.entry_id, target.id, acquisitionId, json(facts), now) as { id: number };
      for (const [sequence, file] of files.entries()) {
        claimManagedFile(this.db, file, now, json);
        this.db.query("INSERT INTO tv_version_files(version_id,entry_id,file_id,sequence) VALUES(?,?,?,?)").run(row.id, target.entry_id, file.id, sequence);
        for (const ep of file.episodeIds)
          this.db.query("INSERT INTO tv_version_file_episodes(version_id,file_id,entry_id,episode_id) VALUES(?,?,?,?)")
            .run(row.id, file.id, target.entry_id, ep);
      }
      return row.id;
    });
  }

  activeEpisodes(targetId: number): TvActiveEpisode[] {
    return this.db.query(`SELECT episode_id,version_id FROM ${publicationReads(this.db).episodes} WHERE target_id=? ORDER BY episode_id`).all(targetId) as TvActiveEpisode[];
  }

  publications(): TvPublication[] {
    return this.db.query(`SELECT * FROM ${pendingPublications(this.db,"tv")} ORDER BY target_id`).all() as TvPublication[];
  }

  publicationViewRows(targetId?: number, includeStaged = true) {
    type Row = {
      targetId: number; versionId: number; episodeId: number; fileId: string; relativePath: string; sizeBytes: number;
      title: string; year: number | null; tvdbId: number | null;
      staged: 0 | 1; selected: 0 | 1; season: number | null; episode: number | null;
    };
    const members = videoMembership(this.db);
    if (members.shared) checkSharedLinks(this.db,"tv",targetId,includeStaged);
    const episodes = publicationSql(members.shared).episodes;
    const staged = members.shared
      ? `SELECT i.target_id, k.id AS version_id, i.episode_id FROM lifecycle_publications p
         JOIN lifecycle_tv_items i USING(item_id) JOIN tv_version_keys k ON k.version_id=p.version_id
         WHERE p.status='staged'`
      : `SELECT p.target_id,p.version_id,m.episode_id FROM tv_publications p
         JOIN tv_version_file_episodes m ON m.version_id=p.version_id`;
    // Find candidate files first, then read every episode in each file. Filtering
    // episode rows instead would hide partially selected multi-episode files.
    return this.db.query<Row, [number | null, number]>(`
      WITH staged AS (${staged}), wanted_files AS (
        SELECT a.target_id,m.version_id,m.file_id
        FROM ${episodes} a
        JOIN ${members.tv} m ON m.version_id=a.version_id AND m.episode_id=a.episode_id
        WHERE (?1 IS NULL OR a.target_id=?1)
        UNION
        SELECT p.target_id,vf.version_id,vf.file_id
        FROM staged p JOIN ${members.tv} vf ON vf.version_id=p.version_id AND vf.episode_id=p.episode_id
        WHERE ?2=1 AND (?1 IS NULL OR p.target_id=?1)
      )
      SELECT w.target_id AS targetId,w.version_id AS versionId,w.file_id AS fileId,vf.episode_id AS episodeId,
        vf.relative_path AS relativePath, vf.size_bytes AS sizeBytes,
        json_extract(e.metadata_json,'$.title') AS title,
        json_extract(e.metadata_json,'$.year') AS year,
        json_extract(e.metadata_json,'$.tvdbId') AS tvdbId,
        (p.version_id IS NOT NULL) AS staged,
        (a.version_id IS NOT NULL) AS selected,n.season,n.episode
      FROM wanted_files w
      JOIN ${members.files("tv")} vf ON vf.version_id=w.version_id AND vf.file_id=w.file_id
      JOIN tv_entries e ON e.id=vf.entry_id
      LEFT JOIN staged p ON ?2=1 AND p.target_id=w.target_id AND p.version_id=w.version_id AND p.episode_id=vf.episode_id
      LEFT JOIN ${episodes} a ON a.target_id=w.target_id AND a.version_id=w.version_id AND a.episode_id=vf.episode_id
      LEFT JOIN tv_episode_numbering n ON n.entry_id=vf.entry_id AND n.episode_id=vf.episode_id AND n.scheme='tvdb:aired'
      ORDER BY w.target_id,w.version_id,vf.sequence,vf.episode_id
    `).all(targetId ?? null, includeStaged ? 1 : 0);
  }

  publicationAcquisitionId(targetId: number) {
    return publicationOwner(this.db,"tv",targetId);
  }

  publicationRecovery(row: PendingPublication) {
    return publicationRecovery(this.db,"tv",row);
  }

  private ownedVersion(targetId: number, versionId: number): { target: TvTarget; version: TvVersion } {
    const target = this.target(targetId);
    const version = this.version(versionId);
    if (!target || !version || version.targetId !== targetId || version.entryId !== target.entry_id)
      throw new Error("TV version belongs to another target or entry");
    if (!version.files.length || version.files.some((f) => !f.episodeIds.length))
      throw new Error("TV version has unverified episode coverage");
    return { target, version };
  }

  stagedVersion(versionId: number) {
    const version = this.version(versionId);
    if (!version) throw new Error("Missing TV publication version");
    const episodes = stagedEpisodes(this.db,versionId);
    return episodes ? selectVersionFiles(version,episodes) : version;
  }

  stagePublication(targetId: number, versionId: number, expectedRevision?: number, selected?: number[]): void {
    this.transaction(() => {
      assertPublicationLinks(this.db,"tv",targetId);
      assertVersionContentAvailable(this.db, "tv", versionId);
      const { target, version } = this.ownedVersion(targetId, versionId);
      this.assertHealthyFiles(version);
      if (selected) selectVersionFiles(version,selected);
      const prior = this.publications().find((p) => p.target_id === targetId);
      if (prior) {
        if (prior.version_id !== versionId) throw new Error("Another TV publication is pending");
        if (expectedRevision !== undefined && prior.expected_revision !== expectedRevision)
          throw new Error("TV publication revision conflicts with staged intent");
        return;
      }
      const revision = expectedRevision ?? target.revision;
      if (target.revision !== revision) throw new Error("TV target changed during publication");
      stagePublication(this.db, "tv", targetId, versionId, revision, selected?.map(id => `tv:${targetId}:${id}`), version.acquisitionId);
    });
  }

  private assertHealthyFiles(version: TvVersion) {
    const health = new ReleaseHealthRepo(this.db);
    if (version.files.some(file => health.isContentFileBlocked(file.id)))
      throw new Error("Cannot publish a TV file from a confirmed defective release");
  }

  packRetirementNomination(targetId: number, packVersionId: number) {
    const row = this.db.query<{ value_json: string }, [string]>("SELECT value_json FROM app_state WHERE key=?")
      .get(tvPackRetirementNominationKey(targetId, packVersionId));
    const parsed = tvPackRetirementNominationSchema.safeParse(readTvNominationJson(row?.value_json ?? null));
    return parsed.success && parsed.data.targetId === targetId && parsed.data.pack.versionId === packVersionId ? parsed.data : null;
  }

  private publicationFiles(versionIds: number[]) {
    const rows = this.db.query<{ version_id: number; id: string; size_bytes: number; episode_id: number | null }, [string]>(`
      SELECT vf.version_id,vf.file_id AS id,vf.size_bytes,vf.episode_id FROM ${videoFileMembers(this.db,"tv")} vf
      WHERE vf.version_id IN (SELECT value FROM json_each(?)) ORDER BY vf.version_id,vf.sequence,vf.episode_id
    `).all(json(versionIds));
    const versions = new Map<number, TvPublicationFile[]>();
    for (const row of rows) {
      let files = versions.get(row.version_id);
      if (!files) versions.set(row.version_id, files = []);
      let file = files.at(-1);
      if (file?.id !== row.id) files.push(file = { id: row.id, sizeBytes: row.size_bytes, episodeIds: [] });
      if (row.episode_id !== null) file.episodeIds.push(row.episode_id);
    }
    return versions;
  }

  private recordPackRetirementNomination(targetId: number, version: TvVersion, expectedRevision: number,
    previous: TvActiveEpisode[], previousFiles: ReadonlyMap<number, TvPublicationFile[]>) {
    const acquisition = this.acquisition(version.acquisitionId);
    if (acquisition?.reason !== "upgrade" || acquisition.request_id === null) return;
    const decision = z.object({ seasonPromotion: tvSeasonPromotionSchema }).safeParse(readTvNominationJson(acquisition.decision_json));
    if (!decision.success) return;
    const { season, revision, fingerprint, episodeIds } = decision.data.seasonPromotion;
    if (revision !== expectedRevision || json(ids(episodeIds)) !== json(version.episodeIds) || episodeIds.length !== version.episodeIds.length) return;
    const roster = this.db.query<{ episode_id: number }, [number, number]>(`SELECT episode_id FROM tv_episode_numbering
      WHERE entry_id=? AND season=? AND scheme='tvdb:aired' ORDER BY episode_id LIMIT 65`).all(version.entryId, season);
    if (json(roster.map(row => row.episode_id)) !== json(version.episodeIds)) return;
    const wanted = new Set(episodeIds);
    const replaced = previous.filter(row => wanted.has(row.episode_id));
    if (replaced.length !== wanted.size || new Set(replaced.map(row => row.version_id)).size < 2) return;
    const singles = replaced.filter(row => {
      const files = previousFiles.get(row.version_id);
      return files?.length === 1 && files[0]!.episodeIds.length === 1 && files[0]!.episodeIds[0] === row.episode_id;
    });
    if (!singles.length) return;
    // Read exact source bindings for the bounded season cohort, not all snatches for each acquisition.
    const { shared, records } = torrentReads(this.db);
    const sourceJoin = shared ? `
      JOIN lifecycle_version_transfers o ON o.version_id='tv:' || v.id AND o.acquisition_id='tv:' || h.acquisition_id
      JOIN torrent_keys k ON k.transfer_id=o.transfer_id JOIN ${records} t ON t.id=k.id` : `
      JOIN tv_acquisition_downloads d ON d.acquisition_id=h.acquisition_id
      JOIN ${records} t ON t.id=d.torrent_id
        AND t.client_id=CASE WHEN json_valid(v.facts_json) THEN json_extract(v.facts_json,'$.source.ref.clientId') END
        AND t.native_id=CASE WHEN json_valid(v.facts_json) THEN json_extract(v.facts_json,'$.source.ref.nativeId') END`;
    const bindings = this.db.query<TorrentRecord & { version_id: number; acquisition_id: number; facts_json: string }, [string]>(`
      SELECT t.*,v.id AS version_id,h.acquisition_id,v.facts_json
      FROM ${shared ? "tv_version_keys" : "tv_versions"} v
      JOIN ${versionHistory(shared,"tv")} h ON v.id=h.version_id
      ${sourceJoin}
      WHERE v.id IN (SELECT value FROM json_each(?))
    `).all(json([version.id, ...singles.map(row => row.version_id)]));
    const byVersion = new Map(bindings.map(binding => [binding.version_id, binding]));
    const packBinding = byVersion.get(version.id);
    const pack = packBinding && tvPackRetirementSource(version, packBinding);
    if (!pack) return;

    const candidates = singles.flatMap(row => {
      const binding = byVersion.get(row.version_id);
      if (!binding) return [];
      const proof = tvPackRetirementSource({ id: row.version_id, acquisitionId: binding.acquisition_id,
        facts: readTvNominationJson(binding.facts_json), files: previousFiles.get(row.version_id)! }, binding);
      return proof && proof.clientId === pack.clientId && proof.torrentId !== pack.torrentId ? [proof] : [];
    });
    const counts = new Map<number, number>();
    for (const candidate of candidates) counts.set(candidate.torrentId, (counts.get(candidate.torrentId) ?? 0) + 1);
    const superseded = candidates.filter(candidate => counts.get(candidate.torrentId) === 1);
    if (!superseded.length) return;

    const receipt = tvPackRetirementNominationSchema.safeParse({
      targetId, requestId: acquisition.request_id, publishedRevision: expectedRevision + 1, season,
      promotionFingerprint: fingerprint, episodeIds: version.episodeIds,
      pack, superseded,
    });
    if (!receipt.success) return;
    this.db.query("INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,?) ON CONFLICT(key) DO NOTHING")
      .run(tvPackRetirementNominationKey(targetId, version.id), json(receipt.data), new Date().toISOString());
  }

  promotePublication(targetId: number, versionId: number, expectedRevision: number, options?: { plexVerified: true; verifiedSeasonPack?: true }): void {
    this.transaction(() => {
      assertPublicationLinks(this.db,"tv",targetId);
      assertVersionContentAvailable(this.db, "tv", versionId);
      const { target } = this.ownedVersion(targetId, versionId);
      const publication = this.publications().find((p) => p.target_id === targetId);
      if (!publication || publication.version_id !== versionId || publication.expected_revision !== expectedRevision)
        throw new Error("TV publication is not staged at the expected revision");
      const version = this.stagedVersion(versionId);
      const active = this.activeEpisodes(targetId);
      if (target.revision === expectedRevision + 1 && version.episodeIds.every((id) => active.some((a) => a.episode_id === id && a.version_id === versionId))) return;
      this.assertHealthyFiles(version);
      const next = new Map(active.map((ep) => [ep.episode_id, ep.version_id]));
      for (const ep of version.episodeIds) next.set(ep, versionId);
      const previousFiles = this.publicationFiles([...new Set(active.map(ep => ep.version_id))].filter(id => id !== versionId));
      for (const [oldId, files] of previousFiles) {
        for (const file of files) {
          const remaining = file.episodeIds.filter((ep) => next.get(ep) === oldId);
          // A playable multi-episode file cannot truthfully represent only a subset.
          if (remaining.length > 0 && remaining.length !== file.episodeIds.length)
            throw new Error("TV promotion would partially invalidate an active multi-episode file");
        }
      }
      promoteEpisodes(this.db,targetId,target.entry_id,version.episodeIds,versionId,expectedRevision);
      if (options?.plexVerified) {
        const previouslyActive = new Set(active.map(ep => ep.episode_id));
        new NotificationsRepo(this.db, this.beforeWrite).tvPublished(targetId, expectedRevision + 1,
          version.episodeIds.filter(id => !previouslyActive.has(id)));
        if (options.verifiedSeasonPack) this.recordPackRetirementNomination(targetId, version, expectedRevision, active, previousFiles);
      }
    });
  }

  clearPublication(targetId: number, versionId: number): void {
    this.transaction(() => {
      const { target } = this.ownedVersion(targetId, versionId);
      const publication = this.publications().find((p) => p.target_id === targetId);
      if (!publication) return;
      const version = this.stagedVersion(versionId);
      const active = this.activeEpisodes(targetId);
      if (publication.version_id !== versionId || target.revision !== publication.expected_revision + 1 ||
        !version.episodeIds.every((id) => active.some((a) => a.episode_id === id && a.version_id === versionId)))
        throw new Error("Cannot retire an unpromoted TV publication");
      clearPublication(this.db, "tv", targetId, versionId);
    });
  }

  abortPublication(targetId: number, versionId: number): void {
    this.transaction(() => {
      // A failed staged copy may be unreadable. Check ownership and active
      // use without relying on the file or episode joins that failed.
      const owned = this.db.query(`SELECT 1 FROM ${videoVersionKeys(this.db,"tv")} v
        JOIN ${publicationReads(this.db).tvPolicies} t ON t.id=v.target_id AND t.entry_id=v.entry_id
        WHERE v.id=? AND t.id=?`).get(versionId,targetId);
      if (!owned) throw new Error("TV version belongs to another target or entry");
      const active = usesLifecycle(this.db)
        ? this.db.query("SELECT 1 FROM lifecycle_publications WHERE version_id=? AND status='active'").get("tv:" + versionId)
        : this.activeEpisodes(targetId).some(a => a.version_id === versionId);
      if (active)
        throw new Error("Cannot abort an active TV version");
      clearPublication(this.db, "tv", targetId, versionId);
    });
  }

  event(targetId: number, acquisitionId: number | null, key: string, stage: TvStage, message: string): void {
    z.enum(tvStages).parse(stage);
    this.transaction(() => {
      const prior = this.db.query("SELECT target_id,acquisition_id FROM tv_events WHERE event_key=?").get(key) as {
        target_id: number; acquisition_id: number | null;
      } | null;
      if (prior && (prior.target_id !== targetId || prior.acquisition_id !== acquisitionId))
        throw new Error("TV event key is owned by another target or acquisition");
      this.db.query(`INSERT INTO tv_events(target_id,acquisition_id,event_key,stage,message,created_at) VALUES(?,?,?,?,?,?)
        ON CONFLICT(event_key) DO NOTHING`).run(targetId, acquisitionId, key, stage, message, new Date().toISOString());
    });
  }

  events(targetId: number): TvEvent[] {
    return this.db.query("SELECT id,acquisition_id AS acquisitionId,stage,message,created_at AS createdAt FROM tv_events WHERE target_id=? ORDER BY id").all(targetId) as TvEvent[];
  }
}
