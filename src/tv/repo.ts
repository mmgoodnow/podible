import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import { videoQualityPolicySchema } from "@podible/video/quality";
import type { FamilyIdentity } from "@podible/application/formats";
import { availableEpisodes, checkSharedLinks, publicationSql, readTvClaims } from "../db/lifecycle/publication-reads";
import { displacedEpisodes, projectionKey, videoMembership, videoMembers, videoFiles } from "../db/lifecycle/video-members";
import { sharedVideoTransfers } from "../db/lifecycle/transfer-links";
import { claimColumns, requestReads } from "../db/lifecycle/request-reads";
import type { RequestClaim } from "@podible/engine/demand";
import type { Database } from "bun:sqlite";
import { requests } from "../db/lifecycle/demand";
import { publicationScope } from "../db/lifecycle/publications";
import { attributedVideoVersions, versionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { previewVideo, latestTvAcquisition, recordVideoDecision, tvAttemptDemand, videoHistory } from "../db/lifecycle/video-attempts";
import { VideoRepo } from "../db/lifecycle/video-repo";
import { decisionEpisodes } from "./decision";
import { createHash } from "node:crypto";
import { z } from "zod";
import { backdropUrlSchema } from "../media/tmdb-artwork";
import { tvCatalogEntrySchema, tvPosterUrlSchema, tvStages, type TvAcquisition, type TvActiveEpisode, type TvCatalogEntry, type TvEntry, type TvEpisode, type TvEvent, type TvExternalRef, type TvPolicy, type TvRequest, type TvRequestOrigin, type TvRequestResult, type TvStage, type TvTarget, type TvVersion } from "./types";

function tvPolicyJson(value: unknown) {
  const { minimumPreferenceGain: _retired, ...requirements } = z.record(z.string(), z.unknown()).parse(value);
  const policy = videoQualityPolicySchema.safeParse(requirements);
  return json(policy.success ? policy.data : requirements);
}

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
export function nativeTvRequestKey(tmdbId: number, seasonNumbers: number[], specialEpisodeKeys: string[] = []): string {
  const seasons = json([...seasonNumbers].sort((a, b) => a - b));
  // Keep the native-seasons prefix used to schedule metadata refresh for native requests.
  return `native-seasons:${tmdbId}:${seasons}${specialEpisodeKeys.length ? `:${json([...specialEpisodeKeys].sort())}` : ""}`;
}

export type TvSelection = {
  userId: number; entry: TvCatalogEntry; policy: TvPolicy; episodeKeys: string[];
} & ({ origin: TvRequestOrigin; requestKey?: never } | { requestKey: string; origin?: never });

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

export class TvRepo extends VideoRepo<"tv", TvStage> {
  constructor(db: Database, beforeWrite: () => void) {
    super(db, beforeWrite, "tv", "TV", tvStages);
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
      const previous = typedGet(this.db, dbSql.selectFrom("tv_entries").select("metadata_json").where("catalog_key", "=", catalog.key));
      if (previous) {
        const artwork = JSON.parse(previous.metadata_json);
        metadata.posterUrl ??= tvPosterUrlSchema.parse(artwork.posterUrl);
        if (metadata.tmdbId === artwork.tmdbId)
          metadata.backdropUrl ??= backdropUrlSchema.parse(artwork.backdropUrl);
      }
      const row = typedGet(this.db, dbSql.insertInto("tv_entries").values({
        catalog_key: catalog.key, metadata_json: json(metadata), updated_at: now,
      })
        .onConflict(oc => oc.column("catalog_key").doUpdateSet(eb => ({
          metadata_json: eb.ref("excluded.metadata_json"),
          updated_at: eb.ref("excluded.updated_at"),
        }))).returning("id"))!;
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
        const episode = typedGet(this.db, dbSql.insertInto("tv_episodes").values({
          episode_key: ep.key,
          metadata_json: json({ key: ep.key, title: ep.title, airDate: ep.airDate, runtimeMinutes: ep.runtimeMinutes, identity,
            ...(ep.correspondences !== undefined ? { correspondences: ep.correspondences } : {}) }),
          updated_at: now,
        })
          .onConflict(oc => oc.column("episode_key").doUpdateSet(eb => ({
            metadata_json: sql<string>`CASE
              WHEN json_type(excluded.metadata_json,'$.correspondences') IS NULL AND json_type(tv_episodes.metadata_json,'$.correspondences')='array'
              THEN json_set(excluded.metadata_json,'$.correspondences',json_extract(tv_episodes.metadata_json,'$.correspondences'))
              ELSE excluded.metadata_json END`,
            updated_at: eb.ref("excluded.updated_at"),
          }))).returning("id"))!;
        typedRun(this.db, dbSql.insertInto("tv_entry_episodes").orIgnore().values({
          entry_id: row.id, episode_id: episode.id,
        }));
        const ref = keyRef(ep.key, identity.source);
        this.storeRefs("episode", episode.id, [...(ref ? [ref] : []), ...ep.refs]);
        // Replace this entry's provider maps, never its episode identity or other memberships.
        typedRun(this.db, dbSql.deleteFrom("tv_episode_numbering").where("entry_id", "=", row.id).where("episode_id", "=", episode.id));
        for (const n of ep.numbering)
          typedRun(this.db, dbSql.insertInto("tv_episode_numbering").values({
            entry_id: row.id, episode_id: episode.id, scheme: n.scheme, season: n.season,
            episode: n.episode, absolute: n.absolute, source: n.source ?? source,
          }));
      }
      typedRun(this.db, dbSql.deleteFrom("tv_entry_relations").where("entry_id", "=", row.id));
      for (const rel of relations)
        typedRun(this.db, dbSql.insertInto("tv_entry_relations").orIgnore().values({
          entry_id: row.id, related_key: rel.key, title: rel.title, relation: rel.relation,
          source: rel.source,
        }));
      return this.entry(row.id)!;
    });
  }

  private storeRefs(kind: "entry" | "episode", id: number, refs: TvExternalRef[]): void {
    for (const ref of refs) {
      const values = { provider: ref.provider, instance: ref.instance ?? "", external_id: ref.id, source: ref.source };
      if (kind === "entry") {
        typedRun(this.db, dbSql.insertInto("tv_entry_refs").values({ entry_id: id, ...values })
          .onConflict(oc => oc.columns(["entry_id", "provider", "instance", "external_id"]).doUpdateSet({ source: ref.source })));
      } else {
        typedRun(this.db, dbSql.insertInto("tv_episode_refs").values({ episode_id: id, ...values })
          .onConflict(oc => oc.columns(["episode_id", "provider", "instance", "external_id"]).doUpdateSet({ source: ref.source })));
      }
    }
  }

  private refs(kind: "entry" | "episode", id: number): TvExternalRef[] {
    const fields = ["provider", "external_id as id", sql<string | null>`nullif(instance,'')`.as("instance"), "source"] as const;
    return kind === "entry"
      ? typedAll(this.db, dbSql.selectFrom("tv_entry_refs").where("entry_id", "=", id).select(fields)
          .$narrowType<Pick<TvExternalRef, "provider">>().orderBy("provider").orderBy("instance").orderBy("external_id"))
      : typedAll(this.db, dbSql.selectFrom("tv_episode_refs").where("episode_id", "=", id).select(fields)
          .$narrowType<Pick<TvExternalRef, "provider">>().orderBy("provider").orderBy("instance").orderBy("external_id"));
  }

  entry(id: number): TvEntry | null {
    const row = typedGet(this.db, dbSql.selectFrom("tv_entries").select("metadata_json").where("id", "=", id));
    if (!row) return null;
    const metadata = JSON.parse(row.metadata_json);
    return {
      ...metadata, posterUrl: tvPosterUrlSchema.parse(metadata.posterUrl), backdropUrl: backdropUrlSchema.parse(metadata.backdropUrl),
      id, refs: this.refs("entry", id), episodes: this.episodes(id),
      relations: typedAll(this.db, dbSql.selectFrom("tv_entry_relations")
        .select(["related_key as key", "title", "relation", "source"]).where("entry_id", "=", id)
        .orderBy("related_key").orderBy("relation").orderBy("source")),
    } as TvEntry;
  }

  entryByKey(key: string): TvEntry | null {
    const row = typedGet(this.db, dbSql.selectFrom("tv_entries").select("id").where("catalog_key", "=", key));
    return row ? this.entry(row.id) : null;
  }

  availableCatalog(query: string, limit: number, binding?: FamilyIdentity<"tv">) {
    return (typedAll(this.db, sql<{ id: number; catalog_key: string; metadata_json: string; availableEpisodes: number }>`SELECT e.id,e.catalog_key,e.metadata_json,COUNT(DISTINCT a.episode_id) AS availableEpisodes
      FROM tv_entries e JOIN ${availableEpisodes(this.db, binding)} a ON a.entry_id=e.id
      WHERE instr(lower(json_extract(e.metadata_json,'$.title')),lower(${query})) > 0
        OR EXISTS(SELECT 1 FROM json_each(e.metadata_json,'$.aliases') alias WHERE instr(lower(alias.value),lower(${query})) > 0)
      GROUP BY e.id ORDER BY e.id DESC LIMIT ${limit}`))
      .map(row => {
        const metadata = tvCatalogEntrySchema.pick({ title: true, year: true, tmdbId: true, posterUrl: true, backdropUrl: true }).parse(JSON.parse(row.metadata_json));
        return { ...metadata, entryId: row.id, key: row.catalog_key, availableEpisodes: row.availableEpisodes };
      });
  }
  availableEpisodeCount(entryId: number): number {
    return typedGet(this.db, sql<{n:number}>`SELECT COUNT(DISTINCT a.episode_id) AS n
      FROM ${availableEpisodes(this.db)} a WHERE a.entry_id=${entryId}`)!.n;
  }
  publishedEpisodeIds(entryId: number, binding?: FamilyIdentity<"tv">): number[] {
    return typedAll(this.db, sql<{ id: number }>`SELECT DISTINCT a.episode_id AS id
      FROM ${availableEpisodes(this.db, binding)} a WHERE a.entry_id=${entryId}`).map(row => row.id);
  }

  publishedEpisodeKeys(keys: Iterable<string>, binding?: FamilyIdentity<"tv">): Set<string> {
    return new Set(typedAll(this.db, sql<{ key: string }>`SELECT e.episode_key AS key
      FROM json_each(${JSON.stringify([...keys])}) keys JOIN tv_episodes e ON e.episode_key=keys.value
      WHERE EXISTS (SELECT 1 FROM ${availableEpisodes(this.db, binding)} a WHERE a.episode_id=e.id)`).map(row => row.key));
  }

  requestedEpisodeKeys(keys: Iterable<string>, excludingRequestId?: number): Set<string> {
    const history = requestReads;
    return new Set(typedAll(this.db, sql<{ key: string }>`SELECT e.episode_key AS key
      FROM json_each(${JSON.stringify([...keys])}) keys JOIN tv_episodes e ON e.episode_key=keys.value
      WHERE EXISTS (SELECT 1 FROM ${sql.raw(history.wanted)} m JOIN ${sql.raw(history.tv)} r ON r.id=m.request_id
        LEFT JOIN retention_resources p ON p.namespace='tv-target' AND p.resource_id=CAST(r.target_id AS TEXT)
        WHERE m.episode_id=e.id AND r.id IS NOT ${excludingRequestId ?? null} AND r.withdrawn_at IS NULL AND p.desired_presence IS NOT 'evicted')`).map(row => row.key));
  }

  showRequests(entryId: number, userId: number): TvRequest[] {
    return typedAll(this.db, sql<TvRequest>`SELECT r.* FROM ${sql.raw(requestReads.tv)} r
      JOIN ${sql.raw(publicationSql().tvPolicies)} t ON t.id=r.target_id WHERE t.entry_id=${entryId} AND r.user_id=${userId}
      ORDER BY r.id DESC`);
  }

  visibleShowId(tmdbId: number, userId: number, binding?: FamilyIdentity<"tv">): number | null {
    const history = requestReads;
    const publications = publicationSql();
    const rows = typedAll(this.db, sql<{ id: number }>`SELECT e.id FROM tv_entries e
      WHERE json_extract(e.metadata_json,'$.tmdbId')=${tmdbId} AND EXISTS (
        SELECT 1 FROM ${sql.raw(publications.tvPolicies)} t WHERE t.entry_id=e.id AND (
          EXISTS (SELECT 1 FROM ${availableEpisodes(this.db, binding)} a WHERE a.target_id=t.id)
          OR EXISTS (SELECT 1 FROM ${sql.raw(history.tv)} r WHERE r.target_id=t.id AND r.user_id=${userId})))
      LIMIT 2`);
    return rows.length === 1 ? rows[0]!.id : null;
  }

  showAcquisitions(entryId: number): TvAcquisition[] {
    return typedAll(this.db, sql<TvAcquisition>`SELECT a.* FROM ${sql.raw(publicationSql().tvPolicies)} t
      JOIN ${sql.raw(videoHistory(this.db,"tv").attempts)} a ON a.target_id=t.id WHERE t.entry_id=${entryId} ORDER BY a.id DESC`);
  }
  showDownloadingAcquisitions(entryId: number) {
    return typedAll(this.db, sql<{ id: number }>`SELECT a.id FROM ${sql.raw(publicationSql().tvPolicies)} t
      JOIN ${sql.raw(videoHistory(this.db,"tv").attempts)} a ON a.target_id=t.id WHERE t.entry_id=${entryId} AND a.finished_at IS NULL
      AND ((SELECT stage FROM tv_events e WHERE e.target_id=t.id AND e.acquisition_id=a.id ORDER BY e.id DESC LIMIT 1)='downloading'
        OR EXISTS (SELECT 1 FROM lifecycle_engine_events e WHERE e.acquisition_id='tv:'||a.id))`);
  }

  showProgressEvents(entryId: number): TvEvent[] {
    return typedAll(this.db, sql<TvEvent>`SELECT e.id,e.acquisition_id AS acquisitionId,e.stage,
      '' AS message,e.created_at AS createdAt FROM ${sql.raw(publicationSql().tvPolicies)} t JOIN tv_events e ON e.target_id=t.id
      WHERE t.entry_id=${entryId} ORDER BY e.id`);
  }

  publishingEpisodeIds(acquisitionIds: number[]) {
    return typedAll(this.db, sql<{ acquisitionId: number; episodeId: number }>`SELECT h.acquisition_id AS acquisitionId, f.episode_id AS episodeId
      FROM json_each(${JSON.stringify(acquisitionIds)}) ids JOIN ${sql.raw(versionHistory("tv"))} h ON h.acquisition_id=ids.value
      JOIN ${sql.raw(videoMembers(this.db,"tv"))} f ON f.version_id=h.version_id`);
  }
  entries(): TvEntry[] {
    return (typedAll(this.db, dbSql.selectFrom("tv_entries").select("id").orderBy("id"))).map((r) => this.entry(r.id)!);
  }

  missingArtwork(afterId: number, limit = 3) {
    return (typedAll(this.db, dbSql.selectFrom("tv_entries").select(["id", "metadata_json"])
      .where(sql<boolean>`json_extract(metadata_json,'$.posterUrl') IS NULL`)
      .orderBy(sql`CASE WHEN id > ${afterId} THEN 0 ELSE 1 END`).orderBy("id").limit(limit)))
      .map(row => ({ ...tvCatalogEntrySchema.pick({ key: true, tvdbId: true, tmdbId: true, posterUrl: true }).parse(JSON.parse(row.metadata_json)),
        id: row.id, refs: this.refs("entry", row.id) }));
  }

  updateArtwork(expected: ReturnType<TvRepo["missingArtwork"]>[number], posterUrl: string): boolean {
    const poster = tvPosterUrlSchema.parse(posterUrl);
    if (!poster) return false;
    return this.transaction(() => {
      const row = typedGet(this.db, dbSql.selectFrom("tv_entries").select("metadata_json").where("id", "=", expected.id));
      if (!row) return false;
      const metadata = JSON.parse(row.metadata_json);
      if (metadata.key !== expected.key || metadata.tvdbId !== expected.tvdbId || metadata.tmdbId !== expected.tmdbId ||
          tvPosterUrlSchema.parse(metadata.posterUrl) !== null || json(this.refs("entry", expected.id)) !== json(expected.refs)) return false;
      return Number(typedRun(this.db, dbSql.updateTable("tv_entries").set({
          metadata_json: sql<string>`json_set(metadata_json,'$.posterUrl',${poster})`, updated_at: new Date().toISOString(),
        }).where("id", "=", expected.id)).changes) === 1;
    });
  }

  episode(id: number, entryId?: number): TvEpisode | null {
    const row = typedGet(this.db, dbSql.selectFrom("tv_episodes").select("metadata_json").where("id", "=", id));
    if (!row) return null;
    if (entryId !== undefined && !typedGet(this.db, dbSql.selectFrom("tv_entry_episodes").select("episode_id")
      .where("entry_id", "=", entryId).where("episode_id", "=", id))) return null;
    return {
      ...JSON.parse(row.metadata_json), id, refs: this.refs("episode", id),
      numbering: typedAll(this.db, dbSql.selectFrom("tv_episode_numbering")
        .select(["entry_id as entryId", "scheme", "season", "episode", "absolute", "source"])
        .where("episode_id", "=", id)
        .$if(entryId !== undefined, q => q.where("entry_id", "=", entryId!))
        .orderBy("entry_id").orderBy("scheme")),
    } as TvEpisode;
  }

  episodes(entryId: number): TvEpisode[] {
    const rows = typedAll(this.db, dbSql.selectFrom("tv_entry_episodes as members")
      .innerJoin("tv_episodes as e", "e.id", "members.episode_id").select(["e.id", "e.metadata_json"])
      .where("members.entry_id", "=", entryId).orderBy("e.id"));
    if (!rows.length) return [];
    const refs = new Map<number, TvExternalRef[]>();
    for (const { episodeId, ...ref } of typedAll(this.db, dbSql.selectFrom("tv_entry_episodes as members")
      .innerJoin("tv_episode_refs as r", "r.episode_id", "members.episode_id")
      .select(["r.episode_id as episodeId", "r.provider", "r.external_id as id", sql<string | null>`nullif(r.instance,'')`.as("instance"), "r.source"])
      .$narrowType<Pick<TvExternalRef, "provider">>()
      .where("members.entry_id", "=", entryId)
      .orderBy("r.episode_id").orderBy("r.provider").orderBy("r.instance").orderBy("r.external_id"))) {
      const group = refs.get(episodeId) ?? [];
      group.push(ref);
      refs.set(episodeId, group);
    }
    const numbering = new Map<number, TvEpisode["numbering"]>();
    for (const { episodeId, ...number } of typedAll(this.db, dbSql.selectFrom("tv_episode_numbering")
      .select(["episode_id as episodeId", "entry_id as entryId", "scheme", "season", "episode", "absolute", "source"])
      .where("entry_id", "=", entryId).orderBy("episode_id").orderBy("scheme"))) {
      const group = numbering.get(episodeId) ?? [];
      group.push(number);
      numbering.set(episodeId, group);
    }
    return rows.map(({ id, metadata_json }) => ({ ...JSON.parse(metadata_json), id,
      refs: refs.get(id) ?? [], numbering: numbering.get(id) ?? [] }));
  }

  target(id: number): TvTarget | null {
    return typedGet(this.db, sql<TvTarget>`SELECT * FROM ${sql.raw(publicationSql().tv)} WHERE id=${id}`);
  }

  targets(): TvTarget[] {
    return typedAll(this.db, sql<TvTarget>`SELECT * FROM ${sql.raw(publicationSql().tv)} ORDER BY id`);
  }

  hasTargets(): boolean {
    return Boolean(typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(publicationSql().tvPolicies)} LIMIT 1`));
  }

  activeRequestCount(targetId: number): number {
    return (typedGet(this.db, sql<{ n: number }>`SELECT COUNT(DISTINCT user_id) AS n FROM ${sql.raw(requestReads.tv)} WHERE target_id=${targetId} AND withdrawn_at IS NULL`)!).n;
  }

  requestDownloadObservations(acquisitionIds: number[]) {
    return this.downloadBindings(acquisitionIds).filter((row): row is typeof row & { observation: string } => row.observation !== null);
  }

  downloadBindings(acquisitionIds: number[]) {
    return typedAll(this.db, sql<{ acquisitionId: number; torrentId: number; observation: string | null;
      client_id: string; native_id: string; location_json: string }>`SELECT d.acquisition_id AS acquisitionId,t.registration_id AS torrentId,t.observation_json AS observation,
        t.client_id,t.native_id,t.location_json
      FROM json_each(${JSON.stringify(acquisitionIds)}) ids JOIN ${sql.raw(sharedVideoTransfers("tv"))} d ON d.acquisition_id=ids.value
      JOIN lifecycle_transfers t ON t.registration_id=d.torrent_id
      WHERE t.ownership_tag='Podible TV'
      AND NOT EXISTS (SELECT 1 FROM tv_acquisition_rejections r
        WHERE r.acquisition_id=d.acquisition_id AND r.torrent_id=t.registration_id)`);
  }

  request(userId: number, catalog: TvCatalogEntry, policy: TvPolicy, episodeKeys: string[]): TvRequestResult {
    return this.transaction(() => {
      const entry = this.upsertEntry(catalog);
      return this.requestEpisodes(userId, entry.id, policy, this.resolveKeys(entry, episodeKeys));
    });
  }

  requestNativeSelection(userId: number, catalog: TvCatalogEntry, policy: TvPolicy,
    seasonNumbers: number[], specialEpisodeKeys: string[], episodeKeys: string[]): TvRequestResult {
    const tmdbId = z.number().int().positive().safe().parse(catalog.tmdbId);
    return this.recordSelection({ userId, entry: catalog, policy, episodeKeys,
      requestKey: nativeTvRequestKey(tmdbId, seasonNumbers, specialEpisodeKeys) });
  }

  recordSelection(input: TvSelection): TvRequestResult {
    return this.transaction(() => {
      const entry = this.upsertEntry(input.entry);
      return this.requestEpisodes(input.userId, entry.id, input.policy, this.resolveKeys(entry, input.episodeKeys),
        input.origin, input.requestKey);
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
    const policyJson = tvPolicyJson(policy);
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
        if (request.user_id !== userId || target.entry_id !== entryId || tvPolicyJson(JSON.parse(target.policy_json)) !== policyJson)
          throw new Error("Seerr origin conflicts with its original principal, entry or policy");
        demand.extendTv(request.id, selected);
        typedRun(this.db, dbSql.updateTable("tv_request_origins").set({ source_json: json(origin.source) })
          .where("instance", "=", origin.instance).where("external_request_id", "=", origin.externalRequestId)
          .where("entry_id", "=", entryId));
        return { requestId: request.id, targetId: target.id, entryId, episodeIds: this.requestedEpisodeIds(request.id) };
      }
      const now = new Date().toISOString();
      const target = publicationScope(this.db, "tv", entryId, createHash("sha256").update(policyJson).digest("hex"), policyJson, now, userId);
      const requestKey = origin ? json(["seerr", origin.instance, origin.externalRequestId]) : nativeRequestKey ?? "direct";
      const requestId = demand.request({ family: "tv", userId, scopeId: target.id, requestKey,
        source: origin ? "seerr" : "direct", episodeIds: selected, at: now });
      if (origin)
        typedRun(this.db, dbSql.insertInto("tv_request_origins").values({
          instance: origin.instance, external_request_id: origin.externalRequestId, entry_id: entryId,
          request_id: requestId, source_json: json(origin.source), created_at: now,
        }));
      this.event(target.id, null, `tv-request:${requestId}`, "requested", "TV episodes requested");
      return { requestId, targetId: target.id, entryId, episodeIds: this.requestedEpisodeIds(requestId) };
    });
  }

  origins(instance?: string, externalRequestId?: number) {
    return (typedAll(this.db, dbSql.selectFrom("tv_request_origins")
      .select(["instance", "external_request_id as externalRequestId", "entry_id as entryId",
        "request_id as requestId", "source_json", "created_at as createdAt"])
      .$if(instance != null, q => q.where("instance", "=", instance!))
      .$if(externalRequestId != null, q => q.where("external_request_id", "=", externalRequestId!))
      .orderBy("instance").orderBy("external_request_id").orderBy("entry_id"))).map(({ source_json, ...row }) => ({ ...row, source: JSON.parse(source_json) as unknown }));
  }

  origin(instance: string, externalRequestId: number, entryId?: number) {
    const origins = this.origins(instance, externalRequestId).filter((o) => entryId === undefined || o.entryId === entryId);
    if (origins.length > 1) throw new Error("Seerr origin spans multiple entries; specify entryId or use origins()");
    return origins[0] ?? null;
  }

  requestById(id: number): TvRequest | null {
    return typedGet(this.db, sql<TvRequest>`SELECT * FROM ${sql.raw(requestReads.tv)} WHERE id=${id}`);
  }

  // Renewal records a fresh request event for every member, even when two
  // lifetimes share a timestamp. A pre-journal claim has generation zero.
  claimGeneration({ targetId, requestId, episodeIds }: TvRequestResult) {
    return typedGet(this.db, dbSql.selectFrom("lifecycle_events").select("sequence")
      .where("item_id", "=", `tv:${targetId}:${episodeIds[0]}`).where("reference", "=", "tv:" + requestId)
      .where("event", "in", ["requested", "extended"]).orderBy("sequence", "desc").limit(1))?.sequence ?? 0;
  }

  requests(userId?: number): TvRequest[] {
    return typedAll(this.db, sql<TvRequest>`SELECT * FROM ${sql.raw(requestReads.tv)} WHERE (${userId ?? null} IS NULL OR user_id=${userId ?? null}) ORDER BY id DESC`);
  }

  episodeClaims(targetId: number, episodeIds: readonly number[]) {
    const history = requestReads;
    return typedAll(this.db, sql<RequestClaim>`SELECT DISTINCT ${sql.raw(claimColumns)} FROM ${sql.raw(history.tvClaims)} r JOIN ${sql.raw(history.episodes)} m ON m.request_id=r.id
      WHERE r.target_id=${targetId} AND m.episode_id IN (SELECT value FROM json_each(${JSON.stringify(episodeIds)}))
      ORDER BY r.id`);
  }

  requestCards(userId: number, binding?: FamilyIdentity<"tv">) {
    const history = requestReads;
    const claims = readTvClaims(this.db, { userId }, binding);
    return typedAll(this.db, sql<{
      entryId: number; requestId: number; key: string; title: string; year: number | null; posterUrl: string | null; tmdbId: number | null;
      evicted: 0 | 1; latestAcquisitionId: number | null;
      seasons: string;
    }>`SELECT t.entry_id AS entryId,r.id AS requestId,e.catalog_key AS key,
      json_extract(e.metadata_json,'$.title') AS title,json_extract(e.metadata_json,'$.year') AS year,
      json_extract(e.metadata_json,'$.posterUrl') AS posterUrl,json_extract(e.metadata_json,'$.tmdbId') AS tmdbId,
      COALESCE(p.desired_presence='evicted',0) OR COUNT(m.episode_id)=0 AS evicted,
      ${sql.raw(latestTvAcquisition())} AS latestAcquisitionId,
      json_group_array(DISTINCT n.season) AS seasons
      FROM ${sql.raw(history.tv)} r JOIN tv_target_keys t ON t.id=r.target_id JOIN tv_entries e ON e.id=t.entry_id
      LEFT JOIN ${sql.raw(history.wanted)} m ON m.request_id=r.id
      LEFT JOIN tv_episode_numbering n ON n.entry_id=t.entry_id AND n.episode_id=m.episode_id AND n.scheme='tvdb:aired'
      LEFT JOIN retention_resources p ON p.namespace='tv-target' AND p.resource_id=CAST(t.id AS TEXT)
      WHERE r.user_id=${userId} AND r.withdrawn_at IS NULL GROUP BY r.id ORDER BY r.id DESC`).map(card => {
      const items = claims.get(card.requestId) ?? [];
      return { ...card, items, requestedEpisodes: items.length, availableEpisodes: items.filter(i => i.version_id !== null).length };
    });
  }

  withdrawRequest(id: number) {
    return this.transaction(() => {
      return requests(this.db).withdraw("tv", id, new Date().toISOString());
    });
  }

  requestedEpisodeIds(requestId: number): number[] {
    return (typedAll(this.db, sql<{ episode_id: number }>`SELECT episode_id FROM ${sql.raw(requestReads.episodes)} WHERE request_id=${requestId} ORDER BY episode_id`)).map((r) => r.episode_id);
  }

  wantedEpisodeIds(requestId: number) {
    return typedAll(this.db, sql<{ episode_id: number }>`SELECT episode_id FROM ${sql.raw(requestReads.wanted)}
      WHERE request_id=${requestId} ORDER BY episode_id`).map(row => row.episode_id);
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

  allocate(targetId: number, requestId: number | null, ids: number[] | undefined) {
    return previewVideo(this.db,"tv",targetId,requestId,ids);
  }

  decision(id: number, value: unknown): void {
    this.transaction(() => recordVideoDecision(this.db, "tv", id, json(value), decisionEpisodes(value)));
  }

  version(id: number): TvVersion | null {
    const row = typedGet(this.db, sql<{
      id: number; entry_id: number; target_id: number; acquisition_id: number; facts_json: string;
    }>`SELECT v.id,v.entry_id,v.target_id,h.acquisition_id,v.facts_json
      FROM ${sql.raw(videoVersionKeys(this.db,"tv"))} v
      JOIN ${sql.raw(attributedVideoVersions(this.db,"tv"))} h ON v.id=h.version_id
      WHERE v.id=${id}`);
    if (!row) return null;
    const files = videoFiles(this.db,"tv",row.id);
    return { id: row.id, entryId: row.entry_id, targetId: row.target_id, acquisitionId: row.acquisition_id,
      facts: JSON.parse(row.facts_json) as unknown, files, episodeIds: ids(files.flatMap((f) => f.episodeIds)) };
  }

  activeEpisodes(targetId: number): TvActiveEpisode[] {
    return typedAll(this.db, sql<TvActiveEpisode>`SELECT episode_id,version_id FROM ${sql.raw(publicationSql().episodes)} WHERE target_id=${targetId} ORDER BY episode_id`);
  }

  publicationViewRows(targetId?: number, includeStaged = true) {
    type Row = {
      targetId: number; versionId: number; episodeId: number; fileId: string; relativePath: string; sizeBytes: number;
      title: string; year: number | null; tvdbId: number | null;
      staged: 0 | 1; selected: 0 | 1; displaced?: boolean; season: number | null; episode: number | null;
    };
    const members = videoMembership(this.db);
    checkSharedLinks(this.db,"tv",targetId,includeStaged);
    const episodes = publicationSql().episodes;
    const staged = sql`SELECT i.target_id, k.id AS version_id, i.episode_id FROM lifecycle_publications p
         JOIN lifecycle_tv_items i USING(item_id) JOIN tv_version_keys k ON k.version_id=p.version_id
         WHERE p.status='staged'`;
    // Find candidate files first, then read every episode in each file. Filtering
    // episode rows instead would hide partially selected multi-episode files.
    const rows = typedAll(this.db, sql<Row>`WITH staged AS (${staged}), wanted_files AS (
        SELECT a.target_id,m.version_id,m.file_id
        FROM ${sql.raw(episodes)} a
        JOIN ${sql.raw(members.tv)} m ON m.version_id=a.version_id AND m.episode_id=a.episode_id
        WHERE (${targetId ?? null} IS NULL OR a.target_id=${targetId ?? null})
        UNION
        SELECT p.target_id,vf.version_id,vf.file_id
        FROM staged p JOIN ${sql.raw(members.tv)} vf ON vf.version_id=p.version_id AND vf.episode_id=p.episode_id
        WHERE ${includeStaged ? 1 : 0}=1 AND (${targetId ?? null} IS NULL OR p.target_id=${targetId ?? null})
      )
      SELECT w.target_id AS targetId,w.version_id AS versionId,w.file_id AS fileId,vf.episode_id AS episodeId,
        vf.relative_path AS relativePath, vf.size_bytes AS sizeBytes,
        json_extract(e.metadata_json,'$.title') AS title,
        json_extract(e.metadata_json,'$.year') AS year,
        json_extract(e.metadata_json,'$.tvdbId') AS tvdbId,
        (p.version_id IS NOT NULL) AS staged,
        (a.version_id IS NOT NULL) AS selected,n.season,n.episode
      FROM wanted_files w
      JOIN ${sql.raw(members.files("tv"))} vf ON vf.version_id=w.version_id AND vf.file_id=w.file_id
      JOIN tv_entries e ON e.id=vf.entry_id
      LEFT JOIN staged p ON ${includeStaged ? 1 : 0}=1 AND p.target_id=w.target_id AND p.version_id=w.version_id AND p.episode_id=vf.episode_id
      LEFT JOIN ${sql.raw(episodes)} a ON a.target_id=w.target_id AND a.version_id=w.version_id AND a.episode_id=vf.episode_id
      LEFT JOIN tv_episode_numbering n ON n.entry_id=vf.entry_id AND n.episode_id=vf.episode_id AND n.scheme='tvdb:aired'
      ORDER BY w.target_id,w.version_id,vf.sequence,vf.episode_id`);
    if (rows.some(r => !r.staged && !r.selected)) {
      const displaced = displacedEpisodes(this.db,targetId);
      for (const row of rows) if (!row.staged && !row.selected) {
        row.displaced = displaced.get(projectionKey(row.targetId,row.versionId,row.relativePath))?.has(row.episodeId);
      }
    }
    return rows;
  }
}
