import { accepts, describe } from "@podible/engine/values/preference";
import { dbSql, typedGet, typedAll, typedRun, sql } from "@podible/database";
import type { FamilyIdentity } from "@podible/application/formats";
import { assertPublicationLinks, availableMovies, checkSharedLinks, movieAvailability, publicationSql } from "../db/lifecycle/publication-reads";
import { videoFiles, verifyRecordedVersion } from "../db/lifecycle/video-members";
import { claimColumns, requestReads } from "../db/lifecycle/request-reads";
import { requests } from "../db/lifecycle/demand";
import { publicationScope, promoteVideo, stagePublication, clearPublication } from "../db/lifecycle/publications";
import { attributedVideoVersions, recordMovieVersion, versionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { previewVideo, recordVideoDecision, videoAttempts } from "../db/lifecycle/video-attempts";
import type { VideoAttempt } from "@podible/application/video-attempt";
import { VideoRepo } from "../db/lifecycle/video-repo";
import type { ItemDemand, RequestClaim } from "@podible/engine/demand";
import { releaseOfferSchema } from "../media/release-offer";
import { claimManagedFile } from "../media/file-inventory";
import { keepRequestedItem } from "@podible/lifecycle/test-demands";
import type { Database } from "bun:sqlite";
import { createHash, randomUUID } from "node:crypto";
import type { ReleaseOffer } from "../media/offers";
import {
  catalogMovieSchema,
  movieCopies,
  movieStages,
  type CatalogMovie,
  type Movie,
  type MovieStage,
} from "./types";
import {
  videoFactsSchema,
  videoQualityPolicySchema,
  type VideoFacts,
  type VideoQualityPolicy,
} from "@podible/video/quality";
import { videoProfile, videoTerms } from "@podible/video/quality";
import { RetentionRepo } from "../media/retention-repo";
import { assertVersionContentAvailable } from "../media/version-content";
import { canReplaceConfirmedNuke } from "../media/release-health";
import { NotificationsRepo } from "../notifications/repo";

export type MovieTarget = {
  policy_key: string;
  id: number;
  movie_id: number;
  policy_json: string;
  active_version_id: number | null;
  revision: number;
};
export type MovieAvailability = Pick<MovieTarget, "id" | "movie_id" | "policy_json"> & { facts_json: string | null };
export type MovieAcquisition = VideoAttempt<"movie">;
export class MovieRepo extends VideoRepo<"movie", MovieStage> {
  constructor(db: Database, beforeWrite: () => void) {
    super(db, beforeWrite, "movie", "movie", "Podible Movies", movieStages);
  }
  upsertMovie(input: CatalogMovie): Movie {
    const metadata = catalogMovieSchema.parse(input);
    return this.transaction(() => {
      const row = typedGet(this.db, dbSql.insertInto("movies").values({
        tmdb_id: metadata.tmdbId, metadata_json: JSON.stringify(metadata),
        updated_at: new Date().toISOString(),
      })
        .onConflict(oc => oc.column("tmdb_id").doUpdateSet(eb => ({
          metadata_json: eb.ref("excluded.metadata_json"),
          updated_at: eb.ref("excluded.updated_at"),
        }))).returning("id"))!;
      return { id: row.id, ...metadata };
    });
  }
  movie(id: number): Movie | null {
    const row = typedGet(this.db, dbSql.selectFrom("movies").select(["id", "metadata_json"]).where("id", "=", id));
    return row
      ? {
          id: row.id,
          ...catalogMovieSchema.parse(JSON.parse(row.metadata_json)),
        }
      : null;
  }
  availableByTmdb(tmdbId: number, binding?: FamilyIdentity<"movie">) {
    const row = typedGet(this.db, sql<{ copies: string }>`SELECT t.copies FROM movies m
      JOIN ${availableMovies(this.db, binding)} t ON t.movie_id=m.id WHERE m.tmdb_id=${tmdbId}`);
    return row ? movieCopies.parse(JSON.parse(row.copies)) : [];
  }
  availableCatalog(query: string, limit: number, binding?: FamilyIdentity<"movie">) {
    return (typedAll(this.db, sql<{ metadata_json: string; copies: string }>`SELECT m.metadata_json,t.copies FROM movies m
      JOIN ${availableMovies(this.db, binding)} t ON t.movie_id=m.id
      WHERE (instr(lower(json_extract(m.metadata_json,'$.title')),lower(${query})) > 0
        OR instr(lower(json_extract(m.metadata_json,'$.originalTitle')),lower(${query})) > 0)
      ORDER BY m.id DESC LIMIT ${limit}`))
      .map(row => ({ ...catalogMovieSchema.parse(JSON.parse(row.metadata_json)), availableCopies: movieCopies.parse(JSON.parse(row.copies)) }));
  }
  movieByTmdb(tmdbId: number): Movie | null {
    const row = typedGet(this.db, dbSql.selectFrom("movies").select("id").where("tmdb_id", "=", tmdbId));
    return row ? this.movie(row.id) : null;
  }
  availabilityForRequests(ids: number[], binding: FamilyIdentity<"movie">) {
    const rows = typedAll(this.db, sql<MovieAvailability>`SELECT id,movie_id,policy_json,facts_json
      FROM ${movieAvailability(this.db, binding)}
      WHERE id IN (SELECT target_id FROM ${sql.raw(requestReads.movie)}
        WHERE id IN (SELECT value FROM json_each(${JSON.stringify(ids)})))`);
    return new Map(rows.map(row => [row.id, row]));
  }
  target(id: number, read: "availability"): MovieAvailability | null;
  target(id: number): MovieTarget | null;
  target(id: number, read?: "availability") {
    if (read) return typedGet(this.db, sql<MovieAvailability>`
      SELECT id,movie_id,policy_json,facts_json FROM ${movieAvailability(this.db)} WHERE id=${id}`);
    return typedGet(this.db, sql<MovieTarget>`SELECT * FROM ${sql.raw(publicationSql().movies)} WHERE id=${id}`);
  }
  targets(options?: { forPublication: true }): MovieTarget[] {
    const reads = publicationSql();
    if (options?.forPublication) checkSharedLinks(this.db,"movie");
    return typedAll(this.db, sql<MovieTarget>`SELECT * FROM ${sql.raw(reads.movies)} ORDER BY id`);
  }
  hasTargets(): boolean {
    return Boolean(typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(publicationSql().moviePolicies)} LIMIT 1`));
  }
  publishedVersionsForMovie(movieId: number): { id: number; facts: VideoFacts }[] {
    return (typedAll(this.db, sql<{ id: number; facts_json: string }>`SELECT DISTINCT active_version_id AS id,facts_json
      FROM ${movieAvailability(this.db)} WHERE movie_id=${movieId} AND active_version_id IS NOT NULL
      ORDER BY active_version_id`))
      .map(row => ({ id: row.id, facts: videoFactsSchema.parse(JSON.parse(row.facts_json)) }));
  }
  request(userId: number, movie: CatalogMovie, rawPolicy: VideoQualityPolicy,
    origin?: {instance:string; externalRequestId:number}) {
    const policy = videoQualityPolicySchema.parse(rawPolicy);
    const policyJson = JSON.stringify(policy);
    const key = createHash("sha256").update(policyJson).digest("hex");
    return this.transaction(() => {
      const stored = this.upsertMovie(movie);
      const target = publicationScope(this.db, "movie", stored.id, key, policyJson, new Date().toISOString(), userId);
      const requestId = requests(this.db).request({ family: "movies", userId,
        scopeId: target.id, source: origin ? "seerr" : "direct", at: new Date().toISOString(),
        requestKey: origin ? JSON.stringify(["seerr",origin.instance,origin.externalRequestId]) : "direct" });
      keepRequestedItem(this.db, "movie", target.id);
      this.event(
        target.id,
        null,
        `request:${requestId}`,
        "requested",
        "Movie requested",
      );
      const retention = new RetentionRepo(this.db, this.beforeWrite);
      const resource = { namespace: "movie-target", id: String(target.id) };
      const intent = retention.get(resource);
      if (!intent || intent.desiredPresence !== "present")
        retention.request(resource, { expectedRevision: intent?.revision ?? 0, reason: "Explicit movie request" });
      return { requestId, targetId: target.id, movieId: stored.id };
    });
  }
  requests(userId: number) {
    return typedAll(this.db, sql<{ id: number; targetId: number; createdAt: string }>`SELECT id,target_id AS targetId,created_at AS createdAt FROM ${sql.raw(requestReads.movie)} WHERE user_id=${userId} ORDER BY id DESC`);
  }
  requestsForMovie(userId: number, tmdbId: number): { id: number }[] {
    return typedAll(this.db, sql<{ id: number }>`SELECT r.id FROM movies m
      JOIN ${sql.raw(publicationSql().moviePolicies)} t ON t.movie_id=m.id JOIN ${sql.raw(requestReads.movie)} r ON r.target_id=t.id
      WHERE m.tmdb_id=${tmdbId} AND r.user_id=${userId} ORDER BY r.id DESC`);
  }
  canAccessTarget(userId: number, targetId: number): boolean {
    return Boolean(
      typedGet(this.db, sql`SELECT 1 FROM ${sql.raw(requestReads.movie)} WHERE user_id=${userId} AND target_id=${targetId}`),
    );
  }
  requestById(id: number) {
    return typedGet(this.db, sql<{
      id: number;
      user_id: number;
      target_id: number;
      withdrawn_at: string | null;
      created_at: string;
    }>`SELECT id,user_id,target_id,withdrawn_at,created_at FROM ${sql.raw(requestReads.movie)} WHERE id=${id}`);
  }
  demand(target: { id: number; movie_id: number }): ItemDemand {
    const claims = typedAll(this.db, sql<RequestClaim>`SELECT ${sql.raw(claimColumns)} FROM ${sql.raw(requestReads.movieClaims)} r
      WHERE r.target_id=${target.id} ORDER BY r.id`);
    const evicted = !!typedGet(this.db, dbSql.selectFrom("retention_resources").select("resource_id")
      .where("namespace", "=", "movie-target").where("resource_id", "=", String(target.id)).where("desired_presence", "=", "evicted"));
    return { item: { media: "movie", id: target.id }, claims, evicted };
  }

  activeRequestCount(targetId: number): number {
    return (
      typedGet(this.db, sql<{ n: number }>`SELECT COUNT(DISTINCT user_id) AS n FROM ${sql.raw(requestReads.movie)} WHERE target_id=${targetId} AND withdrawn_at IS NULL`)!
    ).n;
  }
  withdrawRequest(id: number) {
    return this.transaction(() => {
      return requests(this.db).withdraw("movies", id, new Date().toISOString());
    });
  }
  saveReleaseSearch(
    userId: number,
    targetId: number,
    offers: ReleaseOffer[],
  ): string {
    return this.transaction(() => {
      const now = new Date();
      typedRun(this.db, dbSql.deleteFrom("movie_release_searches").where("expires_at", "<", now.toISOString()));
      const id = randomUUID();
      typedRun(this.db, dbSql.insertInto("movie_release_searches").values({
        id, user_id: userId, target_id: targetId, offers_json: JSON.stringify(offers),
        expires_at: new Date(now.getTime() + 30 * 60_000).toISOString(),
      }));
      return id;
    });
  }
  searchedOffer(
    userId: number,
    targetId: number,
    searchId: string,
    index: number,
  ): ReleaseOffer | null {
    const search = typedGet(this.db, dbSql.selectFrom("movie_release_searches").select("offers_json")
      .where("id", "=", searchId).where("user_id", "=", userId).where("target_id", "=", targetId)
      .where("expires_at", ">", new Date().toISOString()));
    if (!search) return null;
    const offers: unknown = JSON.parse(search.offers_json);
    if (!Array.isArray(offers)) return null;
    return releaseOfferSchema.safeParse(offers[index]).data ?? null;
  }
  abortPublication(targetId: number, versionId: number): void {
    this.transaction(() => {
      if (this.target(targetId)?.active_version_id === versionId)
        throw new Error("Cannot abort an active version");
      clearPublication(this.db, "movie", targetId, versionId);
    });
  }
  importedVersion(acquisitionId: number) {
    return typedGet(this.db, sql<{ version_id: number }>`SELECT version_id FROM ${sql.raw(versionHistory("movie"))} WHERE acquisition_id=${acquisitionId}`)?.version_id ?? null;
  }
  latestAcquisition(targetId: number): MovieAcquisition | null {
    return videoAttempts(this.db,"movie",{targetId,latest:true})[0] ?? null;
  }

  currentAcquisition(targetId: number) {
    return previewVideo(this.db,"movie",targetId,null).joined[0];
  }
  latestTransferStage(targetId: number, acquisitionId: number): MovieStage | undefined {
    return typedGet(this.db, dbSql.selectFrom("movie_events").select("stage").$narrowType<{ stage: MovieStage }>()
      .where("target_id", "=", targetId).where("acquisition_id", "=", acquisitionId)
      .orderBy("id", "desc").limit(1))?.stage;
  }
  decision(id: number, value: unknown): void {
    this.transaction(() => recordVideoDecision(this.db, "movie", id, JSON.stringify(value)));
  }
  version(id: number): {
    id: number;
    facts: VideoFacts;
    files: {
      id: string;
      relativePath: string;
      sizeBytes: number;
      probe: unknown;
    }[];
  } | null {
    const row = typedGet(this.db, sql<{ id: number; facts_json: string }>`SELECT v.id,v.facts_json FROM ${sql.raw(videoVersionKeys(this.db,"movie"))} v
        JOIN ${sql.raw(attributedVideoVersions(this.db,"movie"))} h ON h.version_id=v.id WHERE v.id=${id}`);
    if (!row) return null;
    return {
      id: row.id,
      facts: videoFactsSchema.parse(JSON.parse(row.facts_json)),
      files: videoFiles(this.db,"movie",id),
    };
  }
  recordVersion(
    acquisitionId: number,
    rawFacts: VideoFacts,
    files: {
      id: string;
      relativePath: string;
      sizeBytes: number;
      probe: unknown;
    }[],
  ): number {
    const facts = videoFactsSchema.parse(rawFacts);
    if (!files.length) throw new Error("A movie version needs content files");
    return this.transaction(() => {
      const acquisition = this.acquisition(acquisitionId);
      const target = acquisition && this.target(acquisition.target_id);
      if (!target) throw new Error("Unknown acquisition");
      const prior = this.importedVersion(acquisitionId);
      if (prior !== null) return verifyRecordedVersion(this.db,"movie",this.version(prior),facts,files);
      const now = new Date().toISOString();
      for (const file of files) claimManagedFile(this.db, file, now);
      return recordMovieVersion(this.db, target, acquisitionId, JSON.stringify(facts), now, files);
    });
  }
  private versionMovieId(versionId: number) {
    return typedGet(this.db, sql<{ movie_id: number }>`SELECT v.movie_id FROM ${sql.raw(videoVersionKeys(this.db,"movie"))} v
        JOIN ${sql.raw(attributedVideoVersions(this.db,"movie"))} h ON h.version_id=v.id WHERE v.id=${versionId}`)?.movie_id;
  }
  private publicationQuality(target:NonNullable<ReturnType<MovieRepo["target"]>>, versionId:number) {
    const policy = videoQualityPolicySchema.parse(JSON.parse(target.policy_json));
    const version = this.version(versionId)!;
    if (describe(videoProfile(policy), videoTerms(version.facts)).eligibility !== "eligible")
      throw new Error("Version does not satisfy quality policy");
    const repair = canReplaceConfirmedNuke(this.db, target.id, versionId);
    const active = target.active_version_id;
    return !active || active===versionId || repair || accepts(videoProfile(policy), videoTerms(this.version(active)!.facts), videoTerms(version.facts));
  }

  selectVersion(
    targetId: number,
    versionId: number,
    expectedRevision: number,
    options: { plexVerified?: true; verified:readonly string[] },
  ): void {
    this.transaction(() => {
      assertPublicationLinks(this.db,"movie",targetId);
      assertVersionContentAvailable(this.db, "movie", versionId);
      const target = this.target(targetId);
      if (!target || this.versionMovieId(versionId) !== target.movie_id)
        throw new Error("Version belongs to another movie");
      if (target.active_version_id === versionId) return;
      const first = promoteVideo(this.db,"movie",targetId,versionId,expectedRevision,
        ["movie:"+targetId],options.verified,this.publicationQuality(target,versionId));
      if (options.plexVerified && first.size)
        new NotificationsRepo(this.db, this.beforeWrite).moviePublished(targetId, expectedRevision + 1);
    });
  }
  stagePublication(targetId: number, versionId: number, publisherId?: number): void {
    this.transaction(() => {
      assertPublicationLinks(this.db,"movie",targetId);
      assertVersionContentAvailable(this.db, "movie", versionId);
      const target = this.target(targetId);
      const version = this.version(versionId);
      if (!target || !version || this.versionMovieId(versionId) !== target.movie_id)
        throw new Error("Invalid movie publication identity");
      if (!this.publicationQuality(target,versionId)) throw new Error("Replacement is not an upgrade");
      stagePublication(this.db, "movie", targetId, versionId, target.revision, undefined, publisherId);
    });
  }
  clearPublication(targetId: number, versionId: number): void {
    this.transaction(() => {
      if (this.target(targetId)?.active_version_id !== versionId)
        throw new Error("Cannot retire an unpromoted publication");
      clearPublication(this.db, "movie", targetId, versionId);
    });
  }
}
