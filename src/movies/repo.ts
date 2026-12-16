import { assertPublicationLinks, checkSharedLinks, publicationReads, publishedItems } from "../db/lifecycle/publication-reads";
import { videoMembers, videoFiles, verifyRecordedVersion } from "../db/lifecycle/video-members";
import { claimColumns, requestReads } from "../db/lifecycle/request-reads";
import { canInterruptDownload, canPauseWithdrawnVideo, videoTransferSource, withdrawalCandidates } from "../db/lifecycle/transfer-links";
import { torrentReads } from "../db/lifecycle/transfers";
import { requests } from "../db/lifecycle/demand";
import { pendingPublications, publicationScope, selectMovie, stagePublication, clearPublication, publicationOwner, publicationRecovery, type PendingPublication } from "../db/lifecycle/publications";
import { usesLifecycle } from "../db/lifecycle/installation";
import { attributedVideoVersions, recordMovieVersion, videoVersionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { allocateVideo, finishVideoAttempt, openVideoJobs, recordVideoDecision, startVideoAttempt, videoAttempts, type ResumeVideo } from "../db/lifecycle/video-attempts";
import type { VideoAttempt } from "../media/video-attempt";
import { bindTransfer } from "../db/lifecycle/bindings";
import type { ItemDemand, RequestClaim } from "@podible/engine/demand";
import { releaseOfferSchema } from "../media/release-offer";
import { claimManagedFile } from "../media/file-inventory";
import { keepRequestedItem } from "../media/test-requests";
import type { Database } from "bun:sqlite";
import { immediateTransaction, type SyncTransactionCallback } from "../db-transaction";
import { createHash, randomUUID } from "node:crypto";
import type { ReleaseOffer } from "../media/offers";
import type {
  DownloadLocation,
  TorrentRef,
  TorrentSnapshot,
} from "../media/torrent-client";
import type { JobRow } from "../app-types";
import {
  catalogMovieSchema,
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
import { assessVideoUpgrade, evaluateVideoQuality } from "@podible/video/quality";
import { RetentionRepo } from "../media/retention-repo";
import { assertVersionContentAvailable } from "../media/content-loss";
import { TorrentRecordsRepo, type TorrentRecord } from "../media/torrent-records";
import { canReplaceConfirmedNuke } from "../media/release-health";
import { NotificationsRepo } from "../notifications/repo";

export type MovieTarget = {
  id: number;
  movie_id: number;
  policy_json: string;
  active_version_id: number | null;
  revision: number;
};
export type MovieAcquisition = VideoAttempt<"movie">;
export class MovieRepo {
  constructor(
    private db: Database,
    private beforeWrite: () => void,
    private getJob: (id: number) => JobRow | null,
  ) {}
  transaction<T>(fn: SyncTransactionCallback<T>): T {
    return immediateTransaction(this.db, this.beforeWrite, fn);
  }
  upsertMovie(input: CatalogMovie): Movie {
    const metadata = catalogMovieSchema.parse(input);
    return this.transaction(() => {
      const row = this.db
        .query(
          `INSERT INTO movies(tmdb_id,metadata_json,updated_at) VALUES(?,?,?)
        ON CONFLICT(tmdb_id) DO UPDATE SET metadata_json=excluded.metadata_json,updated_at=excluded.updated_at RETURNING id`,
        )
        .get(
          metadata.tmdbId,
          JSON.stringify(metadata),
          new Date().toISOString(),
        ) as { id: number };
      return { id: row.id, ...metadata };
    });
  }
  movie(id: number): Movie | null {
    const row = this.db
      .query("SELECT id,metadata_json FROM movies WHERE id=?")
      .get(id) as { id: number; metadata_json: string } | null;
    return row
      ? {
          id: row.id,
          ...catalogMovieSchema.parse(JSON.parse(row.metadata_json)),
        }
      : null;
  }
  availableByTmdb(tmdbId: number): boolean {
    return !!this.db.query(`SELECT 1 FROM movies m JOIN ${publicationReads(this.db).movies} t ON t.movie_id=m.id
      WHERE m.tmdb_id=? AND t.active_version_id IS NOT NULL LIMIT 1`).get(tmdbId);
  }
  availableCatalog(query: string, limit: number): CatalogMovie[] {
    return (this.db.query(`SELECT m.metadata_json FROM movies m
      WHERE EXISTS(SELECT 1 FROM ${publicationReads(this.db).movies} t WHERE t.movie_id=m.id AND t.active_version_id IS NOT NULL)
      AND (instr(lower(json_extract(m.metadata_json,'$.title')),lower(?)) > 0
        OR instr(lower(json_extract(m.metadata_json,'$.originalTitle')),lower(?)) > 0)
      ORDER BY m.id DESC LIMIT ?`).all(query, query, limit) as { metadata_json: string }[])
      .map(row => catalogMovieSchema.parse(JSON.parse(row.metadata_json)));
  }
  movieByTmdb(tmdbId: number): Movie | null {
    const row = this.db
      .query("SELECT id FROM movies WHERE tmdb_id=?")
      .get(tmdbId) as { id: number } | null;
    return row ? this.movie(row.id) : null;
  }
  target(id: number): MovieTarget | null {
    return this.db
      .query(`SELECT * FROM ${publicationReads(this.db).movies} WHERE id=?`)
      .get(id) as MovieTarget | null;
  }
  targets(options?: { forPublication: true }): MovieTarget[] {
    const reads = publicationReads(this.db);
    if (options?.forPublication && reads.shared) checkSharedLinks(this.db,"movie");
    return this.db
      .query(`SELECT * FROM ${reads.movies} ORDER BY id`)
      .all() as MovieTarget[];
  }
  hasTargets(): boolean {
    return Boolean(this.db.query(`SELECT 1 FROM ${publicationReads(this.db).moviePolicies} LIMIT 1`).get());
  }
  publishedVersionsForMovie(movieId: number): { id: number; facts: VideoFacts }[] {
    return (this.db.query(`SELECT v.id,v.facts_json FROM ${videoVersionKeys(this.db,"movie")} v
      JOIN ${attributedVideoVersions(this.db,"movie")} h ON h.version_id=v.id WHERE v.movie_id=?
      AND EXISTS(SELECT 1 FROM ${publicationReads(this.db).movies} t WHERE t.active_version_id=v.id)
      AND EXISTS(SELECT 1 FROM ${videoMembers(this.db,"movie")} f WHERE f.version_id=v.id)
      AND NOT EXISTS(SELECT 1 FROM ${videoMembers(this.db,"movie")} f JOIN media_content_losses l ON l.file_id=f.file_id WHERE f.version_id=v.id)
      ORDER BY v.id`).all(movieId) as { id: number; facts_json: string }[])
      .map(row => ({ id: row.id, facts: videoFactsSchema.parse(JSON.parse(row.facts_json)) }));
  }
  request(userId: number, movie: CatalogMovie, rawPolicy: VideoQualityPolicy) {
    const policy = videoQualityPolicySchema.parse(rawPolicy);
    const policyJson = JSON.stringify(policy);
    const key = createHash("sha256").update(policyJson).digest("hex");
    return this.transaction(() => {
      const stored = this.upsertMovie(movie);
      const target = publicationScope(this.db, "movie", stored.id, key, policyJson, new Date().toISOString());
      const requestId = requests(this.db).request({ family: "movies", userId,
        scopeId: target.id, source: "direct", at: new Date().toISOString() });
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
    return this.db
      .query(
        `SELECT id,target_id AS targetId,created_at AS createdAt FROM ${requestReads(this.db).movie} WHERE user_id=? ORDER BY id DESC`,
      )
      .all(userId) as { id: number; targetId: number; createdAt: string }[];
  }
  requestsForMovie(userId: number, tmdbId: number): { id: number }[] {
    return this.db.query<{ id: number }, [number, number]>(`SELECT r.id FROM movies m
      JOIN ${publicationReads(this.db).moviePolicies} t ON t.movie_id=m.id JOIN ${requestReads(this.db).movie} r ON r.target_id=t.id
      WHERE m.tmdb_id=? AND r.user_id=? ORDER BY r.id DESC`).all(tmdbId, userId);
  }
  canAccessTarget(userId: number, targetId: number): boolean {
    return Boolean(
      this.db
        .query(`SELECT 1 FROM ${requestReads(this.db).movie} WHERE user_id=? AND target_id=?`)
        .get(userId, targetId),
    );
  }
  requestById(id: number) {
    return this.db
      .query(
        `SELECT id,user_id,target_id,withdrawn_at,created_at FROM ${requestReads(this.db).movie} WHERE id=?`,
      )
      .get(id) as {
      id: number;
      user_id: number;
      target_id: number;
      withdrawn_at: string | null;
      created_at: string;
    } | null;
  }
  demand(target: { id: number; movie_id: number }): ItemDemand {
    const claims = this.db.query<RequestClaim, [number]>(`
      SELECT ${claimColumns} FROM ${requestReads(this.db).movieClaims} r
      WHERE r.target_id=? ORDER BY r.id`).all(target.id);
    const evicted = !!this.db.query("SELECT 1 FROM retention_resources WHERE namespace='movie-target' AND resource_id=? AND desired_presence='evicted'").get(String(target.id));
    return { item: { media: "movie", id: target.movie_id }, claims, evicted };
  }

  activeRequestCount(targetId: number): number {
    return (
      this.db
        .query(
          `SELECT COUNT(*) AS n FROM ${requestReads(this.db).movie} WHERE target_id=? AND withdrawn_at IS NULL`,
        )
        .get(targetId) as { n: number }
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
      this.db
        .query("DELETE FROM movie_release_searches WHERE expires_at<?")
        .run(now.toISOString());
      const id = randomUUID();
      this.db
        .query("INSERT INTO movie_release_searches VALUES(?,?,?,?,?)")
        .run(
          id,
          userId,
          targetId,
          JSON.stringify(offers),
          new Date(now.getTime() + 30 * 60_000).toISOString(),
        );
      return id;
    });
  }
  searchedOffer(
    userId: number,
    targetId: number,
    searchId: string,
    index: number,
  ): ReleaseOffer | null {
    const search = this.db
      .query(
        "SELECT offers_json FROM movie_release_searches WHERE id=? AND user_id=? AND target_id=? AND expires_at>?",
      )
      .get(searchId, userId, targetId, new Date().toISOString()) as {
      offers_json: string;
    } | null;
    if (!search) return null;
    const offers: unknown = JSON.parse(search.offers_json);
    if (!Array.isArray(offers)) return null;
    return releaseOfferSchema.safeParse(offers[index]).data ?? null;
  }
  bindDownload(
    acquisitionId: number,
    ref: TorrentRef,
    location: DownloadLocation,
    offerKey: string,
  ): number {
    return this.transaction(() => {
      if (!this.acquisition(acquisitionId)) throw new Error("Unknown movie acquisition");
      const { id } = new TorrentRecordsRepo(this.db, this.beforeWrite).reserve(ref, location, offerKey, { ownership_tag: "Podible Movies" });
      bindTransfer(this.db, "movie", acquisitionId, id);
      return id;
    });
  }
  observeDownload(id: number, snapshot: TorrentSnapshot): void {
    new TorrentRecordsRepo(this.db, this.beforeWrite).observe(id, snapshot);
  }
  canInterruptDownload(torrentId: number, acquisitionId: number): boolean {
    return canInterruptDownload(this.db, "movie", torrentId, acquisitionId);
  }
  canPauseWithdrawnDownload(torrentId: number): boolean {
    return canPauseWithdrawnVideo(this.db, "movie", torrentId);
  }
  withdrawalCandidates(client: string) {
    return withdrawalCandidates(this.db, "movie", client);
  }
  downloads(targetId: number, acquisitionId?: number) {
    const { shared, records } = torrentReads(this.db);
    return this.db
      .query(
        `SELECT t.* FROM ${records} t JOIN ${videoTransferSource(shared)("movie")} d ON d.torrent_id=t.id
      WHERE d.target_id=? ${acquisitionId === undefined ? "" : "AND d.acquisition_id=?"}
      ORDER BY d.acquisition_id DESC,t.id DESC`,
      )
      .all(...(acquisitionId === undefined ? [targetId] : [targetId, acquisitionId])) as TorrentRecord[];
  }
  torrent(clientId: string, nativeId: string) {
    return new TorrentRecordsRepo(this.db, this.beforeWrite).get(clientId, nativeId);
  }
  abortPublication(targetId: number, versionId: number): void {
    this.transaction(() => {
      if (this.target(targetId)?.active_version_id === versionId)
        throw new Error("Cannot abort an active version");
      clearPublication(this.db, "movie", targetId, versionId);
    });
  }
  acquisition(id: number): MovieAcquisition | null {
    return videoAttempts(this.db,"movie",{id})[0] ?? null;
  }
  importedVersion(acquisitionId: number) {
    return this.db.query<{ version_id: number }, [number]>(
      `SELECT version_id FROM ${videoVersionHistory(this.db,"movie")} WHERE acquisition_id=?`,
    ).get(acquisitionId)?.version_id ?? null;
  }
  acquisitions(targetId: number): MovieAcquisition[] {
    return videoAttempts(this.db,"movie",{targetId});
  }
  latestAcquisition(targetId: number): MovieAcquisition | null {
    return videoAttempts(this.db,"movie",{targetId,latest:true})[0] ?? null;
  }
  openJobs(targetId: number) {
    return openVideoJobs(this.db,"movie",targetId,this.getJob);
  }
  currentAcquisition(targetId: number, exclude?: number, resume?: ResumeVideo) {
    return allocateVideo(this.db, "movie", targetId, this.getJob, [targetId],
      attempt => attempt.id === exclude ? null : [targetId], resume).joined[0];
  }
  latestTransferStage(targetId: number, acquisitionId: number): MovieStage | undefined {
    return this.db.query<{ stage: MovieStage }, [number, number]>(
      "SELECT stage FROM movie_events WHERE target_id=? AND acquisition_id=? ORDER BY id DESC LIMIT 1",
    ).get(targetId, acquisitionId)?.stage;
  }
  startAcquisition(
    targetId: number,
    reason: MovieAcquisition["reason"],
    enqueue: (acquisitionId: number) => number,
    excludeAcquisitionId?: number,
    resume?: ResumeVideo,
  ) {
    return this.transaction(() => {
      if (!this.target(targetId)) throw new Error("Unknown movie target");
      const existing = this.currentAcquisition(targetId, excludeAcquisitionId, resume);
      if (existing) return { acquisition: existing, shared: true };
      const id = startVideoAttempt(this.db, { kind: "movie", targetId, reason }, enqueue);
      return { acquisition: this.acquisition(id)!, shared: false };
    });
  }
  decision(id: number, value: unknown): void {
    this.transaction(() => recordVideoDecision(this.db, "movie", id, JSON.stringify(value)));
  }
  event(
    targetId: number,
    acquisitionId: number | null,
    key: string,
    stage: MovieStage,
    message: string,
  ): void {
    this.transaction(() =>
      this.db
        .query(
          `INSERT INTO movie_events(target_id,acquisition_id,event_key,stage,message,created_at)
      VALUES(?,?,?,?,?,?) ON CONFLICT(event_key) DO NOTHING`,
        )
        .run(
          targetId,
          acquisitionId,
          key,
          stage,
          message,
          new Date().toISOString(),
        ),
    );
  }
  events(targetId: number) {
    return this.db
      .query(
        "SELECT id,acquisition_id AS acquisitionId,stage,message,created_at AS createdAt FROM movie_events WHERE target_id=? ORDER BY id",
      )
      .all(targetId) as {
      id: number;
      acquisitionId: number | null;
      stage: MovieStage;
      message: string;
      createdAt: string;
    }[];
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
    const row = this.db
      .query(`SELECT v.id,v.facts_json FROM ${videoVersionKeys(this.db,"movie")} v
        JOIN ${attributedVideoVersions(this.db,"movie")} h ON h.version_id=v.id WHERE v.id=?`)
      .get(id) as { id: number; facts_json: string } | null;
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
      if (usesLifecycle(this.db)) {
        for (const file of files) claimManagedFile(this.db, file, now);
        return recordMovieVersion(this.db, target, acquisitionId, JSON.stringify(facts), now, files);
      }
      const version = this.db
        .query(
          "INSERT INTO movie_versions(movie_id,acquisition_id,facts_json,created_at) VALUES(?,?,?,?) RETURNING id",
        )
        .get(target.movie_id, acquisitionId, JSON.stringify(facts), now) as {
        id: number;
      };
      for (const [index, file] of files.entries()) {
        claimManagedFile(this.db, file, now);
        this.db
          .query("INSERT INTO movie_version_files VALUES(?,?,?)")
          .run(version.id, file.id, index);
      }
      return version.id;
    });
  }
  private versionMovieId(versionId: number) {
    return this.db.query<{ movie_id: number }, [number]>(
      `SELECT v.movie_id FROM ${videoVersionKeys(this.db,"movie")} v
        JOIN ${attributedVideoVersions(this.db,"movie")} h ON h.version_id=v.id WHERE v.id=?`,
    ).get(versionId)?.movie_id;
  }
  selectVersion(
    targetId: number,
    versionId: number,
    expectedRevision: number,
    options?: { plexVerified: true },
  ): void {
    this.transaction(() => {
      assertPublicationLinks(this.db,"movie",targetId);
      assertVersionContentAvailable(this.db, "movie", versionId);
      const target = this.target(targetId);
      if (!target || this.versionMovieId(versionId) !== target.movie_id)
        throw new Error("Version belongs to another movie");
      if (target.active_version_id === versionId) return;
      canReplaceConfirmedNuke(this.db, targetId, versionId);
      const changed = selectMovie(this.db, targetId, versionId, expectedRevision, options?.plexVerified);
      if (changed.changes !== 1)
        throw new Error("Movie target changed during publication");
      if (options?.plexVerified && target.active_version_id === null)
        new NotificationsRepo(this.db, this.beforeWrite).moviePublished(targetId, expectedRevision + 1);
    });
  }
  finishAcquisition(id: number, status: "finished" | "cancelled" = "finished"): void {
    this.transaction(() => finishVideoAttempt(this.db, "movie", id, status));
  }
  publications() {
    return this.db
      .query(
        `SELECT target_id,version_id,expected_revision FROM ${pendingPublications(this.db,"movie")} ORDER BY target_id`,
      )
      .all() as {
      target_id: number;
      version_id: number;
      expected_revision: number;
    }[];
  }
  publicationAcquisitionId(targetId: number) {
    return publicationOwner(this.db,"movie",targetId);
  }
  publishedItems(attempt: MovieAcquisition) {
    return publishedItems(this.db,"movie",attempt);
  }
  publicationRecovery(row: PendingPublication) {
    return publicationRecovery(this.db,"movie",row);
  }
  stagePublication(targetId: number, versionId: number, publisherId?: number): void {
    this.transaction(() => {
      assertPublicationLinks(this.db,"movie",targetId);
      assertVersionContentAvailable(this.db, "movie", versionId);
      const target = this.target(targetId);
      const version = this.version(versionId);
      if (!target || !version || this.versionMovieId(versionId) !== target.movie_id)
        throw new Error("Invalid movie publication identity");
      const policy = videoQualityPolicySchema.parse(
        JSON.parse(target.policy_json),
      );
      if (
        evaluateVideoQuality(policy, version.facts).eligibility !== "eligible"
      )
        throw new Error("Version does not satisfy quality policy");
      const nukeReplacement = canReplaceConfirmedNuke(this.db, targetId, versionId);
      if (target.active_version_id && target.active_version_id !== versionId) {
        const current = this.version(target.active_version_id)!;
        if (!assessVideoUpgrade(policy, current.facts, version.facts).upgrade && !nukeReplacement)
          throw new Error("Replacement is not an upgrade");
      }
      const prior = this.publications().find(
        (entry) => entry.target_id === targetId,
      );
      if (prior && (prior.version_id !== versionId ||
          (publisherId !== undefined && this.publicationAcquisitionId(targetId) !== publisherId)))
        throw new Error("Another publication is pending");
      if (!prior)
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
