import { dbSql, typedGet } from "../db/typed";
import type { ItemDemand, RequestClaim } from "@podible/engine/demand";
import { releaseOfferSchema } from "../media/release-offer";
import { claimManagedFile } from "../media/file-inventory";
import { keepRequestedItem } from "../media/test-requests";
import { requestLifetime } from "../media/request-lifecycle";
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
export type MovieAcquisition = {
  id: number;
  target_id: number;
  reason: "initial" | "upgrade" | "recovery";
  job_id: number | null;
  decision_json: string | null;
  finished_at: string | null;
  created_at: string;
};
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
    return !!this.db.query(`SELECT 1 FROM movies m JOIN movie_targets t ON t.movie_id=m.id
      WHERE m.tmdb_id=? AND t.active_version_id IS NOT NULL LIMIT 1`).get(tmdbId);
  }
  availableCatalog(query: string, limit: number): CatalogMovie[] {
    return (this.db.query(`SELECT m.metadata_json FROM movies m
      WHERE EXISTS(SELECT 1 FROM movie_targets t WHERE t.movie_id=m.id AND t.active_version_id IS NOT NULL)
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
      .query("SELECT * FROM movie_targets WHERE id=?")
      .get(id) as MovieTarget | null;
  }
  targets(): MovieTarget[] {
    return this.db
      .query("SELECT * FROM movie_targets ORDER BY id")
      .all() as MovieTarget[];
  }
  hasTargets(): boolean {
    return Boolean(this.db.query("SELECT 1 FROM movie_targets LIMIT 1").get());
  }
  publishedVersionsForMovie(movieId: number): { id: number; facts: VideoFacts }[] {
    return (this.db.query(`SELECT v.id,v.facts_json FROM movie_versions v WHERE v.movie_id=?
      AND EXISTS(SELECT 1 FROM movie_targets t WHERE t.active_version_id=v.id)
      AND EXISTS(SELECT 1 FROM movie_version_files f WHERE f.version_id=v.id)
      AND NOT EXISTS(SELECT 1 FROM movie_version_files f JOIN media_content_losses l ON l.file_id=f.file_id WHERE f.version_id=v.id)
      ORDER BY v.id`).all(movieId) as { id: number; facts_json: string }[])
      .map(row => ({ id: row.id, facts: videoFactsSchema.parse(JSON.parse(row.facts_json)) }));
  }
  request(userId: number, movie: CatalogMovie, rawPolicy: VideoQualityPolicy) {
    const policy = videoQualityPolicySchema.parse(rawPolicy);
    const policyJson = JSON.stringify(policy);
    const key = createHash("sha256").update(policyJson).digest("hex");
    return this.transaction(() => {
      const stored = this.upsertMovie(movie);
      const target = this.db
        .query(
          `INSERT INTO movie_targets(movie_id,policy_key,policy_json,created_at) VALUES(?,?,?,?)
        ON CONFLICT(movie_id,policy_key) DO UPDATE SET policy_key=excluded.policy_key RETURNING *`,
        )
        .get(
          stored.id,
          key,
          policyJson,
          new Date().toISOString(),
        ) as MovieTarget;
      const previous = this.db.query<{ created_at: string; withdrawn_at: string | null }, [number, number]>(
        "SELECT created_at,withdrawn_at FROM movie_requests WHERE user_id=? AND target_id=?").get(userId, target.id);
      const request = this.db
        .query(
          `INSERT INTO movie_requests(user_id,target_id,created_at) VALUES(?,?,?)
        ON CONFLICT(user_id,target_id) DO UPDATE SET withdrawn_at=NULL,created_at=excluded.created_at RETURNING id`,
        )
        .get(userId, target.id, requestLifetime(previous, "request")!.createdAt) as { id: number };
      keepRequestedItem(this.db, "movie", target.id);
      this.event(
        target.id,
        null,
        `request:${request.id}`,
        "requested",
        "Movie requested",
      );
      const retention = new RetentionRepo(this.db, this.beforeWrite);
      const resource = { namespace: "movie-target", id: String(target.id) };
      const intent = retention.get(resource);
      if (!intent || intent.desiredPresence !== "present")
        retention.request(resource, { expectedRevision: intent?.revision ?? 0, reason: "Explicit movie request" });
      return { requestId: request.id, targetId: target.id, movieId: stored.id };
    });
  }
  requests(userId: number) {
    return this.db
      .query(
        "SELECT id,target_id AS targetId,created_at AS createdAt FROM movie_requests WHERE user_id=? ORDER BY id DESC",
      )
      .all(userId) as { id: number; targetId: number; createdAt: string }[];
  }
  requestsForMovie(userId: number, tmdbId: number): { id: number }[] {
    return this.db.query<{ id: number }, [number, number]>(`SELECT r.id FROM movies m
      JOIN movie_targets t ON t.movie_id=m.id JOIN movie_requests r ON r.target_id=t.id
      WHERE m.tmdb_id=? AND r.user_id=? ORDER BY r.id DESC`).all(tmdbId, userId);
  }
  canAccessTarget(userId: number, targetId: number): boolean {
    return Boolean(
      this.db
        .query("SELECT 1 FROM movie_requests WHERE user_id=? AND target_id=?")
        .get(userId, targetId),
    );
  }
  requestById(id: number) {
    return this.db
      .query(
        "SELECT id,user_id,target_id,withdrawn_at,created_at FROM movie_requests WHERE id=?",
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
      SELECT r.id AS requestId,r.user_id AS userId,r.created_at AS createdAt,
        CASE WHEN EXISTS (SELECT 1 FROM movie_request_origins o WHERE o.request_id=r.id)
          THEN 'seerr' ELSE 'direct' END AS source
      FROM movie_requests r WHERE r.target_id=? AND r.withdrawn_at IS NULL ORDER BY r.id`).all(target.id);
    const evicted = !!this.db.query("SELECT 1 FROM retention_resources WHERE namespace='movie-target' AND resource_id=? AND desired_presence='evicted'").get(String(target.id));
    return { item: { media: "movie", id: target.movie_id }, claims, evicted };
  }

  activeRequestCount(targetId: number): number {
    return (
      this.db
        .query(
          "SELECT COUNT(*) AS n FROM movie_requests WHERE target_id=? AND withdrawn_at IS NULL",
        )
        .get(targetId) as { n: number }
    ).n;
  }
  withdrawRequest(id: number): void {
    this.transaction(() => {
      const next = requestLifetime(this.requestById(id), "withdraw");
      if (next) this.db.query("UPDATE movie_requests SET withdrawn_at=? WHERE id=? AND withdrawn_at IS NULL")
        .run(next.withdrawnAt, id);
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
      this.db
        .query("INSERT OR IGNORE INTO movie_acquisition_downloads VALUES(?,?)")
        .run(acquisitionId, id);
      return id;
    });
  }
  observeDownload(id: number, snapshot: TorrentSnapshot): void {
    new TorrentRecordsRepo(this.db, this.beforeWrite).observe(id, snapshot);
  }
  hasOtherUnfinishedDownload(torrentId: number, acquisitionId: number): boolean {
    return Boolean(this.db.query(`SELECT 1 FROM movie_acquisition_downloads d JOIN movie_acquisitions a ON a.id=d.acquisition_id
      WHERE d.torrent_id=? AND a.id<>? AND a.finished_at IS NULL LIMIT 1`).get(torrentId, acquisitionId));
  }
  activeTorrentDemand(id: number): number {
    return (
      this.db
        .query(
          `SELECT COUNT(DISTINCT r.id) AS n FROM movie_requests r
      JOIN movie_acquisitions a ON a.target_id=r.target_id
      JOIN movie_acquisition_downloads d ON d.acquisition_id=a.id
      WHERE d.torrent_id=? AND r.withdrawn_at IS NULL`,
        )
        .get(id) as { n: number }
    ).n;
  }
  downloads(targetId: number, acquisitionId?: number) {
    return this.db
      .query(
        `SELECT t.* FROM media_torrents t JOIN movie_acquisition_downloads d ON d.torrent_id=t.id
      JOIN movie_acquisitions a ON a.id=d.acquisition_id WHERE a.target_id=?
      ${acquisitionId === undefined ? "" : "AND a.id=?"} ORDER BY a.id DESC,t.id DESC`,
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
      this.db
        .query(
          "DELETE FROM movie_publications WHERE target_id=? AND version_id=?",
        )
        .run(targetId, versionId);
    });
  }
  acquisition(id: number): MovieAcquisition | null {
    return this.db
      .query("SELECT * FROM movie_acquisitions WHERE id=?")
      .get(id) as MovieAcquisition | null;
  }
  importedVersion(acquisitionId: number) {
    return typedGet(this.db, dbSql.selectFrom("movie_versions").select("id")
      .where("acquisition_id", "=", acquisitionId))?.id ?? null;
  }
  acquisitions(targetId: number): MovieAcquisition[] {
    return this.db
      .query(
        "SELECT * FROM movie_acquisitions WHERE target_id=? ORDER BY id DESC",
      )
      .all(targetId) as MovieAcquisition[];
  }
  latestAcquisition(targetId: number): MovieAcquisition | null {
    return this.db.query<MovieAcquisition, [number]>(
      "SELECT * FROM movie_acquisitions WHERE target_id=? ORDER BY id DESC LIMIT 1",
    ).get(targetId);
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
  ) {
    return this.transaction(() => {
      if (!this.target(targetId)) throw new Error("Unknown movie target");
      const existing = this.acquisitions(targetId).find((entry) => {
        if (entry.id === excludeAcquisitionId) return false;
        if (entry.finished_at) return false;
        const job = entry.job_id === null ? null : this.getJob(entry.job_id);
        return !job || job.status === "queued" || job.status === "running";
      });
      if (existing) return { acquisition: existing, shared: true };
      const row = this.db
        .query(
          "INSERT INTO movie_acquisitions(target_id,reason,created_at) VALUES(?,?,?) RETURNING id",
        )
        .get(targetId, reason, new Date().toISOString()) as { id: number };
      const jobId = enqueue(row.id);
      this.db
        .query("UPDATE movie_acquisitions SET job_id=? WHERE id=?")
        .run(jobId, row.id);
      return { acquisition: this.acquisition(row.id)!, shared: false };
    });
  }
  decision(id: number, value: unknown): void {
    this.transaction(() =>
      this.db
        .query("UPDATE movie_acquisitions SET decision_json=? WHERE id=?")
        .run(JSON.stringify(value), id),
    );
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
      .query("SELECT id,facts_json FROM movie_versions WHERE id=?")
      .get(id) as { id: number; facts_json: string } | null;
    if (!row) return null;
    const files = this.db
      .query(
        `SELECT f.* FROM managed_content_files f JOIN movie_version_files v ON v.file_id=f.id
      WHERE v.version_id=? ORDER BY v.sequence`,
      )
      .all(id) as {
      id: string;
      relative_path: string;
      size_bytes: number;
      probe_json: string;
    }[];
    return {
      id: row.id,
      facts: videoFactsSchema.parse(JSON.parse(row.facts_json)),
      files: files.map((f) => ({
        id: f.id,
        relativePath: f.relative_path,
        sizeBytes: f.size_bytes,
        probe: JSON.parse(f.probe_json),
      })),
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
      const prior = this.db
        .query("SELECT id FROM movie_versions WHERE acquisition_id=?")
        .get(acquisitionId) as { id: number } | null;
      if (prior) return prior.id;
      const now = new Date().toISOString();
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
  selectVersion(
    targetId: number,
    versionId: number,
    expectedRevision: number,
    options?: { plexVerified: true },
  ): void {
    this.transaction(() => {
      assertVersionContentAvailable(this.db, "movie", versionId);
      const target = this.target(targetId);
      const version = this.db
        .query("SELECT movie_id FROM movie_versions WHERE id=?")
        .get(versionId) as { movie_id: number } | null;
      if (!target || version?.movie_id !== target.movie_id)
        throw new Error("Version belongs to another movie");
      if (target.active_version_id === versionId) return;
      canReplaceConfirmedNuke(this.db, targetId, versionId);
      const changed = this.db
        .query(
          "UPDATE movie_targets SET active_version_id=?,revision=revision+1 WHERE id=? AND revision=?",
        )
        .run(versionId, targetId, expectedRevision);
      if (changed.changes !== 1)
        throw new Error("Movie target changed during publication");
      if (options?.plexVerified && target.active_version_id === null)
        new NotificationsRepo(this.db, this.beforeWrite).moviePublished(targetId, expectedRevision + 1);
    });
  }
  finishAcquisition(id: number): void {
    this.transaction(() =>
      this.db
        .query("UPDATE movie_acquisitions SET finished_at=? WHERE id=? AND finished_at IS NULL")
        .run(new Date().toISOString(), id),
    );
  }
  publications() {
    return this.db
      .query(
        "SELECT target_id,version_id,expected_revision FROM movie_publications ORDER BY target_id",
      )
      .all() as {
      target_id: number;
      version_id: number;
      expected_revision: number;
    }[];
  }
  stagePublication(targetId: number, versionId: number): void {
    this.transaction(() => {
      assertVersionContentAvailable(this.db, "movie", versionId);
      const target = this.target(targetId);
      const version = this.version(versionId);
      const owner = this.db
        .query("SELECT movie_id FROM movie_versions WHERE id=?")
        .get(versionId) as { movie_id: number } | null;
      if (!target || !version || owner?.movie_id !== target.movie_id)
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
      if (prior && prior.version_id !== versionId)
        throw new Error("Another publication is pending");
      if (!prior)
        this.db
          .query("INSERT INTO movie_publications VALUES(?,?,?,?)")
          .run(targetId, versionId, target.revision, new Date().toISOString());
    });
  }
  clearPublication(targetId: number, versionId: number): void {
    this.transaction(() => {
      if (this.target(targetId)?.active_version_id !== versionId)
        throw new Error("Cannot retire an unpromoted publication");
      this.db
        .query(
          "DELETE FROM movie_publications WHERE target_id=? AND version_id=?",
        )
        .run(targetId, versionId);
    });
  }
}
