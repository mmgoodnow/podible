import { videoTransferSource } from "../db/lifecycle/transfer-links";
import { torrentReads } from "../db/lifecycle/transfers";
import { TorrentRecordsRepo, type TorrentRecord } from "./torrent-records";
import { publicationReads } from "../db/lifecycle/publication-reads";
import { attributedVideoVersions, versionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { videoMembers } from "../db/lifecycle/video-members";
import { videoHistory } from "../db/lifecycle/video-attempts";
import type { Database } from "bun:sqlite";
import { versionDownloads } from "../db/lifecycle/origins";
import { blockedFile, blockedOffer, evidenceSchema, sourceSchema, stateKey } from "../db/lifecycle/release-evidence";
import { usesLifecycle } from "../db/lifecycle/installation";
import { InventoryStore } from "@podible/lifecycle/store";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import type { ReleaseOffer } from "../media/offers";
import { queueMovieAcquisition } from "../movies/service";
import { evaluateVideoQuality, videoFactsSchema, videoQualityPolicySchema,
  type VideoFacts, type VideoQualityPolicy } from "@podible/video/quality";

const id = z.number().int().positive().safe();
export const confirmedReleaseNukeSchema = z.object({
  reportId: z.string().uuid(), sourceTorrentId: id, reason: z.string().trim().min(1).max(2000),
}).strict();
export type ConfirmedReleaseNuke = z.infer<typeof confirmedReleaseNukeSchema>;
export type ReleaseHealthEvidence = z.infer<typeof evidenceSchema>;
export type ReleaseHealthSource = z.infer<typeof sourceSchema>;
export type ReleaseNukeReceipt = {
  commandHash: string; evidence: ReleaseHealthEvidence;
  replacements: Array<{ targetId: number; acquisitionId: number; jobId: number; shared: boolean }>;
};
const reportKey = (reportId: string) => `release-health:report:${z.string().uuid().parse(reportId)}`;
const versionSourceKey = (versionId: number) => `release-health:movie-version-source:${id.parse(versionId)}`;

function releaseSource(row: TorrentRecord): ReleaseHealthSource {
  return { id: row.id, clientId: row.client_id, nativeId: row.native_id, offerKey: row.offer_key };
}

/** Explicit trusted release defects, not inferred tracker registration/availability. */
export class ReleaseHealthRepo {
  constructor(private db: Database, private beforeWrite: () => void = () => {}) {}

  source(torrentId: number): ReleaseHealthSource | null {
    const row = new TorrentRecordsRepo(this.db).byId(id.parse(torrentId));
    return row && releaseSource(row);
  }

  evidence(torrentId: number): ReleaseHealthEvidence | null {
    const row = this.db.query("SELECT value_json FROM app_state WHERE key=?").get(stateKey(torrentId)) as { value_json: string } | null;
    if (!row) return null;
    const evidence = evidenceSchema.parse(JSON.parse(row.value_json));
    if (evidence.source.id !== torrentId) throw new Error("Release health evidence references another torrent");
    const source = this.source(torrentId);
    if (source && JSON.stringify(source) !== JSON.stringify(evidence.source))
      throw new Error("Release health source identity changed");
    return evidence;
  }

  isOfferBlocked(offer: Pick<ReleaseOffer, "key" | "infoHash">): boolean {
    return blockedOffer(this.db,offer);
  }

  /** Selection evidence narrows a multi-attempt acquisition to its actual imported release. */
  versionSources(versionId: number): ReleaseHealthSource[] {
    const origins = versionDownloads(this.db, "movie:" + id.parse(versionId));
    if (origins) return origins.map(releaseSource);
    return this.legacyMovieSources(versionId);
  }

  /** A successful version proves its source, not every transfer tried by that acquisition. */
  importedMovieSources(targetId: number, fileIds: string[]): Set<number> {
    const sources = new Set<number>();
    if (!fileIds.length) return sources;
    const versions = this.db.query<{ version: number }, [number, string]>(`
      SELECT DISTINCT v.version_id AS version FROM ${attributedVideoVersions(this.db, "movie")} v
      JOIN ${videoMembers(this.db, "movie")} f USING(version_id)
      JOIN ${videoHistory(this.db, "movie").attempts} a ON a.id=v.acquisition_id
      WHERE a.target_id=? AND a.finished_at IS NOT NULL AND f.file_id IN (SELECT value FROM json_each(?))
    `).all(targetId, JSON.stringify(fileIds));
    for (const { version } of versions) {
      const origins = this.versionSources(version);
      if (origins.length === 1) sources.add(origins[0]!.id);
    }
    return sources;
  }

  private legacyMovieSources(versionId: number): ReleaseHealthSource[] {
    const pin = this.db.query("SELECT value_json FROM app_state WHERE key=?").get(versionSourceKey(versionId)) as { value_json: string } | null;
    if (pin) {
      const source = sourceSchema.parse(JSON.parse(pin.value_json));
      const current = this.db.query<TorrentRecord,[number]>("SELECT * FROM media_torrents WHERE id=?").get(source.id);
      if (current && JSON.stringify(releaseSource(current)) !== JSON.stringify(source)) throw new Error("Pinned movie source identity changed");
      return [source];
    }
    const rows = this.db.query(`SELECT DISTINCT t.id,t.client_id AS clientId,t.native_id AS nativeId,t.offer_key AS offerKey,
      a.decision_json AS decisionJson FROM movie_versions v
      JOIN movie_acquisitions a ON a.id=v.acquisition_id
      JOIN movie_acquisition_downloads d ON d.acquisition_id=a.id JOIN media_torrents t ON t.id=d.torrent_id
      WHERE v.id=? ORDER BY t.id`).all(versionId) as (ReleaseHealthSource & { decisionJson: string | null })[];
    const key = rows[0]?.decisionJson ? (JSON.parse(rows[0].decisionJson) as { selection?: { offerKey?: unknown } }).selection?.offerKey : null;
    const selected = typeof key === "string" ? rows.filter((row) => row.offerKey === key) : rows.length === 1 ? rows : [];
    return selected.map(({ decisionJson: _, ...source }) => source);
  }

  bindMovieVersionSource(versionId: number, sourceTorrentId: number, importedOffer?: string): void {
    this.db.transaction(() => this.pinMovieSource(versionId, sourceTorrentId, importedOffer)).immediate();
  }

  private pinMovieSource(versionId: number, sourceTorrentId: number, importedOffer?: string) {
    if (usesLifecycle(this.db)) {
      const origin = this.db.query<{version:string;attempt:string;transfer:string;release:string},[number,number]>(`
        SELECT v.id AS version,v.acquisition_id AS attempt,d.transfer_id AS transfer,'offer:' || t.offer_key AS release
        FROM movie_version_keys k JOIN lifecycle_versions v ON v.id=k.version_id
        JOIN lifecycle_acquisition_transfers d ON d.acquisition_id=v.acquisition_id
        JOIN torrent_keys t ON t.transfer_id=d.transfer_id
        WHERE k.id=? AND t.id=?`).get(id.parse(versionId),id.parse(sourceTorrentId));
      if (!origin) throw new Error("Movie source does not belong to the version acquisition");
      this.beforeWrite();
      const release = importedOffer === undefined ? origin.release : "offer:" + importedOffer;
      new InventoryStore(this.db).source(origin.version,origin.attempt,origin.transfer,release);
      return;
    }
    const related = this.db.query(`SELECT 1 FROM movie_versions h
      JOIN movie_acquisition_downloads d ON d.acquisition_id=h.acquisition_id
      WHERE h.id=? AND d.torrent_id=?`).get(id.parse(versionId), id.parse(sourceTorrentId));
    const source = this.source(sourceTorrentId);
    if (!related || !source) throw new Error("Movie source does not belong to the version acquisition");
    const key = versionSourceKey(versionId);
    const previous = this.db.query("SELECT value_json FROM app_state WHERE key=?").get(key) as { value_json: string } | null;
    if (previous) {
      if (JSON.stringify(sourceSchema.parse(JSON.parse(previous.value_json))) !== JSON.stringify(source))
        throw new Error("Movie version already has another pinned source");
      return;
    }
    this.beforeWrite();
    this.db.query("INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,?)")
      .run(key, JSON.stringify(source), new Date().toISOString());
  }

  currentMovieNuke(targetId: number): { versionId: number; acquisitionId: number; evidence: ReleaseHealthEvidence } | null {
    const { movies, shared } = publicationReads(this.db);
    const target = this.db.query(`SELECT t.active_version_id,h.acquisition_id FROM ${movies} t
      JOIN ${versionHistory(shared,"movie")} h ON h.version_id=t.active_version_id WHERE t.id=?`).get(id.parse(targetId)) as {
      active_version_id: number | null; acquisition_id: number | null;
    } | null;
    if (!target?.active_version_id) return null;
    const sources = this.versionSources(target.active_version_id);
    if (sources.length !== 1) return null;
    const evidence = this.evidence(sources[0].id);
    return evidence && target.acquisition_id ? { versionId: target.active_version_id, acquisitionId: target.acquisition_id, evidence } : null;
  }

  assertEligible(key: string, infoHash: string) {
    if (this.isOfferBlocked({ key, infoHash })) throw new Error("Source is a confirmed defective release");
  }

  isContentFileBlocked(fileId: string, sourceTorrentId?: string): boolean {
    // Sealed pack members can be reused before any version claims them.
    if (sourceTorrentId !== undefined) {
      const source = this.source(Number(sourceTorrentId));
      if (!source || this.isOfferBlocked({ key: source.offerKey, infoHash: source.nativeId })) return true;
    }
    const key = fileId.startsWith("book-file:") ? "asset:" + fileId.slice("book-file:".length) : "managed:" + fileId;
    const blocked = blockedFile(this.db,key);
    if (blocked !== null) return blocked;
    const episodes = this.db.query<{ id: number }, [string]>("SELECT version_id AS id FROM tv_version_files WHERE file_id=?").all(fileId);
    if (episodes.some(row => this.legacyTvVersionBlocked(row.id))) return true;
    const versions = this.db.query("SELECT version_id FROM movie_version_files WHERE file_id=?").all(fileId) as { version_id: number }[];
    return versions.some((version) => this.isMovieVersionBlocked(version.version_id));
  }

  private legacyTvVersionBlocked(versionId: number) {
    const version = this.db.query<{ acquisition_id: number; facts_json: string }, [number]>(
      "SELECT acquisition_id,facts_json FROM tv_versions WHERE id=?").get(versionId)!;
    const source = JSON.parse(version.facts_json)?.source;
    if (typeof source?.ref?.nativeId === "string" &&
        this.isOfferBlocked({ key: source.offerKey ?? "", infoHash: source.ref.nativeId })) return true;
    const rows = this.db.query<{ key: string; infoHash: string; client: string }, [number]>(`
      SELECT t.offer_key AS key,t.native_id AS infoHash,t.client_id AS client
      FROM tv_acquisition_downloads d JOIN media_torrents t ON t.id=d.torrent_id
      WHERE d.acquisition_id=?`).all(version.acquisition_id);
    const exact = rows.find(row => row.client === source?.ref?.clientId && row.infoHash === source?.ref?.nativeId &&
      (source.offerKey ?? row.key) === row.key && (source.manifest?.infoHash ?? row.infoHash) === row.infoHash);
    return exact ? this.isOfferBlocked(exact) : rows.some(row => this.isOfferBlocked(row));
  }

  isMovieVersionBlocked(versionId: number): boolean {
    const sources = this.versionSources(versionId);
    if (sources.length) return sources.some(source => this.evidence(source.id) ||
      this.isOfferBlocked({ key: source.offerKey, infoHash: source.nativeId }));
    // Ambiguous legacy lineage must not launder bytes from a known nuked attempt.
    const { shared, records } = torrentReads(this.db);
    return this.db.query<{ key: string; infoHash: string }, [number]>(`
      SELECT t.offer_key AS key,t.native_id AS infoHash FROM ${versionHistory(shared,"movie")} h
      JOIN ${videoTransferSource(shared)("movie")} d ON d.acquisition_id=h.acquisition_id
      JOIN ${records} t ON t.id=d.torrent_id WHERE h.version_id=?`)
      .all(id.parse(versionId)).some(source => this.isOfferBlocked(source));
  }

  activeMovieTargets(torrentId: number) {
    if (!this.evidence(id.parse(torrentId))) return [];
    const { movies, shared } = publicationReads(this.db);
    type Target = { targetId: number; acquisitionId: number };
    if (!shared) {
      return this.db.query<Target & { versionId: number }, [number]>(`
        SELECT DISTINCT t.id AS targetId,v.acquisition_id AS acquisitionId,v.id AS versionId
        FROM ${movies} t JOIN movie_versions v ON v.id=t.active_version_id AND v.movie_id=t.movie_id
        JOIN movie_acquisition_downloads d ON d.acquisition_id=v.acquisition_id
        WHERE d.torrent_id=? ORDER BY t.id`).all(torrentId).filter(({ versionId }) => {
          const sources = this.legacyMovieSources(versionId);
          return sources.length === 1 && sources[0]!.id === torrentId;
        });
    }
    // A tried download is not an origin. Every file of the selected movie
    // must resolve to the same proved producing acquisition, even across policies.
    return this.db.query<Target, [number]>(`
      SELECT target.id AS targetId,h.acquisition_id AS acquisitionId FROM ${movies} target
      JOIN ${versionHistory(shared,"movie")} h ON h.version_id=target.active_version_id
      JOIN lifecycle_version_transfers o ON o.version_id=h.storage_id AND o.acquisition_id='movie:' || h.acquisition_id
      JOIN lifecycle_version_releases r ON r.version_id=o.version_id AND r.acquisition_id=o.acquisition_id
      JOIN torrent_keys k ON k.transfer_id=o.transfer_id
      WHERE k.id=? AND r.release_id GLOB 'offer:?*'
        AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds WHERE version_id=o.version_id)
        AND EXISTS (SELECT 1 FROM lifecycle_version_items WHERE version_id=o.version_id AND item_id='movie:' || target.id)
        AND NOT EXISTS (
          SELECT 1 FROM lifecycle_version_items i LEFT JOIN lifecycle_version_files f USING(version_id,item_id)
          LEFT JOIN lifecycle_file_sources s USING(version_id,item_id,file_id)
          WHERE i.version_id=o.version_id AND s.acquisition_id IS NOT o.acquisition_id)
      ORDER BY target.id`).all(torrentId);
  }

  recordConfirmedNuke(input: ConfirmedReleaseNuke, actorUserId: number): ReleaseHealthEvidence {
    const command = confirmedReleaseNukeSchema.parse(input);
    const actor = this.db.query("SELECT is_admin FROM users WHERE id=?").get(id.parse(actorUserId)) as { is_admin: number } | null;
    if (!actor?.is_admin) throw new Error("Only administrators may confirm a release nuke");
    const source = this.source(command.sourceTorrentId);
    if (!source) throw new Error("Unknown source torrent");
    const previous = this.evidence(source.id);
    const report = previous?.reports.find((entry) => entry.reportId === command.reportId);
    if (report && (report.reason !== command.reason || report.reportedByUserId !== actorUserId))
      throw new Error("Nuke report UUID belongs to another command");
    if (report) return previous!;
    const evidence: ReleaseHealthEvidence = { version: 1, status: "confirmed-nuked", source,
      reports: [...(previous?.reports ?? []), { reportId: command.reportId, reportedByUserId: actorUserId,
        reason: command.reason, reportedAt: new Date().toISOString() }] };
    this.beforeWrite();
    this.db.query(`INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,?)
      ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at`)
      .run(stateKey(source.id), JSON.stringify(evidence), new Date().toISOString());
    return evidence;
  }
}

/** The caller supplies the authenticated actor, never an actor ID from RPC parameters. */
export function reportConfirmedReleaseNuke(repo: BooksRepo, raw: ConfirmedReleaseNuke, actorUserId: number) {
  const command = confirmedReleaseNukeSchema.parse(raw);
  if (!repo.identity.getUserById(actorUserId)?.is_admin) throw new Error("Only administrators may confirm a release nuke");
  const commandHash = createHash("sha256").update(JSON.stringify([command, actorUserId])).digest("hex");
  return repo.transaction(() => {
    const previous = repo.getJsonState<ReleaseNukeReceipt>(reportKey(command.reportId));
    if (previous) {
      if (previous.commandHash !== commandHash) throw new Error("Nuke report UUID belongs to another command");
      return { ...previous, idempotent: true };
    }
    const evidence = repo.releaseHealth.recordConfirmedNuke(command, actorUserId);
    const replacements: ReleaseNukeReceipt["replacements"] = [];
    for (const { targetId, acquisitionId: producingAcquisitionId } of repo.releaseHealth.activeMovieTargets(command.sourceTorrentId)) {
      if (!repo.movies.activeRequestCount(targetId) || repo.retention.get({ namespace: "movie-target", id: String(targetId) })?.desiredPresence === "evicted") continue;
      // A report after promotion must not be consumed by the producing job's final checkpoint.
      const queued = queueMovieAcquisition(repo, targetId, "recovery", undefined, undefined, producingAcquisitionId);
      replacements.push({ targetId, acquisitionId: queued.acquisition.id, jobId: queued.acquisition.job_id!, shared: queued.shared });
      repo.movies.event(targetId, queued.acquisition.id, `release-nuke:${command.reportId}:${targetId}`, "replacing",
        "A release defect was confirmed; finding a replacement while keeping the current movie available");
    }
    const receipt: ReleaseNukeReceipt = { commandHash, evidence, replacements };
    repo.setJsonState(reportKey(command.reportId), receipt);
    return { ...receipt, idempotent: false };
  });
}

export function assessConfirmedNukeReplacement(policy: VideoQualityPolicy, current: VideoFacts, candidate: VideoFacts) {
  const from = evaluateVideoQuality(policy, current), to = evaluateVideoQuality(policy, candidate);
  if (to.eligibility !== "eligible") return { allowed: false, reason: "Replacement does not satisfy identity/cut/language/quality policy" };
  if (from.tier === null || to.tier === null || to.tier < from.tier)
    return { allowed: false, reason: "Replacement would downgrade the current quality tier or its tier is unknown" };
  if (to.tier === from.tier && to.preferenceScore < from.preferenceScore)
    return { allowed: false, reason: "Replacement would downgrade same-tier quality preferences" };
  return { allowed: true, reason: "Eligible non-downgrading replacement for a confirmed defective release" };
}

/** Publication gate: normal upgrades remain normal; equal-tier replacement needs current nuke evidence. */
export function canReplaceConfirmedNuke(db: Database, targetId: number, versionId: number): boolean {
  const health = new ReleaseHealthRepo(db);
  if (health.isMovieVersionBlocked(versionId))
    throw new Error("A confirmed nuked release cannot be published");
  const current = health.currentMovieNuke(targetId);
  if (!current || current.versionId === versionId) return false;
  const target = db.query(`SELECT policy_json FROM ${publicationReads(db).moviePolicies} WHERE id=?`).get(targetId) as { policy_json: string };
  const query = db.query<{ facts_json: string }, [number]>(`SELECT facts_json FROM ${videoVersionKeys(db,"movie")} WHERE id=?`);
  const facts = (id: number) => videoFactsSchema.parse(JSON.parse(query.get(id)!.facts_json));
  const assessment = assessConfirmedNukeReplacement(videoQualityPolicySchema.parse(JSON.parse(target.policy_json)), facts(current.versionId), facts(versionId));
  if (!assessment.allowed) throw new Error(assessment.reason);
  return true;
}
