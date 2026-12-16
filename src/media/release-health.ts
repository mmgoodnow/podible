import { TorrentRecordsRepo, type TorrentRecord } from "./torrent-records";
import { publicationSql } from "../db/lifecycle/publication-reads";
import { attributedVideoVersions, versionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { videoMembers } from "../db/lifecycle/video-members";
import { videoHistory } from "../db/lifecycle/video-attempts";
import type { Database } from "bun:sqlite";
import { versionDownloads } from "../db/lifecycle/origins";
import { blockedFile, blockedOffer, blockedOrigin, evidenceSchema, sourceSchema, stateKey } from "../db/lifecycle/release-evidence";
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
    return origins.map(releaseSource);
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

  bindMovieVersionSource(versionId: number, sourceTorrentId: number, importedOffer?: string): void {
    this.db.transaction(() => this.pinMovieSource(versionId, sourceTorrentId, importedOffer)).immediate();
  }

  private pinMovieSource(versionId: number, sourceTorrentId: number, importedOffer?: string) {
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
  }

  currentMovieNuke(targetId: number): { versionId: number; acquisitionId: number; evidence: ReleaseHealthEvidence } | null {
    const { movies } = publicationSql();
    const target = this.db.query(`SELECT t.active_version_id,h.acquisition_id FROM ${movies} t
      JOIN ${versionHistory("movie")} h ON h.version_id=t.active_version_id WHERE t.id=?`).get(id.parse(targetId)) as {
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
    return blockedFile(this.db,key);
  }

  isMovieVersionBlocked(versionId: number): boolean {
    const sources = this.versionSources(versionId);
    if (sources.length) return sources.some(source => this.evidence(source.id) ||
      this.isOfferBlocked({ key: source.offerKey, infoHash: source.nativeId }));
    return blockedOrigin(this.db, { versionId: "movie:" + versionId });
  }

  activeMovieTargets(torrentId: number) {
    if (!this.evidence(id.parse(torrentId))) return [];
    const { movies } = publicationSql();
    type Target = { targetId: number; acquisitionId: number };

    // A tried download is not an origin. Every file of the selected movie
    // must resolve to the same proved producing acquisition, even across policies.
    return this.db.query<Target, [number]>(`
      SELECT target.id AS targetId,h.acquisition_id AS acquisitionId FROM ${movies} target
      JOIN ${versionHistory("movie")} h ON h.version_id=target.active_version_id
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
  const target = db.query(`SELECT policy_json FROM ${publicationSql().moviePolicies} WHERE id=?`).get(targetId) as { policy_json: string };
  const query = db.query<{ facts_json: string }, [number]>(`SELECT facts_json FROM ${videoVersionKeys(db,"movie")} WHERE id=?`);
  const facts = (id: number) => videoFactsSchema.parse(JSON.parse(query.get(id)!.facts_json));
  const assessment = assessConfirmedNukeReplacement(videoQualityPolicySchema.parse(JSON.parse(target.policy_json)), facts(current.versionId), facts(versionId));
  if (!assessment.allowed) throw new Error(assessment.reason);
  return true;
}
