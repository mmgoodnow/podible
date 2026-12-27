import { accepts } from "@podible/engine/values/preference";
import type { IdentityStore } from "../db/identity-store";
import type { LibraryStore } from "../db/library-store";
import type { SettingsStore } from "../db/settings-store";
import type { MovieRepo } from "../movies/repo";
import type { RetentionRepo } from "./retention-repo";
import { dbSql, sql, typedAll, typedGet, typedRun } from "@podible/database";
import type { TorrentRecord } from "@podible/lifecycle/registration";
import { TorrentRecordsRepo } from "../db/torrent-records";
import { publicationSql } from "../db/lifecycle/publication-reads";
import { attributedVideoVersions, versionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { videoMembers } from "../db/lifecycle/video-members";
import { videoHistory } from "../db/lifecycle/video-attempts";
import type { Database } from "bun:sqlite";
import { immediateTransaction } from "../db-transaction";
import { versionDownloads, videoOrigins } from "../db/lifecycle/origins";
import { blockedFile, blockedOrigin } from "../db/lifecycle/release-evidence";
import { assertEligible, blockedOffer, evidenceSchema, sourceSchema, stateKey, InventoryStore } from "@podible/lifecycle/store";
import { createHash } from "node:crypto";
import { z } from "zod";
import type { ReleaseOffer } from "../media/offers";
import { videoFactsSchema, videoProfile, videoTerms } from "@podible/video/quality";

const id = z.number().int().positive().safe();
export const confirmedReleaseNukeSchema = z.object({
  reportId: z.string().uuid(), sourceTorrentId: id, reason: z.string().trim().min(1).max(2000),
}).strict();
export type ConfirmedReleaseNuke = z.infer<typeof confirmedReleaseNukeSchema>;
export type ReleaseHealthEvidence = z.infer<typeof evidenceSchema>;
export type ReleaseHealthSource = z.infer<typeof sourceSchema>;
export type ReleaseNukeReceipt = {
  commandHash: string; evidence: ReleaseHealthEvidence;
  replacements: Array<{ targetId: number; acquisitionId: number; shared: boolean }>;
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
    const row = typedGet(this.db, dbSql.selectFrom("app_state").select("value_json").where("key", "=", stateKey(torrentId)));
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
    const versions = typedAll(this.db, sql<{ version: number }>`
      SELECT DISTINCT v.version_id AS version FROM ${sql.raw(attributedVideoVersions(this.db, "movie"))} v
      JOIN ${sql.raw(videoMembers(this.db, "movie"))} f USING(version_id)
      JOIN ${sql.raw(videoHistory(this.db, "movie").attempts)} a ON a.id=v.acquisition_id
      WHERE a.target_id=${targetId} AND a.finished_at IS NOT NULL AND f.file_id IN (SELECT value FROM json_each(${JSON.stringify(fileIds)}))
    `);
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
    const origin = typedGet(this.db, sql<{version:string;attempt:string;transfer:string;release:string}>`
      SELECT v.id AS version,v.acquisition_id AS attempt,d.transfer_id AS transfer,'offer:' || t.offer_key AS release
      FROM movie_version_keys k JOIN lifecycle_versions v ON v.id=k.version_id
      JOIN lifecycle_acquisition_transfers d ON d.acquisition_id=v.acquisition_id
      JOIN lifecycle_transfers t ON t.id=d.transfer_id
      WHERE k.id=${id.parse(versionId)} AND t.registration_id=${id.parse(sourceTorrentId)}`);
    if (!origin) throw new Error("Movie source does not belong to the version acquisition");
    this.beforeWrite();
    const release = importedOffer === undefined ? origin.release : "offer:" + importedOffer;
    const inventory = new InventoryStore(this.db);
    if (release !== origin.release) inventory.pair(origin.attempt,origin.transfer,release);
    inventory.source(origin.version,origin.attempt,origin.transfer,release);
  }

  currentMovieNuke(targetId: number): { versionId: number; acquisitionId: number; evidence: ReleaseHealthEvidence } | null {
    const { movies } = publicationSql();
    const target = typedGet(this.db, sql<{
      active_version_id: number | null; acquisition_id: number | null;
    }>`SELECT t.active_version_id,h.acquisition_id FROM ${sql.raw(movies)} t
      JOIN ${sql.raw(versionHistory("movie"))} h ON h.version_id=t.active_version_id WHERE t.id=${id.parse(targetId)}`);
    if (!target?.active_version_id) return null;
    const sources = this.versionSources(target.active_version_id);
    if (sources.length !== 1) return null;
    const evidence = this.evidence(sources[0].id);
    return evidence && target.acquisition_id ? { versionId: target.active_version_id, acquisitionId: target.acquisition_id, evidence } : null;
  }

  assertEligible(key: string, infoHash: string) {
    assertEligible(this.db,key,infoHash);
  }

  isContentFileBlocked(fileId: string, sourceTorrentId?: string): boolean {
    // Sealed pack members can be reused before any version claims them.
    if (sourceTorrentId !== undefined) {
      const source = this.source(Number(sourceTorrentId));
      if (!source || this.isOfferBlocked({ key: source.offerKey, infoHash: source.nativeId })) return true;
    }
    const key = fileId.startsWith("book-file:") ? "asset:" + fileId.slice("book-file:".length) : "managed:" + fileId;
    return this.isLibraryFileBlocked(key);
  }

  isLibraryFileBlocked(id:string) {
    return blockedFile(this.db,id);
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
    return typedAll(this.db, sql<Target>`
      SELECT target.id AS targetId,h.acquisition_id AS acquisitionId FROM ${sql.raw(movies)} target
      JOIN ${sql.raw(versionHistory("movie"))} h ON h.version_id=target.active_version_id
      JOIN ${sql.raw(videoOrigins)} o ON o.version_id=h.storage_id AND o.acquisition_id='movie:' || h.acquisition_id
      WHERE o.id=${torrentId}
        AND EXISTS (SELECT 1 FROM lifecycle_version_items WHERE version_id=o.version_id AND item_id='movie:' || target.id)
        AND NOT EXISTS (
          SELECT 1 FROM lifecycle_file_sources s WHERE s.version_id=o.version_id AND s.acquisition_id IS NOT o.acquisition_id)
      ORDER BY target.id`);
  }

  recordConfirmedNuke(input: ConfirmedReleaseNuke, actorUserId: number): ReleaseHealthEvidence {
    const command = confirmedReleaseNukeSchema.parse(input);
    return immediateTransaction(this.db, this.beforeWrite, () => {
      const actor = typedGet(this.db, dbSql.selectFrom("users").select("is_admin").where("id", "=", id.parse(actorUserId)));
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
      typedRun(this.db, dbSql.insertInto("app_state").values({
        key: stateKey(source.id), value_json: JSON.stringify(evidence), updated_at: new Date().toISOString(),
      }).onConflict(oc => oc.column("key").doUpdateSet(eb => ({
        value_json: eb.ref("excluded.value_json"), updated_at: eb.ref("excluded.updated_at"),
      }))));
      return evidence;
    });
  }
}

/** The caller supplies the authenticated actor, never an actor ID from RPC parameters. */
type NukeReportStore = Pick<LibraryStore, "transaction" | "admit"> & Pick<SettingsStore, "getJsonState" | "setJsonState"> & {
  readonly identity: Pick<IdentityStore, "getUserById">;
  readonly releaseHealth: Pick<ReleaseHealthRepo, "recordConfirmedNuke" | "activeMovieTargets">;
  readonly movies: Pick<MovieRepo, "activeRequestCount" | "event">;
  readonly retention: Pick<RetentionRepo, "get">;
};

export function reportConfirmedReleaseNuke(repo: NukeReportStore, raw: ConfirmedReleaseNuke, actorUserId: number) {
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
      const {acquisition,shared} = repo.admit({kind:"movie",targetId,reason:"recovery",exclude:producingAcquisitionId,
        commandId:"release-nuke:"+command.reportId+":"+targetId}).primary!;
      replacements.push({ targetId, acquisitionId:acquisition.key!,shared });
      repo.movies.event(targetId, acquisition.key!, `release-nuke:${command.reportId}:${targetId}`, "replacing",
        "A release defect was confirmed; finding a replacement while keeping the current movie available");
    }
    const receipt: ReleaseNukeReceipt = { commandHash, evidence, replacements };
    repo.setJsonState(reportKey(command.reportId), receipt);
    return { ...receipt, idempotent: false };
  });
}


/** Publication gate: normal upgrades remain normal; equal-tier replacement needs current nuke evidence. */
export function canReplaceConfirmedNuke(db: Database, targetId: number, versionId: number): boolean {
  const health = new ReleaseHealthRepo(db);
  if (health.isMovieVersionBlocked(versionId))
    throw new Error("A confirmed nuked release cannot be published");
  const current = health.currentMovieNuke(targetId);
  if (!current || current.versionId === versionId) return false;
  const target = typedGet(db, sql<{ policy_json: string }>`SELECT policy_json FROM ${sql.raw(publicationSql().moviePolicies)} WHERE id=${targetId}`)!;
  const query = (id: number) => typedGet(db, sql<{ facts_json: string }>`SELECT facts_json FROM ${sql.raw(videoVersionKeys(db,"movie"))} WHERE id=${id}`);
  const facts = (id: number) => videoFactsSchema.parse(JSON.parse(query(id)!.facts_json));
  if (!accepts(videoProfile(JSON.parse(target.policy_json)), videoTerms(facts(current.versionId)), videoTerms(facts(versionId)), true))
    throw new Error("Replacement does not satisfy the active profile or would regress quality");
  return true;
}
