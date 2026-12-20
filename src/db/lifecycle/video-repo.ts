import type { Database } from "bun:sqlite";
import { z } from "zod";
import { immediateTransaction, type SyncTransactionCallback } from "../../db-transaction";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "@podible/engine/observation";
import type { TorrentRecord } from "@podible/lifecycle/registration";
import { TorrentRecordsRepo } from "../torrent-records";
import type { VideoAttempt } from "@podible/application/video-attempt";
import { bindTransfer } from "./bindings";
import { versionDownloads } from "./origins";
import { publishedItems } from "./publication-reads";
import { pendingPublications, publicationOwner, publicationRecovery, type PendingPublication } from "./publications";
import { canInterruptDownload, sharedVideoTransfers } from "./transfer-links";
import { torrentRecords } from "./transfers";
import { finishVideoAttempt, openVideoJobs, videoAttempts } from "./video-attempts";

export abstract class VideoRepo<K extends "movie" | "tv", Stage extends string> {
  private readonly eventTable: "movie_events" | "tv_events";
  private readonly torrents: TorrentRecordsRepo;

  protected constructor(
    protected readonly db: Database,
    protected readonly beforeWrite: () => void,
    private readonly kind: K,
    private readonly label: string,
    private readonly ownershipTag: string,
    private readonly stages: readonly Stage[],
  ) {
    this.eventTable = `${kind}_events`;
    this.torrents = new TorrentRecordsRepo(db, beforeWrite);
  }

  transaction<T>(fn: SyncTransactionCallback<T>): T {
    return immediateTransaction(this.db, this.beforeWrite, fn);
  }

  acquisition(id: number): VideoAttempt<K> | null {
    return videoAttempts(this.db, this.kind, { id })[0] ?? null;
  }

  acquisitions(targetId: number): VideoAttempt<K>[] {
    return videoAttempts(this.db, this.kind, { targetId });
  }

  openJobs(targetId: number) {
    return openVideoJobs(this.db, this.kind, targetId);
  }

  private requireAcquisition(id: number): void {
    if (!this.acquisition(id)) throw new Error(`Unknown ${this.label} acquisition`);
  }

  finishAcquisition(id: number, status: "finished" | "cancelled" = "finished"): void {
    this.transaction(() => {
      this.requireAcquisition(id);
      finishVideoAttempt(this.db, this.kind, id, status);
    });
  }

  torrent(clientId: string, nativeId: string) {
    return this.torrents.get(clientId, nativeId);
  }

  bindDownload(acquisitionId: number, ref: TorrentRef, location: DownloadLocation, offerKey: string): number {
    return this.transaction(() => {
      this.requireAcquisition(acquisitionId);
      const { id } = this.torrents.reserve(ref, location, offerKey, { ownership_tag: this.ownershipTag });
      bindTransfer(this.db, this.kind, acquisitionId, id);
      return id;
    });
  }

  observeDownload(id: number, snapshot: TorrentSnapshot): void {
    this.torrents.observe(id, snapshot);
  }

  canInterruptDownload(torrentId: number, acquisitionId: number): boolean {
    return canInterruptDownload(this.db, this.kind, torrentId, acquisitionId);
  }

  downloads(targetId: number, acquisitionId?: number) {
    const args = acquisitionId === undefined ? [targetId] : [targetId, acquisitionId];
    return this.db.query<TorrentRecord, number[]>(`
      SELECT t.* FROM ${torrentRecords} t JOIN ${sharedVideoTransfers(this.kind)} d ON d.torrent_id=t.id
      WHERE d.target_id=? ${acquisitionId === undefined ? "" : "AND d.acquisition_id=?"}
      ORDER BY d.acquisition_id DESC,t.id DESC`).all(...args);
  }

  versionDownloads(versionId: number) {
    return versionDownloads(this.db, `${this.kind}:${versionId}`);
  }

  publications() {
    return this.db.query<PendingPublication & {created_at:string},[]>(
      `SELECT * FROM ${pendingPublications(this.db,this.kind)} ORDER BY target_id`).all();
  }

  publicationAcquisitionId(targetId: number) {
    return publicationOwner(this.db, this.kind, targetId);
  }

  publishedItems(attempt: VideoAttempt<K>) {
    return publishedItems(this.db, this.kind, attempt);
  }

  publicationRecovery(row: PendingPublication) {
    return publicationRecovery(this.db, this.kind, row);
  }

  event(targetId: number, acquisitionId: number | null, key: string, stage: Stage, message: string): void {
    z.enum(this.stages).parse(stage);
    this.transaction(() => {
      const prior = this.db.query<{ target_id: number; acquisition_id: number | null }, [string]>(
        `SELECT target_id,acquisition_id FROM ${this.eventTable} WHERE event_key=?`,
      ).get(key);
      if (prior && (prior.target_id !== targetId || prior.acquisition_id !== acquisitionId))
        throw new Error(`${this.label} event key is owned by another target or acquisition`);
      this.db.query(`INSERT INTO ${this.eventTable}(target_id,acquisition_id,event_key,stage,message,created_at)
        VALUES(?,?,?,?,?,?) ON CONFLICT(event_key) DO NOTHING`)
        .run(targetId, acquisitionId, key, stage, message, new Date().toISOString());
    });
  }

  events(targetId: number) {
    return this.db.query<{
      id: number;
      acquisitionId: number | null;
      stage: Stage;
      message: string;
      createdAt: string;
    }, [number]>(`SELECT id,acquisition_id AS acquisitionId,stage,message,created_at AS createdAt
      FROM ${this.eventTable} WHERE target_id=? ORDER BY id`).all(targetId);
  }
}
