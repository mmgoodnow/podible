import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { insertTorrentKey, saveTorrentObservation, torrentSql } from "../db/lifecycle/transfers";
import { reserveRelease } from "../db/lifecycle/releases";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "./torrent-client";
import { assertTorrentUseWritable } from "./torrent-use";
import { assertTorrentRecordAgreement, torrentLocation, type TorrentOwnership, type TorrentRecord } from "./torrent-records-schema";
export type { TorrentOwnership, TorrentRecord } from "./torrent-records-schema";

/** One durable record per client/native identity. Domain associations live elsewhere. */
export class TorrentRecordsRepo {
  constructor(private db: Database, private beforeWrite: () => void = () => {}) {}

  get(clientId: string, nativeId: string): TorrentRecord | null {
    return this.db.query<TorrentRecord, [string, string]>(`SELECT * FROM ${torrentSql().records} WHERE client_id=? AND native_id=?`)
      .get(clientId, nativeId);
  }

  byId(id: number): TorrentRecord | null {
    return this.db.query<TorrentRecord, [number]>(`SELECT * FROM ${torrentSql().records} WHERE id=?`).get(id);
  }

  reserve(ref: TorrentRef, location: DownloadLocation, offerKey: string, ownership: Partial<TorrentOwnership> = {}): TorrentRecord {
    return this.db.transaction(() => {
      this.beforeWrite();
      assertTorrentUseWritable(this.db, { clientId: ref.clientId, infoHash: ref.nativeId });
      const canonical = torrentLocation(location);
      const expected: TorrentOwnership = { backend: ref.clientId.startsWith("transmission:") ? "transmission" : null,
        root_path: null, root_token: null, ownership_tag: null, ...ownership };
      const existing = this.get(ref.clientId, ref.nativeId);
      const inventory = new InventoryStore(this.db);
      if (existing) {
        assertTorrentRecordAgreement(existing, canonical, expected);
        inventory.bindStorage("torrent:" + existing.id, expected);
        return this.get(ref.clientId, ref.nativeId)!;
      }
      reserveRelease(this.db, offerKey);
      const transferId = insertTorrentKey(this.db, canonical, offerKey);
      if (this.db.query("SELECT 1 FROM lifecycle_transfers WHERE id=?").get(transferId))
        throw new Error("Transfer identity conflict");
      inventory.register({ id: transferId, clientId: ref.clientId, nativeId: ref.nativeId });
      inventory.bindStorage(transferId,expected);
      return this.get(ref.clientId, ref.nativeId)!;
    }).immediate();
  }

  observe(id: number, snapshot: TorrentSnapshot) {
    this.db.transaction(() => {
      this.beforeWrite();
      const record = this.get(snapshot.ref.clientId, snapshot.ref.nativeId);
      if (!record || record.id !== id) throw new Error("Torrent health observation has another identity");
      assertTorrentRecordAgreement(record, torrentLocation(snapshot.location), { backend: null, root_path: null, root_token: null, ownership_tag: null });
      saveTorrentObservation(this.db, id, snapshot);
    })();
  }
}
