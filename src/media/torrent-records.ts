import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { assertTorrentUseWritable } from "./torrent-use";
import { torrentRecords } from "../db/lifecycle/transfers";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "./torrent-client";
import { torrentLocation, type TorrentOwnership, type TorrentRecord } from "./torrent-records-schema";
export type { TorrentOwnership, TorrentRecord } from "./torrent-records-schema";

/** One durable record per client/native identity. Domain associations live elsewhere. */
export class TorrentRecordsRepo {
  constructor(private db: Database, private beforeWrite: () => void = () => {}) {}

  get(clientId: string, nativeId: string): TorrentRecord | null {
    return this.db.query<TorrentRecord, [string, string]>(`SELECT * FROM ${torrentRecords} WHERE client_id=? AND native_id=?`)
      .get(clientId, nativeId);
  }

  byId(id: number): TorrentRecord | null {
    return this.db.query<TorrentRecord, [number]>(`SELECT * FROM ${torrentRecords} WHERE id=?`).get(id);
  }

  reserve(ref: TorrentRef, location: DownloadLocation, offerKey: string, ownership: Partial<TorrentOwnership> = {}): TorrentRecord {
    return this.db.transaction(() => {
      this.beforeWrite();
      assertTorrentUseWritable(this.db,{clientId:ref.clientId,infoHash:ref.nativeId});
      new InventoryStore(this.db).reserveRegistration(ref.clientId,ref.nativeId,
        JSON.stringify(torrentLocation(location)),offerKey,{
          backend:ref.clientId.startsWith("transmission:") ? "transmission" : null,
          root_path:null,root_token:null,ownership_tag:null,...ownership,
        });
      return this.get(ref.clientId, ref.nativeId)!;
    }).immediate();
  }

  observe(id: number, snapshot: TorrentSnapshot) {
    this.db.transaction(() => {
      this.beforeWrite();
      const record = this.get(snapshot.ref.clientId, snapshot.ref.nativeId);
      if (!record || record.id !== id) throw new Error("Torrent health observation has another identity");
      const saved = torrentLocation(JSON.parse(record.location_json));
      if (JSON.stringify(saved)!==JSON.stringify(torrentLocation(snapshot.location)))
        throw Error("Torrent binding uses another layout");
      new InventoryStore(this.db).observeRegistration(id, JSON.stringify(snapshot));
    })();
  }
}
