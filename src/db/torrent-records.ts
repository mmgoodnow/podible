import { typedGet, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { z } from "zod";
import { torrentRecords } from "./lifecycle/transfers";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "@podible/engine/observation";
import { RegistrationJournal, torrentLocation, type RegistrationRef, type TorrentOwnership, type TorrentRecord } from "@podible/lifecycle/registration";

const managedClient = /^transmission:[a-f0-9-]{36}$/;
export const managedRegistration = z.strictObject({
  clientId:z.string().regex(managedClient), infoHash:z.string().regex(/^[a-f0-9]{40}$/),
});

export function assertTorrentDatabaseWritable(db:Database, ref:RegistrationRef) {
  new RegistrationJournal(db).assertWritable(managedRegistration.parse(ref));
}

export function assertTorrentUseWritable(db:Database, ref:RegistrationRef) {
  if (managedClient.test(ref.clientId)) assertTorrentDatabaseWritable(db,ref);
}

/** One durable record per client/native identity. Domain associations live elsewhere. */
export class TorrentRecordsRepo {
  constructor(private db: Database, private beforeWrite: () => void = () => {}) {}

  get(clientId: string, nativeId: string): TorrentRecord | null {
    return typedGet(this.db, sql<TorrentRecord>`SELECT * FROM ${sql.raw(torrentRecords)} WHERE client_id=${clientId} AND native_id=${nativeId}`);
  }

  byId(id: number): TorrentRecord | null {
    return typedGet(this.db, sql<TorrentRecord>`SELECT * FROM ${sql.raw(torrentRecords)} WHERE id=${id}`);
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
