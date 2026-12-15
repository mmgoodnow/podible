import type { Database } from "bun:sqlite";
import { InventoryStore } from "@podible/lifecycle/store";
import { torrentReads } from "../db/lifecycle/transfers";
import { reserveRelease } from "../db/lifecycle/releases";
import type { DownloadLocation, TorrentRef, TorrentSnapshot } from "./torrent-client";
import { assertTorrentUseWritable } from "./torrent-use";
import { assertTorrentRecordAgreement, torrentLocation, type TorrentOwnership, type TorrentRecord } from "./torrent-records-schema";
export type { TorrentOwnership, TorrentRecord } from "./torrent-records-schema";

/** One durable record per client/native identity. Domain associations live elsewhere. */
export class TorrentRecordsRepo {
  constructor(private db: Database, private beforeWrite: () => void = () => {}) {}

  get(clientId: string, nativeId: string): TorrentRecord | null {
    return this.lookup(torrentReads(this.db), clientId, nativeId);
  }

  byId(id: number): TorrentRecord | null {
    return this.db.query<TorrentRecord, [number]>(`SELECT * FROM ${torrentReads(this.db).records} WHERE id=?`).get(id);
  }

  private lookup({ records }: ReturnType<typeof torrentReads>, clientId: string, nativeId: string) {
    return this.db.query<TorrentRecord, [string,string]>(`SELECT * FROM ${records} WHERE client_id=? AND native_id=?`).get(clientId,nativeId);
  }

  reserve(ref: TorrentRef, location: DownloadLocation, offerKey: string, ownership: Partial<TorrentOwnership> = {}): TorrentRecord {
    return this.db.transaction(() => {
      this.beforeWrite();
      assertTorrentUseWritable(this.db, { clientId: ref.clientId, infoHash: ref.nativeId });
      const canonical = torrentLocation(location);
      const expected: TorrentOwnership = { backend: ref.clientId.startsWith("transmission:") ? "transmission" : null,
        root_path: null, root_token: null, ownership_tag: null, ...ownership };
      const reads = torrentReads(this.db);
      const existing = this.lookup(reads,ref.clientId,ref.nativeId);
      if (existing) {
        assertTorrentRecordAgreement(existing, canonical, expected);
        this.db.query(`UPDATE ${reads.keys} SET backend=COALESCE(backend,?),root_path=COALESCE(root_path,?),
          root_token=COALESCE(root_token,?),ownership_tag=COALESCE(ownership_tag,?) WHERE id=?`)
          .run(expected.backend, expected.root_path, expected.root_token, expected.ownership_tag, existing.id);
        return this.lookup(reads,ref.clientId,ref.nativeId)!;
      }
      const metadata = [JSON.stringify(canonical), offerKey, expected.backend, expected.root_path, expected.root_token, expected.ownership_tag] as const;
      if (reads.shared) {
        reserveRelease(this.db, offerKey);
        const key = this.db.query(`INSERT INTO torrent_keys(location_json,offer_key,backend,root_path,root_token,ownership_tag)
          VALUES(?,?,?,?,?,?) RETURNING transfer_id`).get(...metadata) as { transfer_id: string };
        if (this.db.query("SELECT 1 FROM lifecycle_transfers WHERE id=?").get(key.transfer_id))
          throw new Error("Transfer identity conflict");
        new InventoryStore(this.db).register({ id: key.transfer_id, clientId: ref.clientId, nativeId: ref.nativeId });
        return this.lookup(reads,ref.clientId,ref.nativeId)!;
      }
      return this.db.query(`INSERT INTO media_torrents(client_id,native_id,location_json,offer_key,backend,root_path,root_token,ownership_tag)
        VALUES(?,?,?,?,?,?,?,?) RETURNING *`).get(ref.clientId, ref.nativeId, ...metadata) as TorrentRecord;
    }).immediate();
  }

  observe(id: number, snapshot: TorrentSnapshot) {
    this.db.transaction(() => {
      this.beforeWrite();
      const reads = torrentReads(this.db);
      const record = this.lookup(reads,snapshot.ref.clientId,snapshot.ref.nativeId);
      if (!record || record.id !== id) throw new Error("Torrent health observation has another identity");
      assertTorrentRecordAgreement(record, torrentLocation(snapshot.location), { backend: null, root_path: null, root_token: null, ownership_tag: null });
      this.db.query(`UPDATE ${reads.keys} SET observation_json=? WHERE id=?`).run(JSON.stringify(snapshot), id);
    })();
  }
}
