import { InventoryStore } from "@podible/lifecycle/store";
export function torrentSql() {
  return {
    keys: "torrent_keys",
    records: `(SELECT k.id,t.client_id,t.native_id,k.location_json,k.offer_key,k.observation_json,
      t.backend,t.root_path,t.root_token,t.ownership_tag,t.stewardship_binding_json
      FROM torrent_keys k JOIN lifecycle_transfers t ON t.id=k.transfer_id)`,
  };
}
import type { Database } from "bun:sqlite";
import type { DownloadLocation, TorrentSnapshot } from "../../media/torrent-client";
import type { TorrentRecord } from "../../media/torrent-records-schema";

export type StewardshipProof = { key: string; bindingDigest: string; contextJson: string };

export function setStewardshipBindingProof(db: Database, clientId: string, hash: string, proof: StewardshipProof) {
  InventoryStore.saveProof(db,clientId,hash,JSON.stringify(proof));
}

export function removeRetractedSeed(db: Database, record: TorrentRecord) {
  if (!db.inTransaction) throw new Error("Seed removal requires a transaction");
  db.query("DELETE FROM torrent_keys WHERE id=?").run(record.id);
}

export function insertTorrentKey(db: Database, location: DownloadLocation, offerKey: string) {
  const key = db.query("INSERT INTO torrent_keys(location_json,offer_key) VALUES(?,?) RETURNING transfer_id")
    .get(JSON.stringify(location),offerKey) as { transfer_id: string };
  return key.transfer_id;
}

export function saveTorrentObservation(db: Database, id: number, snapshot: TorrentSnapshot) {
  db.query("UPDATE torrent_keys SET observation_json=? WHERE id=?").run(JSON.stringify(snapshot), id);
}

