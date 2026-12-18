export function torrentSql() {
  return {
    keys: "torrent_keys",
    records: `(SELECT k.id,t.client_id,t.native_id,k.location_json,k.offer_key,k.observation_json,
      k.backend,k.root_path,k.root_token,k.ownership_tag,k.stewardship_binding_json
      FROM torrent_keys k JOIN lifecycle_transfers t ON t.id=k.transfer_id)`,
  };
}
import type { Database } from "bun:sqlite";
import type { DownloadLocation, TorrentSnapshot } from "../../media/torrent-client";
import type { TorrentOwnership, TorrentRecord } from "../../media/torrent-records-schema";

export type StewardshipProof = { key: string; bindingDigest: string; contextJson: string };

export function setStewardshipBindingProof(db: Database, clientId: string, hash: string, proof: StewardshipProof) {
  db.query(`UPDATE torrent_keys SET stewardship_binding_json=?
    WHERE transfer_id=(SELECT id FROM lifecycle_transfers WHERE client_id=? AND native_id=?)`)
    .run(JSON.stringify(proof), clientId, hash);
}

export function removeRetractedSeed(db: Database, record: TorrentRecord) {
  if (!db.inTransaction) throw new Error("Seed removal requires a transaction");
  db.query("DELETE FROM torrent_keys WHERE id=?").run(record.id);
}

export function completeTorrentOwnership(db: Database, id: number, ownership: TorrentOwnership) {
  db.query(`UPDATE torrent_keys SET backend=COALESCE(backend,?),root_path=COALESCE(root_path,?),
    root_token=COALESCE(root_token,?),ownership_tag=COALESCE(ownership_tag,?) WHERE id=?`)
    .run(ownership.backend, ownership.root_path, ownership.root_token, ownership.ownership_tag, id);
}

export function insertTorrentKey(db: Database, location: DownloadLocation, offerKey: string, ownership: TorrentOwnership) {
  const key = db.query(`INSERT INTO torrent_keys(location_json,offer_key,backend,root_path,root_token,ownership_tag)
    VALUES(?,?,?,?,?,?) RETURNING transfer_id`).get(JSON.stringify(location), offerKey, ownership.backend,
      ownership.root_path, ownership.root_token, ownership.ownership_tag) as { transfer_id: string };
  return key.transfer_id;
}

export function saveTorrentObservation(db: Database, id: number, snapshot: TorrentSnapshot) {
  db.query("UPDATE torrent_keys SET observation_json=? WHERE id=?").run(JSON.stringify(snapshot), id);
}

