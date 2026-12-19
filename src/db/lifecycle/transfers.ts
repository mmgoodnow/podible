import { InventoryStore } from "@podible/lifecycle/store";
import type { Database } from "bun:sqlite";
import type { TorrentRecord } from "../../media/torrent-records-schema";

export const torrentRecords = `(SELECT registration_id AS id,id AS transfer_id,client_id,native_id,location_json,offer_key,
  observation_json,backend,root_path,root_token,ownership_tag,stewardship_binding_json
  FROM lifecycle_transfers WHERE registration_id IS NOT NULL)`;

export type StewardshipProof = { key: string; bindingDigest: string; contextJson: string };

export function setStewardshipBindingProof(db: Database, clientId: string, hash: string, proof: StewardshipProof) {
  InventoryStore.saveProof(db,clientId,hash,JSON.stringify(proof));
}

export function removeRetractedSeed(db: Database, record: TorrentRecord) {
  new InventoryStore(db).retractRegistration(record.id);
}

