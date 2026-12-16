import type { Database } from "bun:sqlite";
import { blockedOffer, hasDefects } from "@podible/lifecycle/store";
import { defectCandidates } from "./origins";

export function blockedFile(db: Database, fileId: string): boolean {
  if (!hasDefects(db)) return false;
  const asset = fileId.startsWith("asset:") ? fileId.slice("asset:".length) : null;
  if (asset !== null) {
    // Historical book imports can have a release hash but no managed registration.

    const release = db.query<{info_hash:string},[string]>(`SELECT r.info_hash FROM asset_file_keys f
      JOIN assets a ON a.id=f.asset_id JOIN book_offers r ON r.id=a.source_release_id WHERE f.id=?`).get(asset);
    if (release && blockedOffer(db,{key:"",infoHash:release.info_hash})) return true;
  }
  return blockedOrigin(db, { fileId });
}

export function blockedOrigin(db: Database, scope: { fileId: string } | { versionId: string }) {
  const origins = defectCandidates(db, scope);
  return origins.some(row => blockedOffer(db,row) ||
    !!row.heldHash && blockedOffer(db,{key:"",infoHash:row.heldHash}));
}
