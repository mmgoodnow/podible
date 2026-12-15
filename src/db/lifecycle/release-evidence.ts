import type { Database } from "bun:sqlite";
import { z } from "zod";
import { fileDefectCandidates } from "./origins";
import { usesLifecycle } from "./installation";

const id = z.number().int().positive().safe();
export const sourceSchema = z.object({
  id, clientId:z.string().min(1), nativeId:z.string().min(1), offerKey:z.string(),
}).strict();
const reportSchema = z.object({
  reportId:z.string().uuid(), reportedByUserId:id, reason:z.string().trim().min(1).max(2000),
  reportedAt:z.string().datetime(),
}).strict();
export const evidenceSchema = z.object({
  version:z.literal(1), status:z.literal("confirmed-nuked"), source:sourceSchema,
  reports:z.array(reportSchema).min(1),
}).strict();

const prefix = "release-health:torrent:";
export const stateKey = (torrentId: number) => prefix + id.parse(torrentId);

export function blockedOffer(db: Database, offer: { key:string; infoHash:string | null }) {
  const hash = offer.infoHash?.toLowerCase() ?? "";
  const rows = db.query<{value_json:string},[string,string,string,string,string]>(`
    SELECT value_json FROM app_state WHERE key>=? AND key<? AND
    (nullif(json_extract(value_json,'$.source.offerKey'),'')=? OR (?<>'' AND lower(json_extract(value_json,'$.source.nativeId'))=?))`)
    .all(prefix,prefix+"~",offer.key,hash,hash);
  return rows.some(row => evidenceSchema.parse(JSON.parse(row.value_json)).status === "confirmed-nuked");
}

// null means a legacy video needs the pre-conversion provenance lookup.
export function blockedFile(db: Database, fileId: string): boolean | null {
  if (!db.query("SELECT 1 FROM app_state WHERE key>=? AND key<? LIMIT 1").get(prefix,prefix+"~")) return false;
  const asset = fileId.startsWith("asset:") ? fileId.slice("asset:".length) : null;
  if (asset !== null) {
    // Historical book imports can have a release hash but no managed registration.
    const shared = usesLifecycle(db);
    const release = db.query<{info_hash:string},[string]>(`SELECT r.info_hash FROM ${shared ? "asset_file_keys" : "asset_files"} f
      JOIN assets a ON a.id=f.asset_id JOIN ${shared ? "book_offers" : "releases"} r ON r.id=a.source_release_id WHERE f.id=?`).get(asset);
    if (release && blockedOffer(db,{key:"",infoHash:release.info_hash})) return true;
  }
  const origins = fileDefectCandidates(db,fileId);
  if (!origins) return asset === null ? null : false;
  return origins.some(row => blockedOffer(db,row) ||
    !!row.heldHash && blockedOffer(db,{key:"",infoHash:row.heldHash}));
}
