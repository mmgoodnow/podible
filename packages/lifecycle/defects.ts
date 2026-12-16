import type { Database } from "bun:sqlite";
import { z } from "zod";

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


export function hasDefects(db: Database) {
  return !!db.query("SELECT 1 FROM app_state WHERE key>=? AND key<? LIMIT 1").get(prefix,prefix+"~");
}

export function assertEligible(db: Database, key:string, infoHash:string) {
  if (blockedOffer(db,{key,infoHash})) throw new Error("Source is a confirmed defective release");
}
