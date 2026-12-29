import type { Database } from "bun:sqlite";
import { dbSql, typedGet, typedAll, sql } from "@podible/database";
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

export function blockedOffer(db: Database, offer: { key:string; infoHash:string | null }, transfer?:string) {
  const hash = offer.infoHash?.toLowerCase() ?? "";
  const rows = typedAll(db, dbSql.selectFrom("app_state").select("value_json")
    .where("key", ">=", prefix).where("key", "<", prefix + "~")
    .where(sql<boolean>`(nullif(json_extract(value_json,'$.source.offerKey'),'')=${offer.key}
      OR (${hash}<>'' AND lower(json_extract(value_json,'$.source.nativeId'))=${hash}))`));
  return rows.some(row => {
    const {source}=evidenceSchema.parse(JSON.parse(row.value_json));
    // A matching hash or key blocks a new add. Only a report about the
    // exact registered origin can authorize replacing an existing copy.
    return transfer===undefined || (source.nativeId.toLowerCase()===hash &&
      transfer==="torrent:"+source.clientId+":"+source.nativeId &&
      !!typedGet(db,dbSql.selectFrom("lifecycle_transfers").select("id")
        .where("id","=",transfer).where("registration_id","=",source.id)));
  });
}


export function hasDefects(db: Database) {
  return !!typedGet(db, dbSql.selectFrom("app_state").select("key")
    .where("key", ">=", prefix).where("key", "<", prefix + "~").limit(1));
}

export function assertEligible(db: Database, key:string, infoHash:string) {
  if (blockedOffer(db,{key,infoHash})) throw new Error("Source is a confirmed defective release");
}
