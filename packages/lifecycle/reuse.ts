import type { Database } from "bun:sqlite";
import { dbSql, typedRun, sql } from "@podible/database";

export const reuseSchema = `
CREATE TABLE IF NOT EXISTS lifecycle_reuse_operations(
  operation_id TEXT PRIMARY KEY,
  value_json TEXT NOT NULL CHECK(json_valid(value_json) AND value_json->>'$.command.operationId' IS operation_id),
  updated_at TEXT NOT NULL,
  job_id INTEGER GENERATED ALWAYS AS (value_json->>'$.jobId'),
  offer_key TEXT GENERATED ALWAYS AS (value_json->>'$.offerKey'),
  advertised_hash TEXT GENERATED ALWAYS AS (value_json->>'$.advertisedHash'),
  outcome_kind TEXT GENERATED ALWAYS AS (value_json->>'$.outcome.kind'),
  media TEXT GENERATED ALWAYS AS (value_json->>'$.command.scope.media'),
  scope_id INTEGER GENERATED ALWAYS AS (value_json->>'$.command.scope.targetId'),
  release_id INTEGER GENERATED ALWAYS AS (coalesce(value_json->>'$.command.releaseId',value_json->>'$.feedReleaseId'))
) STRICT;
CREATE INDEX IF NOT EXISTS reuse_offer ON lifecycle_reuse_operations(offer_key,media,scope_id);
CREATE INDEX IF NOT EXISTS reuse_hash ON lifecycle_reuse_operations(advertised_hash,media,scope_id);
CREATE INDEX IF NOT EXISTS reuse_history ON lifecycle_reuse_operations(media,scope_id,updated_at DESC,operation_id);
CREATE INDEX IF NOT EXISTS reuse_feed ON lifecycle_reuse_operations(release_id,outcome_kind);
CREATE TABLE IF NOT EXISTS lifecycle_reuse_plans(
  operation_id TEXT PRIMARY KEY REFERENCES lifecycle_reuse_operations,
  value_json TEXT NOT NULL CHECK(value_json->>'$.operationId' IS operation_id),
  updated_at TEXT NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS lifecycle_reuse_pending(
  operation_id TEXT PRIMARY KEY REFERENCES lifecycle_reuse_operations,
  value_json TEXT NOT NULL CHECK(json_valid(value_json))
) STRICT;
CREATE TABLE IF NOT EXISTS lifecycle_reuse_layouts(
  operation_id TEXT PRIMARY KEY REFERENCES lifecycle_reuse_operations,
  value_json TEXT NOT NULL CHECK(json_valid(value_json))
) STRICT;
CREATE TABLE IF NOT EXISTS lifecycle_reuse_owners(
  registration_digest TEXT PRIMARY KEY,
  operation_id TEXT NOT NULL REFERENCES lifecycle_reuse_operations
) STRICT;
CREATE TABLE IF NOT EXISTS lifecycle_reuse_defects(
  candidate_hash TEXT NOT NULL,plan_id TEXT NOT NULL,reason TEXT NOT NULL,observed_at TEXT NOT NULL,
  PRIMARY KEY(candidate_hash,plan_id)
) STRICT;`;

export class ReuseStore {
  constructor(private db:Database, private beforeWrite:()=>void) {}
  receipt(value:{command:{operationId:string}}) {
    this.beforeWrite();
    const result = typedRun(this.db, dbSql.insertInto("lifecycle_reuse_operations").values({
      operation_id: value.command.operationId, value_json: JSON.stringify(value), updated_at: new Date().toISOString(),
    }).onConflict(oc => oc.column("operation_id").doUpdateSet(eb => ({
      value_json: eb.ref("excluded.value_json"), updated_at: eb.ref("excluded.updated_at"),
    })).whereRef("lifecycle_reuse_operations.job_id", "=", "excluded.job_id")
      .where(sql<boolean>`lifecycle_reuse_operations.value_json->>'$.commandHash'=excluded.value_json->>'$.commandHash'`)));
    if (!result.changes) throw Error("Reuse operation UUID belongs to another command");
  }
  plan(operation:string,value:unknown) {
    this.beforeWrite();
    typedRun(this.db, dbSql.insertInto("lifecycle_reuse_plans").values({
      operation_id: operation, value_json: JSON.stringify(value), updated_at: new Date().toISOString(),
    }).onConflict(oc => oc.column("operation_id").doUpdateSet(eb => ({
      value_json: eb.ref("excluded.value_json"), updated_at: eb.ref("excluded.updated_at"),
    }))));
  }
  pending(operation:string,value:unknown) {
    this.beforeWrite();
    typedRun(this.db, dbSql.insertInto("lifecycle_reuse_pending")
      .values({ operation_id: operation, value_json: JSON.stringify(value) }));
  }
  clear(operation:string) {
    this.beforeWrite();
    typedRun(this.db, dbSql.deleteFrom("lifecycle_reuse_pending").where("operation_id", "=", operation));
  }
  layout(operation:string,value:unknown) {
    this.beforeWrite();
    typedRun(this.db, dbSql.insertInto("lifecycle_reuse_layouts")
      .values({ operation_id: operation, value_json: JSON.stringify(value) })
      .onConflict(oc => oc.column("operation_id").doUpdateSet(eb => ({ value_json: eb.ref("excluded.value_json") }))));
  }
  bind(digest:string,operation:string) {
    this.beforeWrite();
    typedRun(this.db, dbSql.insertInto("lifecycle_reuse_owners")
      .values({ registration_digest: digest, operation_id: operation })
      .onConflict(oc => oc.column("registration_digest").doUpdateSet(eb => ({ operation_id: eb.ref("excluded.operation_id") }))));
  }
  release(digest:string,operation:string) {
    this.beforeWrite();
    if (!typedRun(this.db, dbSql.deleteFrom("lifecycle_reuse_owners")
      .where("registration_digest", "=", digest).where("operation_id", "=", operation)).changes)
      throw Error("Reuse ownership changed");
  }
  reject(hash:string,plan:string,reason:string,at:string) {
    this.beforeWrite();
    typedRun(this.db, dbSql.insertInto("lifecycle_reuse_defects").orIgnore()
      .values({ candidate_hash: hash, plan_id: plan, reason, observed_at: at }));
  }
}
