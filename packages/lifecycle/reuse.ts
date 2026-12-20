import type { Database } from "bun:sqlite";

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
    const result = this.db.query(`INSERT INTO lifecycle_reuse_operations(operation_id,value_json,updated_at) VALUES(?,?,?)
      ON CONFLICT(operation_id) DO UPDATE SET value_json=excluded.value_json, updated_at=excluded.updated_at
      WHERE lifecycle_reuse_operations.job_id=excluded.job_id
        AND lifecycle_reuse_operations.value_json->>'$.commandHash'=excluded.value_json->>'$.commandHash'`)
      .run(value.command.operationId,JSON.stringify(value),new Date().toISOString());
    if (!result.changes) throw Error("Reuse operation UUID belongs to another command");
  }
  plan(operation:string,value:unknown) {
    this.beforeWrite();
    this.db.query(`INSERT INTO lifecycle_reuse_plans VALUES(?,?,?)
      ON CONFLICT(operation_id) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at`)
      .run(operation,JSON.stringify(value),new Date().toISOString());
  }
  pending(operation:string,value:unknown) {
    this.beforeWrite();
    this.db.run("INSERT INTO lifecycle_reuse_pending VALUES(?,?)",[operation,JSON.stringify(value)]);
  }
  clear(operation:string) {
    this.beforeWrite();
    this.db.run("DELETE FROM lifecycle_reuse_pending WHERE operation_id=?",[operation]);
  }
  layout(operation:string,value:unknown) {
    this.beforeWrite();
    this.db.run("INSERT INTO lifecycle_reuse_layouts VALUES(?,?) ON CONFLICT(operation_id) DO UPDATE SET value_json=excluded.value_json",[operation,JSON.stringify(value)]);
  }
  bind(digest:string,operation:string) {
    this.beforeWrite();
    this.db.run("INSERT INTO lifecycle_reuse_owners VALUES(?,?) ON CONFLICT(registration_digest) DO UPDATE SET operation_id=excluded.operation_id",[digest,operation]);
  }
  release(digest:string,operation:string) {
    this.beforeWrite();
    if (!this.db.run("DELETE FROM lifecycle_reuse_owners WHERE registration_digest=? AND operation_id=?",[digest,operation]).changes)
      throw Error("Reuse ownership changed");
  }
  reject(hash:string,plan:string,reason:string,at:string) {
    this.beforeWrite();
    this.db.run("INSERT OR IGNORE INTO lifecycle_reuse_defects VALUES(?,?,?,?)",[hash,plan,reason,at]);
  }
}
