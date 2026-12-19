import type { Database } from "bun:sqlite";
import { z } from "zod";

const receipt = z.looseObject({
  outcome:z.enum(["evicted","superseded"]),
  present:z.array(z.string().uuid()),
  absent:z.array(z.string().uuid()),
});
const membership = z.object({files:z.array(z.object({id:z.string().uuid()})).min(1)});

export function removalResult(plan:unknown, value:unknown) {
  const {files} = membership.parse(plan);
  const result = receipt.parse(value);
  const remaining = new Set(files.map(file => file.id));
  if (files.length !== remaining.size || (result.outcome === "evicted" && result.present.length) ||
      [...result.present,...result.absent].some(id => !remaining.delete(id)) || remaining.size)
    throw new Error("Cleanup evidence must partition the exact planned file identities");
  return result;
}

export type RemovalResult = ReturnType<typeof removalResult>;

type Resource = { namespace:string; id:string };
type Plan = { id:string; createdAt:string; device:string };
export type EvictionRow = {
  id:string;
  namespace:string; resource_id:string; job_id:number; plan_json:string;
  created_at:string; finished_at:string|null; result_json:string|null;
};

export function installEvictions(db:Database) {
  db.exec(`
    CREATE TABLE IF NOT EXISTS lifecycle_evictions (
      id TEXT PRIMARY KEY,
      namespace TEXT NOT NULL,
      resource_id TEXT NOT NULL,
      plan_json TEXT NOT NULL,
      job_id INTEGER NOT NULL,
      created_at TEXT NOT NULL,
      finished_at TEXT,
      result_json TEXT
    ) STRICT;
    CREATE INDEX IF NOT EXISTS lifecycle_evictions_job ON lifecycle_evictions(job_id,id);
    CREATE INDEX IF NOT EXISTS lifecycle_evictions_resource ON lifecycle_evictions(namespace,resource_id,finished_at);
    CREATE TRIGGER IF NOT EXISTS lifecycle_eviction_plan_immutable
      BEFORE UPDATE OF id,namespace,resource_id,plan_json,job_id,created_at ON lifecycle_evictions
      BEGIN SELECT RAISE(ABORT,'Retention eviction plan is immutable'); END;
  `);
}

export class EvictionStore {
  constructor(private db:Database) {}

  forJob(job:number) {
    return this.db.query<Pick<EvictionRow,"id"|"namespace">,[number]>(
      "SELECT id,namespace FROM lifecycle_evictions WHERE job_id=? ORDER BY created_at,id").all(job);
  }

  completed(key:Resource) {
    return this.db.query<Pick<EvictionRow,"plan_json"|"result_json">,[string,string]>(`
      SELECT plan_json,result_json FROM lifecycle_evictions
      WHERE namespace=? AND resource_id=? AND finished_at IS NOT NULL`).all(key.namespace,key.id);
  }

  pending(device:string) {
    return !!this.db.query(`SELECT 1 FROM lifecycle_evictions
      WHERE finished_at IS NULL AND (json_extract(plan_json,'$.device')=? OR
        json_type(plan_json,'$.device') IS NOT 'text' OR json_extract(plan_json,'$.device')='')
      LIMIT 1`).get(device);
  }

  read<P extends Plan>(id:string, schema:{parse(value:unknown):P}, resource:(plan:P)=>Resource) {
    const row = this.db.query<EvictionRow,[string]>("SELECT * FROM lifecycle_evictions WHERE id=?").get(id);
    if (!row) return null;
    const plan = schema.parse(JSON.parse(row.plan_json));
    const key = resource(plan);
    if (plan.id!==id || plan.createdAt!==row.created_at || row.namespace!==key.namespace || row.resource_id!==key.id)
      throw new Error("Cleanup plan does not match its reservation");
    if ((row.finished_at === null) !== (row.result_json === null)) throw new Error("Incomplete cleanup result");
    return {id,plan,jobId:row.job_id,finishedAt:row.finished_at,
      result:row.result_json===null ? null : removalResult(plan,JSON.parse(row.result_json))};
  }

  reserve(key:Resource, plan:Plan, jobId:number) {
    if (!this.db.inTransaction || !Number.isSafeInteger(jobId) || jobId<1 || !plan.device)
      throw new Error("Invalid cleanup reservation");
    this.insert({id:plan.id,namespace:key.namespace,resource_id:key.id,plan_json:JSON.stringify(plan),
      job_id:jobId,created_at:plan.createdAt,finished_at:null,result_json:null});
  }

  // Preserve serialized evidence verbatim when importing an existing journal.
  insert(row:EvictionRow) {
    if (!this.db.inTransaction) throw new Error("Cleanup import requires a transaction");
    if (row.result_json !== null) removalResult(JSON.parse(row.plan_json),JSON.parse(row.result_json));
    this.db.run(`INSERT INTO lifecycle_evictions(id,namespace,resource_id,plan_json,job_id,created_at,finished_at,result_json)
      VALUES(?,?,?,?,?,?,?,?)`,[row.id,row.namespace,row.resource_id,row.plan_json,row.job_id,row.created_at,row.finished_at,row.result_json]);
  }

  finish(id:string, evidence:
    | (RemovalResult & {outcome:"evicted"})
    | {outcome:"superseded";present:string[];absent:string[];restore(present:string[]):Record<string,unknown>}
  ) {
    if (!this.db.inTransaction) throw new Error("Cleanup requires a transaction");
    const row = this.db.query<Pick<EvictionRow,"finished_at"|"plan_json">,[string]>(
      "SELECT finished_at,plan_json FROM lifecycle_evictions WHERE id=?").get(id);
    if (!row) throw new Error("Missing cleanup reservation");
    if (row.finished_at !== null) {
      if (evidence.outcome === "superseded") return;
      throw new Error("Already completed cleanup reservation");
    }
    const {outcome,present,absent} = removalResult(JSON.parse(row.plan_json),evidence);
    const details = evidence.outcome === "superseded" ? evidence.restore([...present]) : evidence;
    if (this.db.run(`UPDATE lifecycle_evictions SET finished_at=?,result_json=?
      WHERE id=? AND finished_at IS NULL`,[new Date().toISOString(),JSON.stringify({...details,outcome,present,absent}),id]).changes!==1)
      throw new Error("Missing or completed cleanup reservation");
  }
}
