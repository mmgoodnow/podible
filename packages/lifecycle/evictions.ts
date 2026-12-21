import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedGet, typedRun, sql } from "@podible/database";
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
  constructor(private db:Database, private readonly beforeWrite: () => void = () => {}) {}

  forJob(job:number) {
    return typedAll(this.db, dbSql.selectFrom("lifecycle_evictions").select(["id", "namespace"])
      .where("job_id", "=", job).orderBy("created_at").orderBy("id"));
  }

  completed(key:Resource) {
    return typedAll(this.db, dbSql.selectFrom("lifecycle_evictions").select(["plan_json", "result_json"])
      .where("namespace", "=", key.namespace).where("resource_id", "=", key.id).where("finished_at", "is not", null));
  }

  pending(device:string) {
    return !!typedGet(this.db, dbSql.selectFrom("lifecycle_evictions").select("id")
      .where("finished_at", "is", null).where(sql<boolean>`(json_extract(plan_json,'$.device')=${device} OR
        json_type(plan_json,'$.device') IS NOT 'text' OR json_extract(plan_json,'$.device')='')`).limit(1));
  }

  read<P extends Plan>(id:string, schema:{parse(value:unknown):P}, resource:(plan:P)=>Resource) {
    const row = typedGet(this.db, dbSql.selectFrom("lifecycle_evictions").selectAll().where("id", "=", id));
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
    this.beforeWrite();
    typedRun(this.db, dbSql.insertInto("lifecycle_evictions").values({
      id: plan.id, namespace: key.namespace, resource_id: key.id, plan_json: JSON.stringify(plan),
      job_id: jobId, created_at: plan.createdAt,
    }));
  }

  finish(id:string, evidence:
    | (RemovalResult & {outcome:"evicted"})
    | {outcome:"superseded";present:string[];absent:string[];restore(present:string[]):Record<string,unknown>}
  ) {
    if (!this.db.inTransaction) throw new Error("Cleanup requires a transaction");
    this.beforeWrite();
    const row = typedGet(this.db, dbSql.selectFrom("lifecycle_evictions")
      .select(["finished_at", "plan_json"]).where("id", "=", id));
    if (!row) throw new Error("Missing cleanup reservation");
    if (row.finished_at !== null) {
      if (evidence.outcome === "superseded") return;
      throw new Error("Already completed cleanup reservation");
    }
    const {outcome,present,absent} = removalResult(JSON.parse(row.plan_json),evidence);
    const details = evidence.outcome === "superseded" ? evidence.restore([...present]) : evidence;
    if (typedRun(this.db, dbSql.updateTable("lifecycle_evictions").set({
      finished_at: new Date().toISOString(), result_json: JSON.stringify({...details,outcome,present,absent}),
    }).where("id", "=", id).where("finished_at", "is", null)).changes !== 1)
      throw new Error("Missing or completed cleanup reservation");
  }
}
