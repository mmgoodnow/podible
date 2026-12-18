import type { Database } from "bun:sqlite";

type Resource = { namespace:string; id:string };
type Plan = { id:string; createdAt:string; device:string };
type Row = {
  namespace:string; resource_id:string; job_id:number; plan_json:string;
  created_at:string; finished_at:string|null; result_json:string|null;
};

// All removal plans reserve the same physical device regardless of which
// catalog supplied the selection. The owning transaction also retires its view.
export class EvictionJournal {
  constructor(private db:Database) {}

  pending(device:string) {
    return !!this.db.query(`SELECT 1 FROM retention_evictions
      WHERE finished_at IS NULL AND (json_extract(plan_json,'$.device')=? OR
        json_type(plan_json,'$.device') IS NOT 'text' OR json_extract(plan_json,'$.device')='')
      LIMIT 1`).get(device);
  }

  read<P extends Plan>(id:string, schema:{parse(value:unknown):P}, resource:(plan:P)=>Resource) {
    const row = this.db.query<Row,[string]>("SELECT * FROM retention_evictions WHERE id=?").get(id);
    if (!row) return null;
    const plan = schema.parse(JSON.parse(row.plan_json));
    const key = resource(plan);
    if (plan.id!==id || plan.createdAt!==row.created_at || row.namespace!==key.namespace || row.resource_id!==key.id)
      throw new Error("Cleanup plan does not match its reservation");
    return {id,plan,jobId:row.job_id,finishedAt:row.finished_at,
      result:row.result_json===null ? null : JSON.parse(row.result_json) as unknown};
  }

  reserve(key:Resource, plan:Plan, jobId:number) {
    if (!this.db.inTransaction || !Number.isSafeInteger(jobId) || jobId<1 || !plan.device)
      throw new Error("Invalid cleanup reservation");
    this.db.run(`INSERT INTO retention_evictions(id,namespace,resource_id,plan_json,job_id,created_at)
      VALUES(?,?,?,?,?,?)`,[plan.id,key.namespace,key.id,JSON.stringify(plan),jobId,plan.createdAt]);
  }

  finish(id:string, result:unknown) {
    if (!this.db.inTransaction || this.db.run(`UPDATE retention_evictions SET finished_at=?,result_json=?
      WHERE id=? AND finished_at IS NULL`,[new Date().toISOString(),JSON.stringify(result),id]).changes!==1)
      throw new Error("Missing or completed cleanup reservation");
  }
}
