import type { Database } from "bun:sqlite";
import { fileManifest, VersionStore } from "@podible/lifecycle/store";
import { executionJoin, liveExecution } from "../execution-link";

type Resource = { namespace:string; id:string };
type Plan = { id:string; createdAt:string; device:string };
type Row = {
  namespace:string; resource_id:string; job_id:number; plan_json:string;
  created_at:string; finished_at:string|null; result_json:string|null;
};

// Retaining version history must not make an evicted file readable again.
// A superseding request can restore the edition only if every part survived.
export const hiddenVersions = `SELECT plan_json ->> '$.version' FROM retention_evictions
  WHERE namespace='item' AND plan_json ->> '$.version' IS NOT NULL
    AND (finished_at IS NULL OR result_json ->> '$.restored' IS NOT 1)`;

// All removal plans reserve the same physical device regardless of which
// catalog supplied the selection. The owning transaction also retires its view.
export class EvictionJournal {
  constructor(private db:Database) {}

  editions(after=0) {
    return this.db.query<{id:number;book:number;item:string;version:string;publisher:string|null;created:string},[number]>(`
      SELECT m.id,m.book_id book,p.item_id item,p.version_id version,p.publisher_id publisher,v.created_at created
      FROM manifestation_keys m JOIN lifecycle_versions v ON v.id=m.version_id
      JOIN lifecycle_publications p ON p.version_id=v.id AND p.item_id=m.kind||':'||m.book_id
      WHERE p.status='active' AND m.id>? ORDER BY m.id LIMIT 20`).all(after);
  }

  selection(item:string) {
    return this.db.query<{version:string;publisher:string|null},[string]>(
      "SELECT version_id version,publisher_id publisher FROM lifecycle_publications WHERE item_id=? AND status='active'").get(item);
  }

  bookBusy(book:number) {
    return !!this.db.query(`SELECT 1 FROM book_torrent_owners WHERE book_id=?1
      UNION ALL SELECT 1 FROM jobs j ${executionJoin}
      WHERE j.book_id=?1 AND (${liveExecution(this.db)}) IS NOT 0 LIMIT 1`).get(book);
  }

  itemPlan(job:number) {
    return this.db.query<{id:string},[number]>(
      "SELECT id FROM retention_evictions WHERE namespace='item' AND job_id=?").get(job)?.id;
  }

  // This path has no independent copy at the client. Any transfer or
  // competing inventory claim protects the whole edition.
  exclusiveFiles(item:string, version:string) {
    const live = liveExecution(this.db);
    const safe = this.db.query(`SELECT 1 FROM lifecycle_versions v
      JOIN lifecycle_version_items m ON m.version_id=v.id
      JOIN lifecycle_items i ON i.id=m.item_id
      WHERE v.id=?1 AND i.id=?2 AND v.file_manifest=${fileManifest}
      AND NOT EXISTS (SELECT 1 FROM lifecycle_version_items WHERE version_id=v.id AND item_id<>i.id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_origin_holds WHERE version_id=v.id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_version_transfers WHERE version_id=v.id)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_publications WHERE item_id=i.id AND status='staged')
      AND NOT EXISTS (SELECT 1 FROM lifecycle_acquisition_items m
        JOIN lifecycle_acquisitions a ON a.id=m.acquisition_id
        LEFT JOIN jobs j ON j.acquisition_id=a.id ${executionJoin}
        WHERE m.item_id=i.id AND m.reserved=1 AND
          CASE WHEN j.id IS NULL THEN a.finished_at IS NULL ELSE (${live}) IS NOT 0 END)
      AND NOT EXISTS (SELECT 1 FROM lifecycle_version_files f JOIN lifecycle_files l ON l.id=f.file_id
        WHERE f.version_id=v.id AND (
          EXISTS (SELECT 1 FROM lifecycle_version_files other WHERE other.file_id=l.id AND other.version_id<>v.id)
          OR EXISTS (SELECT 1 FROM lifecycle_files other WHERE other.path=l.path AND other.id<>l.id)
          OR EXISTS (SELECT 1 FROM asset_file_keys k WHERE k.inventory_id<>l.id
            AND (k.identity_path=l.path OR k.source_path=l.path))
          OR EXISTS (SELECT 1 FROM lifecycle_seed_files s WHERE s.file_id=l.id OR s.pending_file=l.id)))
      `).get(version,item);
    if (!safe) return [];
    return this.db.query<{id:string;path:string;size:number},[string]>(`
      SELECT l.id,l.path,l.size_bytes AS size FROM lifecycle_version_files f
      JOIN lifecycle_files l ON l.id=f.file_id WHERE f.version_id=? ORDER BY f.sequence,f.file_id LIMIT 21`).all(version);
  }

  select(item:string,version:string|null,publisher:string|null=null) {
    if (!this.db.inTransaction) throw new Error("Cleanup selection requires a transaction");
    new VersionStore(this.db).publish(item,version,publisher);
  }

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
