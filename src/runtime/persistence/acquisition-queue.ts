import type { Database } from "bun:sqlite";
import type { FamilyIdentity } from "@podible/application/formats";
import { immediateTransaction, type SyncTransactionCallback } from "../../db-transaction";
import { OperationStore } from "../../db/operations";
import { dbSql, sql, typedAll, typedGet } from "@podible/database";
import { AttemptStore } from "@podible/lifecycle/store";
import { acquisitionFamily } from "../../db/lifecycle/admission-scope";
import { acquisitionWork } from "../../db/lifecycle/acquisition-schedule";
import { bookLockKey, videoLockKey } from "../../media/reuse-policy";
import { lockSetsConflict } from "@podible/operations/admission";
import { projectContinuation } from "./engine-feed-storage";

export function acquisitionQueue(db: Database, familyIdentities: readonly FamilyIdentity[], locks: Set<string>, leaseMs = acquisitionWork.leaseMs) {
  const ops = new OperationStore(db, () => {});
  const attempts = new AttemptStore(db);
  const work = { ...acquisitionWork, leaseMs };
  const familyFor = (id: string) => acquisitionFamily(db, id, familyIdentities);
  const keys = (id: string) => {
    const rows = typedAll(db, sql<{item:string;work:string;format:string}>`
      SELECT i.id AS item,i.work_id AS work,i.format FROM lifecycle_acquisition_items m
      JOIN lifecycle_items i ON i.id=m.item_id WHERE m.acquisition_id=${id} AND m.reserved=1`);
    return new Set(["acquisition:" + id, ...rows.map(row => {
      const target = Number(row.item.split(":")[1]);
      if (row.format === "audio" || row.format === "ebook") return bookLockKey(row.format, target);
      if (row.format === "movie" || row.format === "tv") return videoLockKey(row.format, target);
      return "work:" + row.work;
    })]);
  };
  return {
    transaction<T>(check: () => void, action: SyncTransactionCallback<T>) {
      return immediateTransaction(db, check, action);
    },
    pending() {
      return typedAll(db, sql<{id:string;work:string}>`
        SELECT DISTINCT a.id,i.work_id AS work FROM lifecycle_acquisitions a
        JOIN operations o ON o.id='acquisition:'||a.id AND o.kind='acquisition'
        JOIN lifecycle_acquisition_items m ON m.acquisition_id=a.id
        JOIN lifecycle_items i ON i.id=m.item_id WHERE a.status='open' AND o.status IN ('ready','waiting','running')`)
        .map(row=>({...row,family:familyFor(row.id)}));
    },
    claim() {
      if (locks.has("*")) return null;
      const due = dbSql.selectFrom("operations").select("id").where("kind","=",work.kind)
        .where("status","in",["ready","waiting","running"]).where("due_ms","<=",Date.now());
      if (!typedGet(db,due.limit(1))) return null;
      const admitted = immediateTransaction(db, () => {}, () => {
        const busy = new Set(locks);
        for (const row of typedAll(db,dbSql.selectFrom("operations").select("id")
          .where("kind","=",work.kind).where("status","=","running").where("due_ms",">",Date.now())))
          for (const key of keys(row.id.slice("acquisition:".length))) busy.add(key);
        for (const row of typedAll(db,due.orderBy("due_ms").orderBy("id"))) {
          const id = row.id.slice("acquisition:".length);
          const resources = [...keys(id)];
          if (lockSetsConflict(busy, resources)) continue;
          const family = familyFor(id);
          const claim = ops.claimIndependent(work, row.id);
          if (claim) return {id,family,claim,resources};
        }
        return null;
      });
      if (!admitted) return null;
      for (const key of admitted.resources) locks.add(key);
      return { ...admitted, release() { for (const key of admitted.resources) locks.delete(key); } };
    },
    started(id: string) {
      return !!typedGet(db,sql`SELECT 1 FROM lifecycle_engine_events WHERE acquisition_id=${id} LIMIT 1`);
    },
    finish(id: string, handoff: boolean) {
      attempts.finish(id, new Date().toISOString());
      if (handoff) projectContinuation(db, { familyIdentities }, id);
    },
  };
}
