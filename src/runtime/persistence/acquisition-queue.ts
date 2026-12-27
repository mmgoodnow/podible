import type { Database } from "bun:sqlite";
import type { FamilyIdentity } from "@podible/application/formats";
import { immediateTransaction, type SyncTransactionCallback } from "../../db-transaction";
import { OperationStore } from "../../db/operations";
import { dbSql, sql, typedAll, typedGet } from "@podible/database";
import { AttemptStore } from "@podible/lifecycle/store";
import { acquisitionFamily } from "../../db/lifecycle/admission-scope";
import { acquisitionWork, reuseWork } from "../../db/lifecycle/acquisition-schedule";
import { targetLock } from "../../media/reuse-policy";
import { crossSeed } from "./transfers";
import { lockSetsConflict } from "@podible/operations/admission";
import { projectContinuation } from "./engine-feed-storage";

type Operation = { id: string, kind: string };
type Work = { kind: "acquisition", id: string, family: FamilyIdentity } | { kind: "reuse", id: string };

export function acquisitionQueue(db: Database, familyIdentities: readonly FamilyIdentity[], locks: Set<string>, leaseMs = acquisitionWork.leaseMs) {
  const ops = new OperationStore(db, () => {});
  const attempts = new AttemptStore(db);
  const kinds = [acquisitionWork.kind, reuseWork.kind];
  const familyFor = (id: string) => acquisitionFamily(db, id, familyIdentities);
  function describe(row: Operation) {
    const id = row.id.slice(row.kind.length + 1);
    if (row.kind === "reuse") {
      const command = crossSeed(db).seedReceipt(id)?.command;
      if (!command) throw Error("Missing reuse operation");
      const key = "grant" in command ? "work:" + command.grant.workId :
        targetLock(command.scope);
      return { id, resources: [row.id, key], policy: reuseWork };
    }
    const rows = typedAll(db, sql<{item:string;work:string;format:string}>`
      SELECT i.id AS item,i.work_id AS work,i.format FROM lifecycle_acquisition_items m
      JOIN lifecycle_items i ON i.id=m.item_id WHERE m.acquisition_id=${id} AND m.reserved=1`);
    const resources = new Set([row.id, ...rows.map(r => targetLock(r))]);
    return { id, resources: [...resources], policy: acquisitionWork };
  }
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
      const operations = dbSql.selectFrom("operations").select(["id", "kind"]).where("kind", "in", kinds);
      const now = Date.now();
      const due = operations.where("status", "in", ["ready", "waiting", "running"]).where("due_ms", "<=", now);
      if (!typedGet(db, due.limit(1))) return null;
      const admitted = immediateTransaction(db, () => {}, () => {
        // Rebuild both kinds of live ownership under the SQLite writer lock.
        // Another process has a different in-memory set, even for this target.
        const busy = new Set(locks);
        for (const row of typedAll(db, operations.where("status", "=", "running").where("due_ms", ">", now)))
          for (const key of describe(row).resources) busy.add(key);
        // A newly released item can start before background seed inspections.
        for (const row of typedAll(db, due.orderBy("kind").orderBy("due_ms").orderBy("id"))) {
          const { id, resources, policy } = describe(row);
          if (lockSetsConflict(busy, resources)) continue;
          const claim = ops.claimIndependent({ ...policy, leaseMs }, row.id);
          if (!claim) continue;
          const work: Work = row.kind === "reuse" ? { kind: "reuse", id } :
            { kind: "acquisition", id, family: familyFor(id) };
          return { work, claim, resources };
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
