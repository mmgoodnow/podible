import type { Database } from "bun:sqlite";
import type { FamilyIdentity } from "@podible/application/formats";
import { immediateTransaction, type SyncTransactionCallback } from "../../db-transaction";
import type { IndependentWork } from "../../db/operations";
import { sql, typedAll, typedGet } from "@podible/database";
import { AttemptStore } from "@podible/lifecycle/store";
import { acquisitionFamily } from "../../db/lifecycle/admission-scope";
import { acquisitionWork, reuseWork } from "../../db/lifecycle/acquisition-schedule";
import { targetLock } from "../../media/reuse-policy";
import { crossSeed } from "./transfers";
import { pendingFeedOwners, projectContinuation } from "./engine-feed-storage";

type Operation = Parameters<IndependentWork["accepts"]>[0];
export type Work = { kind: "acquisition", id: string, family: FamilyIdentity } | { kind: "reuse", id: string };

export const lifecycleKinds = [acquisitionWork.kind, reuseWork.kind];

export function foregroundOwners(db: Database, rows: readonly (Operation & { due_ms: number })[], now: number) {
  return pendingFeedOwners(db, rows.flatMap(row => row.kind === acquisitionWork.kind && row.due_ms <= now
    ? [row.id.slice(row.kind.length + 1)] : []));
}

// Registrations project durable identity, capacity and resources. This
// adapter does not inspect competitors or acquire a lease.
export function lifecycleRegistration(db: Database, families: readonly FamilyIdentity[], row: Operation, foreground: ReadonlySet<string>) {
  const policy = row.kind === acquisitionWork.kind ? acquisitionWork :
    row.kind === reuseWork.kind ? reuseWork : undefined;
  if (!policy) return;
  if (!policy.accepts(row)) throw Error("Invalid independent operation");
  const id = row.id.slice(row.kind.length + 1);
  const reuse = policy === reuseWork;
  return {
    policy, reuse,
    foreground: !reuse && foreground.has(id),
    get resources() {
      if (reuse) {
        const command = crossSeed(db).seedReceipt(id)?.command;
        if (!command) throw Error("Missing reuse operation");
        return ["grant" in command ? "work:" + command.grant.workId : targetLock(command.scope)];
      }
      const members = typedAll(db, sql<{item:string;work:string;format:string}>`
        SELECT i.id AS item,i.work_id AS work,i.format FROM lifecycle_acquisition_items m
        JOIN lifecycle_items i ON i.id=m.item_id WHERE m.acquisition_id=${id} AND m.reserved=1`);
      return [...new Set(members.map(r => targetLock(r)))];
    },
    get work(): Work {
      return reuse ? { kind: "reuse", id } :
        { kind: "acquisition", id, family: acquisitionFamily(db, id, families) };
    },
  };
}

export function lifecycleOperations(db: Database, familyIdentities: readonly FamilyIdentity[]) {
  const attempts = new AttemptStore(db);
  const familyFor = (id: string) => acquisitionFamily(db, id, familyIdentities);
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
    started(id: string) {
      return !!typedGet(db,sql`SELECT 1 FROM lifecycle_engine_events WHERE acquisition_id=${id} LIMIT 1`);
    },
    finish(id: string, handoff: boolean) {
      attempts.finish(id, new Date().toISOString());
      if (handoff) projectContinuation(db, { familyIdentities }, id);
    },
  };
}
