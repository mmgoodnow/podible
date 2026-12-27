import type { Database } from "bun:sqlite";
import { dbSql, typedAll, typedGet, sql } from "@podible/database";
import { withdrawalCommands, type WithdrawalPlan } from "@podible/engine/demand";
import { AttemptStore, reservationManifest } from "@podible/lifecycle/store";
import { pendingWrite } from "./reservations";
import { acquisitionWork, scheduleAcquisition } from "./acquisition-schedule";
import { OperationStore, type ScheduleInput } from "../operations";

export type WithdrawalService = { repair?: () => void };

// Every live acquisition is admitted with its own operation. Require both
// the original request grant and a matching operation before making changes.
export function applyWithdrawal(db: Database, store: {
  schedule(input: ScheduleInput): {id:number};
}, plan: WithdrawalPlan, service: WithdrawalService) {
  if (!db.inTransaction) throw Error("Expected withdrawal transaction");
  const ops = new OperationStore(db, () => {});
  const attempts = new AttemptStore(db);
  const commands = withdrawalCommands<string>(plan, attempt => {
    const execution = ops.get("acquisition:"+attempt);
    const row = typedGet(db, sql<{pending:number}>`
      SELECT ${pendingWrite} AS pending
      FROM lifecycle_acquisitions a WHERE a.id=${attempt} AND a.status='open'
        AND a.authority='request' AND a.reservation_manifest IS ${sql.raw(reservationManifest)}`);
    if (!row || !execution || !acquisitionWork.accepts(execution) ||
        execution.status==="done" || execution.status==="cancelled")
      throw Error("Invalid withdrawal writer");
    const proof = attempts.reservation(attempt);
    if (plan.cancel.has(attempt) && (proof.wanted || proof.uncertain)) throw Error("Stale withdrawal");
    const pending = !!row.pending || proof.stagedWrites;
    return {id:attempt,state:execution.status==="failed" ? "failed" : "live",
      outstanding:pending,pendingOutputs:pending};
  });
  for (const {id} of commands.resume) scheduleAcquisition(db,id);
  for (const id of commands.cancel) {
    if (!ops.cancel("acquisition:"+id) && ops.get("acquisition:"+id)?.status!=="failed")
      throw Error("Invalid withdrawal writer");
  }
  const at = new Date().toISOString();
  for (const id of commands.close) attempts.finish(id,at,"cancelled");
  if (commands.repair) service.repair?.();
  if (commands.reviewAt === null) return null;
  const works = typedAll(db, dbSql.selectFrom("lifecycle_items").distinct().select("work_id as work")
    .where(sql<boolean>`id IN (SELECT value FROM json_each(${JSON.stringify(plan.released)}))`));
  if (works.length !== 1) throw Error("Ambiguous withdrawal scope");
  const operationId = crypto.randomUUID();
  return store.schedule({type:"torrent_stewardship_collect",payload:{operationId},
    idempotencyKey:"retirement:"+operationId+":"+works[0]!.work,
    nextRunAt:new Date(commands.reviewAt).toISOString()}).id;
}
