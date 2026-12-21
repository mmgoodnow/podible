import { dbSql, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { withdrawalCommands, type Resume, type WithdrawalPlan } from "@podible/engine/demand";
import { AttemptStore } from "@podible/lifecycle/store";
import type { AdmissionJob } from "./admission-evidence";
import type { JobName } from "../../job-types";
import { executionJoin } from "../execution-link";
import { reservationWriter, writerFields, type WriterEvidence } from "./job-links";

type Binding = {
  job: JobName | ((reason: string) => JobName);
  matches: (attempt: string, command: unknown, reason: string, key: string | null, writer:number) => boolean;
};

export type WithdrawalService = {
  ownership: Binding;
  repair?: () => void;
};

// The caller holds the request transaction. Check every writer before
// redirecting any of them: a mutable job link alone isn't proof of ownership.
export function applyWithdrawal(db: Database, jobs: {
  resumeWriters(actions: readonly Resume[]): void;
  cancelAcquisition(id: number): void;
  createJob(input: AdmissionJob): { id: number };
}, plan: WithdrawalPlan, service: WithdrawalService) {
  if (!db.inTransaction) throw new Error("Expected withdrawal transaction");
  const commands = withdrawalCommands(plan, attempt => {
    const binding = service.ownership;
    const rows = typedAll(db, sql<WriterEvidence & { id:number; outputs:number; payload_json:string|null; reason:string; dedupe_key:string|null }>`
      SELECT j.id,j.payload_json,j.dedupe_key,a.reason,
        EXISTS(SELECT 1 FROM lifecycle_contributions c WHERE c.job_id=j.id AND c.purpose<>'history') AS outputs,
        ${sql.raw(writerFields(db))} FROM jobs j
      JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id AND a.status='open' ${sql.raw(executionJoin)}
      WHERE j.acquisition_id=${attempt} AND j.release_id IS NULL LIMIT 2`);
    const row = rows[0];
    if (rows.length !== 1 || !row || !row.payload_json ||
        row.kind !== (typeof binding.job === "function" ? binding.job(row.reason) : binding.job) ||
        !binding.matches(attempt,JSON.parse(row.payload_json),row.reason,row.dedupe_key,row.id))
      throw new Error("Invalid withdrawal writer");
    const pendingOutputs = !!row.outputs && row.stage !== "register";
    if (pendingOutputs) row.effect = 1;
    return { ...reservationWriter(db,row.id,attempt,row), pendingOutputs };
  });
  jobs.resumeWriters(commands.resume);
  for (const id of commands.cancel) jobs.cancelAcquisition(id);
  const attempts = new AttemptStore(db);
  const at = new Date().toISOString();
  for (const id of commands.close) attempts.finish(id,at,"cancelled");
  if (commands.repair) service.repair?.();
  if (commands.reviewAt === null) return null;
  const works = typedAll(db, dbSql.selectFrom("lifecycle_items").distinct().select("work_id as work")
    .where(sql<boolean>`id IN (SELECT value FROM json_each(${JSON.stringify(plan.released)}))`));
  if (works.length !== 1) throw Error("Ambiguous withdrawal scope");
  const operationId = crypto.randomUUID();
  return jobs.createJob({type:"torrent_stewardship_collect",payload:{operationId},
    idempotencyKey:"retirement:"+operationId+":"+works[0]!.work,
    nextRunAt:new Date(commands.reviewAt).toISOString()}).id;
}
