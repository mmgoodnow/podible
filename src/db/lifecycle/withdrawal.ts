import type { Database } from "bun:sqlite";
import { withdrawalCommands, type WithdrawalPlan } from "@podible/engine/demand";
import { AttemptStore } from "@podible/lifecycle/store";
import type { JobStore } from "../job-store";
import type { JobName } from "../../job-types";
import { reservationWriter } from "./job-links";

type Binding = {
  job: JobName;
  matches: (attempt: string, command: unknown, reason: string, key: string | null) => boolean;
  decision?: (attempt: string) => string | null;
};

export type WithdrawalService = {
  ownership: Binding | { cooperative: (attempt: string) => { observers: number[]; failedAdds: number[] } };
  repair?: () => void;
  review?: (at: number) => number;
};

// The caller holds the request transaction. Check every writer before
// redirecting any of them: a mutable job link alone isn't proof of ownership.
export function applyWithdrawal(db: Database, jobs: Pick<JobStore,"resumeWriters"|"cancelAcquisition">,
  plan: WithdrawalPlan, service: WithdrawalService) {
  if (!db.inTransaction) throw new Error("Expected withdrawal transaction");
  const decisions = new Map<number,string | null>();
  const commands = withdrawalCommands(plan, attempt => {
    const binding = service.ownership;
    if ("cooperative" in binding) return { control: "cooperative", ...binding.cooperative(attempt) };
    const rows = db.query<{ id:number; type:string; payload_json:string|null; reason:string; dedupe_key:string|null },[string]>(`
      SELECT j.id,j.type,j.payload_json,j.dedupe_key,a.reason FROM jobs j
      JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id AND a.status='open'
      WHERE j.acquisition_id=? LIMIT 2`).all(attempt);
    const row = rows[0];
    if (rows.length !== 1 || !row || row.type !== binding.job || !row.payload_json ||
        !binding.matches(attempt,JSON.parse(row.payload_json),row.reason,row.dedupe_key))
      throw new Error("Invalid withdrawal writer");
    const decision = binding.decision?.(attempt) ?? null;
    decisions.set(row.id,decision);
    return { control: "exclusive", writer: reservationWriter(db,row.id,attempt,{decision}) };
  });
  jobs.resumeWriters(commands.resume);
  for (const id of commands.cancel) jobs.cancelAcquisition(id,decisions.get(id));
  const attempts = new AttemptStore(db);
  const at = new Date().toISOString();
  for (const id of commands.close) attempts.finish(id,at,"cancelled");
  if (commands.repair) service.repair?.();
  return commands.reviewAt === null ? null : service.review?.(commands.reviewAt) ?? null;
}
