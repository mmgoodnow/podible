import type { Database } from "bun:sqlite";
import { z } from "zod";
import type { JobJournalReader } from "../worker/job-journal";

export const terminal = z.object({
  status: z.enum(["succeeded", "failed", "cancelled"]),
  error: z.string().nullable(),
  attempt_count: z.number().int().nonnegative(),
  next_run_at: z.null(),
  updated_at: z.string()
});
export const reason = z.discriminatedUnion("stage", [
  z.object({ stage: z.literal("inventory") }),
  z.object({ stage: z.literal("metainfo"), httpStatus: z.number().int().min(100).max(599).nullable() })
]).nullable();

export function terminalHistoryReader(db: Database): JobJournalReader {
  const rows = db.query<{ run_id: string }, [string]>(`
    SELECT h.run_id,h.status,h.error,h.attempt_count,NULL AS next_run_at,h.updated_at
    FROM json_each(?) ids CROSS JOIN terminal_history h ON h.run_id=ids.value
    CROSS JOIN jobs j ON j.id=h.job_id AND j.execution_generation=h.generation AND j.type=h.type
    CROSS JOIN job_executions e ON e.job_id=j.id AND e.run_id=h.run_id`);
  const failure = db.query<{ failure_json: string | null }, [string]>(
    "SELECT failure_json FROM terminal_history WHERE run_id=?");
  return {
    read(ids) { return new Map(rows.all(JSON.stringify(ids)).map(row => [row.run_id,terminal.parse(row)])); },
    activityReuseFailure(id) {
      return reason.parse(JSON.parse(failure.get(id)?.failure_json ?? "null"));
    }
  };
}
