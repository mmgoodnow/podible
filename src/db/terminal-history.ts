import { typedGet, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import type { JobReader } from "./job-status";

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

export function terminalHistoryReader(db: Database): JobReader {
  const rows = (ids: readonly string[]) => typedAll(db, sql<{ run_id: string }>`
    SELECT h.run_id,h.status,h.error,h.attempt_count,NULL AS next_run_at,h.updated_at
    FROM json_each(${JSON.stringify(ids)}) ids CROSS JOIN terminal_history h ON h.run_id=ids.value
    CROSS JOIN jobs j ON j.id=h.job_id AND j.execution_generation=h.generation AND j.type=h.type
    CROSS JOIN job_executions e ON e.job_id=j.id AND e.run_id=h.run_id`);
  const failure = (id: string) => typedGet(db, sql<{ failure_json: string | null }>`SELECT failure_json FROM terminal_history WHERE run_id=${id}`);
  return {
    read(ids) { return new Map(rows(ids).map(row => [row.run_id,terminal.parse(row)])); },
    activityReuseFailure(id) {
      return reason.parse(JSON.parse(failure(id)?.failure_json ?? "null"));
    }
  };
}
