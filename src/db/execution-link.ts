import { typedGet, sql } from "@podible/database";
import type { Database } from "bun:sqlite";

// For jobs j LEFT JOIN job_executions e LEFT JOIN operations o. Startup and
// live admission must agree on the owner, including the retry generation.
export function validExecutionLink(archive: boolean) {
  const historical = archive ? `o.id IS NULL AND EXISTS (
    SELECT 1 FROM terminal_history h WHERE h.job_id=j.id AND h.type=j.type AND h.generation=j.execution_generation
      AND h.run_id=e.run_id AND h.status IN ('succeeded','failed','cancelled'))` : "0";
  return `(e.owner_token IS NULL AND e.run_id IS NOT NULL AND ((${historical}) OR (
    o.kind IS j.type AND o.id IS ('job:' || j.type || ':' || j.id || ':' || j.execution_generation)
    AND json_type(o.input_json, '$.v') IS 'integer'
    AND json_type(o.input_json, '$.jobId') IS 'integer'
    AND json_type(o.input_json, '$.generation') IS 'integer'
    AND (SELECT count(*) FROM json_each(o.input_json)) = 3
    AND json_extract(o.input_json, '$.v') IS 1
    AND json_extract(o.input_json, '$.jobId') IS j.id
    AND json_extract(o.input_json, '$.generation') IS j.execution_generation)))`;
}

export const executionJoin = `
  LEFT JOIN job_executions e ON e.job_id=j.id
  LEFT JOIN operations o ON o.id=e.run_id`;

export function liveExecution(db: Database) {
  const archive = typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE type='table' AND name='terminal_history'`);
  return `CASE WHEN NOT ${validExecutionLink(!!archive)} THEN NULL
    WHEN o.status IN ('ready','running','waiting') THEN 1 ELSE 0 END`;
}

// Superseding a writer requires positive evidence of cancellation, not
// just the absence of a running operation. Include archived executions.
export function cancelledExecution(db: Database) {
  const archived = !!typedGet(db, sql`SELECT 1 FROM sqlite_schema WHERE type='table' AND name='terminal_history'`);
  const status = archived ? `COALESCE(o.status,(SELECT h.status FROM terminal_history h
    WHERE h.job_id=j.id AND h.run_id=e.run_id AND h.generation=j.execution_generation AND h.type=j.type))` : "o.status";
  return `(${validExecutionLink(archived)} AND ${status} IS 'cancelled')`;
}
