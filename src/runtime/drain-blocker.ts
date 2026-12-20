import { dbSql, typedGet, typedAll, sql } from "@podible/database";
import type { Database } from "bun:sqlite";
import { metricsWork } from "../db/operation-jobs";
import { dispatch } from "@podible/application/reuse-command";

// Advisory while workers run. Check again after the last writer exits.
export function drainBlocker(db: Database) {
  if (typedGet(db, dbSql.selectFrom("job_commands").select("job_id").limit(1))) return "commands";
  // Draining suspends observations, so nobody will reclaim a dead sampler.
  // Only one row can be that clock; a second candidate always blocks.
  const pending = typedAll(db, dbSql.selectFrom("operations").select(["id", "kind", "stage", "input_json", "due_ms"])
    .where(eb => eb.or([eb("status", "=", "running"), eb.and([
      eb.or([eb("id", "like", "job:%"), eb("kind", "=", dispatch.kind)]),
      eb("status", "in", ["waiting", "ready"]),
    ])])).limit(2));
  if (pending.some(row => row.kind !== metricsWork.kind || !metricsWork.accepts(row) || row.due_ms > Date.now()))
    return "operations";
  const pendingPublications = "SELECT 1 FROM lifecycle_publication_intents UNION ALL SELECT 1 FROM lifecycle_publications WHERE status='staged'";
  if (typedGet(db, sql`${sql.raw(pendingPublications)}
    UNION ALL SELECT 1 FROM lifecycle_evictions WHERE finished_at IS NULL LIMIT 1`)) return "publication or cleanup";
  return null;
}
