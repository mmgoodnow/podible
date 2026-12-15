import type { Database } from "bun:sqlite";
import { metricsWork } from "../db/operation-jobs";
import { usesLifecycle } from "../db/lifecycle/installation";
import { dispatch } from "../media/reuse-command";

// Advisory while workers run. Check again after the last writer exits, and
// independently validate the frozen backups in the offline converter.
export function drainBlocker(db: Database) {
  if (db.query("SELECT 1 FROM job_commands LIMIT 1").get()) return "commands";
  // Draining suspends observations, so nobody will reclaim a dead sampler.
  // Only one row can be that clock; a second candidate always blocks.
  const pending = db.query<{ id: string; kind: string; stage: string; input_json: string; due_ms: number }, [string]>(`
    SELECT id,kind,stage,input_json,due_ms FROM operations WHERE status='running'
    OR ((id LIKE 'job:%' OR kind=?) AND status IN ('waiting','ready')) LIMIT 2`).all(dispatch.kind);
  if (pending.some(row => row.kind !== metricsWork.kind || !metricsWork.accepts(row) || row.due_ms > Date.now()))
    return "operations";
  const pendingPublications = usesLifecycle(db)
    ? "SELECT 1 FROM lifecycle_publication_intents UNION ALL SELECT 1 FROM lifecycle_publications WHERE status='staged'"
    : "SELECT 1 FROM movie_publications UNION ALL SELECT 1 FROM tv_publications";
  if (db.query(`${pendingPublications}
    UNION ALL SELECT 1 FROM retention_evictions WHERE finished_at IS NULL
    UNION ALL SELECT 1 FROM tv_retention_evictions WHERE finished_at IS NULL LIMIT 1`).get()) return "publication or cleanup";
  return null;
}
