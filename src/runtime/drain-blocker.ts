import type { Database } from "bun:sqlite";
import { dispatch } from "../media/reuse-command";
import { journalHasUnfinishedWork } from "../worker/job-journal";

// Advisory while workers run. Check again after the last writer exits, and
// independently validate the frozen backups in the offline converter.
export function drainBlocker(db: Database, journal: string | null) {
  if (db.query("SELECT 1 FROM job_commands LIMIT 1").get()) return "commands";
  if (db.query(`SELECT 1 FROM operations WHERE status='running'
    OR ((id LIKE 'job:%' OR kind=?) AND status IN ('waiting','ready')) LIMIT 1`).get(dispatch.kind))
    return "operations";
  if (db.query(`SELECT 1 FROM movie_publications UNION ALL SELECT 1 FROM tv_publications
    UNION ALL SELECT 1 FROM retention_evictions WHERE finished_at IS NULL
    UNION ALL SELECT 1 FROM tv_retention_evictions WHERE finished_at IS NULL LIMIT 1`).get()) return "publication or cleanup";
  if (journal && journalHasUnfinishedWork(journal)) return "journal";
  return null;
}
