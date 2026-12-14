import { Database } from "bun:sqlite";
import { lstatSync, mkdirSync, rmdirSync } from "node:fs";
import { join } from "node:path";

// Only an operator with write access to the configuration directory can
// request an outage. The fence survives both app and container restarts.
export const drainedExit = 75;
export function handoffFence(directory: string) {
  const request = join(directory, ".scheduler-drain");
  const receipt = join(request, "closed");
  function present(name: string) {
    try {
      if (lstatSync(name).isDirectory()) return true;
      throw new Error("Unexpected drain marker");
    } catch (error) {
      if ((error as NodeJS.ErrnoException).code === "ENOENT") return false;
      throw error;
    }
  }
  function requested() { return present(request); }
  return {
    requested,
    begin() { mkdirSync(request, { mode: 0o700 }); },
    // Only the supervisor observes actual process exit. No receipt for a
    // forced shutdown, a crash, or a restart with a pre-existing request.
    exited(code: number) {
      if (code !== drainedExit || !requested()) return;
      mkdirSync(receipt, { mode: 0o700 });
    },
    status() {
      return !requested() ? "open" : present(receipt) ? "closed" : "unconfirmed";
    },
    resume() {
      if (!requested()) throw new Error("No drain requested");
      if (present(receipt)) rmdirSync(receipt);
      rmdirSync(request);
    },
  };
}

// Advisory while workers run. Check again after the last writer exits, and
// independently validate the frozen backups in the offline converter.
export function drainBlocker(db: Database, journal: string | null) {
  if (db.query("SELECT 1 FROM job_commands LIMIT 1").get()) return "commands";
  if (db.query("SELECT 1 FROM operations WHERE status='running' OR (id LIKE 'job:%' AND status IN ('waiting','ready')) LIMIT 1").get())
    return "operations";
  if (db.query(`SELECT 1 FROM movie_publications UNION ALL SELECT 1 FROM tv_publications
    UNION ALL SELECT 1 FROM retention_evictions WHERE finished_at IS NULL
    UNION ALL SELECT 1 FROM tv_retention_evictions WHERE finished_at IS NULL LIMIT 1`).get()) return "publication or cleanup";
  if (journal) {
    using history = new Database(journal, { readonly: true });
    if (history.query("SELECT 1 FROM workflow_runs WHERE status IS NULL OR status NOT IN ('completed','failed','cancelled') LIMIT 1").get())
      return "journal";
  }
  return null;
}
