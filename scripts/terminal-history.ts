import { Database } from "bun:sqlite";
import { createHash } from "node:crypto";
import { z } from "zod";
import { jobJournalReader, type JobJournalReader } from "../src/worker/job-journal";

const identity = z.object({ jobId: z.number().int().positive(), generation: z.number().int().nonnegative().default(0) });
const terminal = z.object({
  status: z.enum(["succeeded", "failed", "cancelled"]),
  error: z.string().nullable(),
  attempt_count: z.number().int().nonnegative(),
  next_run_at: z.null(),
  updated_at: z.string()
});
const reason = z.discriminatedUnion("stage", [
  z.object({ stage: z.literal("inventory") }),
  z.object({ stage: z.literal("metainfo"), httpStatus: z.number().int().min(100).max(599).nullable() })
]).nullable();

type Link = { id: number; type: string; execution_generation: number; run_id: string };
const digest = () => createHash("sha256");

// Handoff-only: history is not a dispatch queue. Never replay terminal jobs or
// copy step payloads. Compare a bounded page at a time in stable job order.
export function copyTerminalHistory(db: Database, journal: string) {
  const reader = jobJournalReader(journal, { closedSnapshot: true });
  db.exec(`CREATE TABLE terminal_history (
    job_id INTEGER PRIMARY KEY REFERENCES jobs(id),
    generation INTEGER NOT NULL, run_id TEXT NOT NULL UNIQUE, type TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('succeeded','failed','cancelled')),
    error TEXT, attempt_count INTEGER NOT NULL, updated_at TEXT NOT NULL, failure_json TEXT
  ) STRICT`);
  // Keep jobs as the outer loop. Starting from the status index sorts the
  // entire journal for every page on the Cyprus dataset.
  const page = db.query<Link & { workflow: string; input: string }, [number]>(`
    SELECT j.id,j.type,j.execution_generation,e.run_id,r.workflow,r.input FROM jobs j
    CROSS JOIN job_executions e ON e.job_id=j.id CROSS JOIN history.workflow_runs r ON r.id=e.run_id
    WHERE j.id>? AND r.status IN ('completed','failed','cancelled') ORDER BY j.id LIMIT 500`);
  const save = db.query("INSERT INTO terminal_history VALUES (?,?,?,?,?,?,?,?,?)");
  const source = digest();
  let last = 0, count = 0;
  for (;;) {
    const links = page.all(last);
    if (!links.length) break;
    const records = reader.read(links.map(l => l.run_id));
    db.transaction(() => {
      for (const link of links) {
        const input = identity.parse(JSON.parse(link.input));
        if (input.jobId !== link.id || input.generation !== link.execution_generation ||
            link.workflow !== "media-" + link.type + "-v1") throw new Error("Historical execution mismatch");
        const job = terminal.parse(records.get(link.run_id));
        const failure = link.type === "torrent_reuse" && job.status === "failed"
          ? reason.parse(reader.activityReuseFailure!(link.run_id)) : null;
        save.run(link.id,link.execution_generation,link.run_id,link.type,job.status,job.error,
          job.attempt_count,job.updated_at,failure ? JSON.stringify(failure) : null);
        source.update(JSON.stringify([link.id,link.run_id,job,failure]));
        last = link.id;
        count++;
      }
    })();
  }
  return { count, hash: source.digest("hex") };
}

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

export function verifyTerminalHistory(db: Database, expected: ReturnType<typeof copyTerminalHistory>) {
  const reader = terminalHistoryReader(db);
  const page = db.query<{ job_id: number; run_id: string; type: string }, [number]>(
    "SELECT job_id,run_id,type FROM terminal_history WHERE job_id>? ORDER BY job_id LIMIT 500");
  const target = digest();
  let count = 0, last = 0;
  for (;;) {
    const links = page.all(last);
    if (!links.length) break;
    const records = reader.read(links.map(l => l.run_id));
    for (const link of links) {
      const job = records.get(link.run_id);
      const failure = link.type === "torrent_reuse" && job?.status === "failed"
        ? reader.activityReuseFailure!(link.run_id) : null;
      target.update(JSON.stringify([link.job_id,link.run_id,job,failure]));
      count++;
      last = link.job_id;
    }
  }
  if (count !== expected.count || target.digest("hex") !== expected.hash)
    throw new Error("Historical jobs changed after reopen");
  return count;
}
