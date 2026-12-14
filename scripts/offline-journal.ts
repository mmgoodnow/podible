import { reuseFailure, type ReuseFailure } from "../src/media/reuse-failure";
import { Database, constants } from "bun:sqlite";
import { pathToFileURL } from "node:url";
import type { JobRow, JobStatus } from "../src/app-types";
import { z } from "zod";

/** Filter terminal history before fetching payloads or aggregating Reflow steps. */
function activityJobIds(domainPath: string, executionPath: string): number[] {
  using db = new Database(domainPath, constants.SQLITE_OPEN_READONLY | constants.SQLITE_OPEN_URI);
  db.exec("PRAGMA query_only=ON; PRAGMA busy_timeout=5000");
  const uri = pathToFileURL(executionPath);
  uri.searchParams.set("mode", "ro");
  db.query("ATTACH DATABASE ? AS activity_execution").run(uri.toString());
  // Keep unlinked outbox jobs, as well as missing/invalid linked runs so the
  // normal journal hydration still reports integrity errors rather than hiding them.
  return db.query<{ id: number }, []>(`SELECT j.id FROM jobs j
    LEFT JOIN job_executions e ON e.job_id=j.id
    LEFT JOIN activity_execution.workflow_runs r ON r.id=e.run_id
    WHERE r.status IS NULL OR r.status NOT IN ('completed', 'cancelled')
    ORDER BY j.id`).all().map(row => row.id);
}

/** Includes unlinked and sleeping runs. Never infer quiescence from Activity. */
export function journalHasUnfinishedWork(filename: string) {
  using db = new Database(filename, { readonly: true });
  return !!db.query("SELECT 1 FROM workflow_runs WHERE status IS NULL OR status NOT IN ('completed','failed','cancelled') LIMIT 1").get();
}

const executionIdentity = z.object({ jobId: z.number().int().positive(), generation: z.number().int().nonnegative().default(0) });
export function ownsEvidence(run: { workflow: string; input: unknown } | null, jobId: number, generation: number | null, media: string) {
  if (!run || run.workflow !== `media-${media}_acquire-v1`) return false;
  const identity = executionIdentity.safeParse(run.input);
  return identity.success && identity.data.jobId === jobId && identity.data.generation === generation;
}

export type JobLifecycle = Pick<JobRow, "status" | "error" | "attempt_count" | "next_run_at" | "updated_at">;
export type JobWait = { reason: "provider-search"; media: "audio" | "ebook" };
export type JobJournalReader = {
  read(runIds: string[]): Map<string, JobLifecycle>;
  readStatus?(runId: string): JobStatus | null;
  readStatuses?(runIds: string[]): Map<string, JobStatus>;
  assertLinks?(domainFilename: string): void;
  waits?(runIds: string[]): Map<string, JobWait[]>;
  activityJobIds?(domainFilename: string): number[];
  activityReuseFailure?(runId: string): ReuseFailure | null;
};
const statusMap: Record<string, JobStatus> = {
  pending: "queued",
  running: "running",
  sleeping: "queued",
  waiting: "queued",
  completed: "succeeded",
  failed: "failed",
  cancelled: "cancelled"
};
function errorMessage(value: string | null): string | null {
  if (!value) return null;
  try {
    return (JSON.parse(value) as { message?: string }).message ?? value;
  } catch {
    return value;
  }
}

/** Read-only, synchronous batch adapter for the pinned Reflow SQLite schema. */
export function jobJournalReader(filename: string, options?: { closedSnapshot: true }): JobJournalReader {
  const open = () => {
    if (!options?.closedSnapshot) return new Database(filename, { readonly: true });
    const uri = pathToFileURL(filename);
    uri.search = "?mode=ro&immutable=1";
    return new Database(uri.toString(), constants.SQLITE_OPEN_READONLY | constants.SQLITE_OPEN_URI);
  };
  return {
    activityJobIds: domainFilename => activityJobIds(domainFilename, filename),
    readStatuses(runIds) {
      if (!runIds.length) return new Map();
      using db = open();
      db.exec("PRAGMA busy_timeout=5000");
      const rows = db.query<{ id: string; status: string }, [string]>(`SELECT r.id,r.status
        FROM json_each(?) ids JOIN workflow_runs r ON r.id=ids.value`).all(JSON.stringify(runIds));
      return new Map(rows.map(row => {
        if (!statusMap[row.status]) throw new Error(`Unknown Reflow status: ${row.status}`);
        return [row.id, statusMap[row.status]!];
      }));
    },
    activityReuseFailure(runId) {
      using db = open();
      // Use only the step that actually stopped this run, not an older attempt.
      const step = db.query<{ name: string; output: string | null; error: string | null }, [string]>(`SELECT s.name, s.output, s.error
        FROM workflow_runs r JOIN workflow_steps s ON s.run_id=r.id AND s.name=json_extract(r.error,'$.stepName')
        WHERE r.id=? AND r.status='failed' AND s.status='failed'
      `).get(runId);
      if (!step) return null;
      if (/^reuse:inventory:(?:torrent|files):[a-f0-9]{64}$/.test(step.name)) return { stage: "inventory" };
      if (step.name !== "reuse:metainfo" && step.name !== "reuse:metainfo:retry") return null;
      const output: { code?: unknown } | null = JSON.parse(step.output ?? "null");
      const failure = reuseFailure(output?.code);
      if (failure?.stage === "metainfo") return failure;
      // Older builds did not save a code. Recognize only the exact app-owned
      // message at this known step, never a substring of an upstream error.
      return { stage: "metainfo", httpStatus: output?.code === null && step.error === "Metainfo retrieval returned HTTP 429" ? 429 : null };
    },
    readStatus(runId) {
      const db = open();
      db.exec("PRAGMA query_only=ON; PRAGMA busy_timeout=5000");
      try {
        const row = db.query("SELECT status FROM workflow_runs WHERE id=?").get(runId) as { status: string } | null;
        if (!row) return null;
        if (!statusMap[row.status]) throw new Error(`Unknown Reflow status: ${row.status}`);
        return statusMap[row.status];
      } finally { db.close(); }
    },
    assertLinks(domainFilename) {
      const db = new Database(domainFilename, constants.SQLITE_OPEN_READONLY | constants.SQLITE_OPEN_URI);
      db.exec("PRAGMA query_only=ON; PRAGMA busy_timeout=5000");
      try {
        const uri = pathToFileURL(filename); uri.searchParams.set("mode", "ro");
        db.query("ATTACH DATABASE ? AS execution_integrity").run(uri.toString());
        // Only inspect a job row when its run is missing; healthy history needs
        // just the small covering indexes, not every job's payload pages.
        const missing = db.query(`SELECT e.job_id,e.run_id FROM job_executions e
          LEFT JOIN execution_integrity.workflow_runs r ON r.id=e.run_id
          WHERE r.id IS NULL AND EXISTS(SELECT 1 FROM jobs j WHERE j.id=e.job_id) LIMIT 1`)
          .get() as { job_id: number; run_id: string } | null;
        if (missing) throw new Error(`Missing execution ${missing.run_id} for job ${missing.job_id}`);
      } finally { db.close(); }
    },
    waits(runIds) {
      const out = new Map<string, JobWait[]>();
      if (!runIds.length) return out;
      if (runIds.length > 100) throw new Error("Job wait observation budget exceeded");
      const db = open();
      db.exec("PRAGMA busy_timeout = 5000");
      try {
        const rows = db.query(`SELECT run_id,name FROM workflow_steps WHERE run_id IN (${runIds.map(() => "?").join(",")})
          AND status='sleeping' AND kind='sleep' LIMIT 1000`).all(...runIds) as { run_id: string; name: string }[];
        for (const row of rows) {
          const match = /^(audio|ebook):search:wait:\d+$/.exec(row.name);
          if (!match) continue;
          const waits = out.get(row.run_id) ?? [];
          const media = match[1] as "audio" | "ebook";
          if (!waits.some(wait => wait.media === media)) waits.push({ reason: "provider-search", media });
          out.set(row.run_id, waits);
        }
        return out;
      } finally { db.close(); }
    },
    read(runIds) {
      const out = new Map<string, JobLifecycle>();
      if (!runIds.length) return out;
      const db = open();
      db.exec("PRAGMA busy_timeout = 5000");
      try {
        for (let offset = 0; offset < runIds.length; offset += 500) {
          const ids = runIds.slice(offset, offset + 500);
          const rows = db
            .query(
              `SELECT r.id, r.status, r.error, r.wake_at, r.updated_at,
          MAX(COALESCE((SELECT MAX(s.attempts) FROM workflow_steps s WHERE s.run_id = r.id), 0),
            COALESCE((SELECT json_extract(e.payload, '$.legacyJob.attempt_count') FROM workflow_events e
              WHERE e.id = 'podible:legacy:' || r.id), 0)) AS attempts
          FROM workflow_runs r WHERE r.id IN (${ids.map(() => "?").join(",")})`
            )
            .all(...ids) as Array<{
            id: string;
            status: string;
            error: string | null;
            wake_at: number | null;
            updated_at: number;
            attempts: number;
          }>;
          for (const row of rows) {
            if (!statusMap[row.status]) throw new Error(`Unknown Reflow status: ${row.status}`);
            out.set(row.id, {
              status: statusMap[row.status],
              error: errorMessage(row.error),
              attempt_count: row.attempts,
              next_run_at: row.wake_at === null ? null : new Date(row.wake_at).toISOString(),
              updated_at: new Date(row.updated_at).toISOString()
            });
          }
        }
        return out;
      } finally {
        db.close();
      }
    }
  };
}
