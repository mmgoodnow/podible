import type { Database } from "bun:sqlite";
import type { JobRow } from "../../../src/app-types";
import type { BooksRepo } from "../../../src/repo";
import type { JobJournalReader, JobLifecycle } from "../../../src/worker/job-journal";

// Fixture only. No second database, replay cursor, or production schema migration.
export function machineReader(db: Database): JobJournalReader {
  return {
    read(ids) {
      const rows = db
        .query<JobLifecycle & { id: string }, [string]>(
          `
        SELECT id,status,error,failures AS attempt_count,updated_at,
          strftime('%Y-%m-%dT%H:%M:%fZ',wake/1000.0,'unixepoch') AS next_run_at
        FROM pilot_runs WHERE id IN (SELECT value FROM json_each(?))`,
        )
        .all(JSON.stringify(ids));
      return new Map(rows.map(({ id, ...lifecycle }) => [id, lifecycle]));
    },
  };
}

type Run = { id: string; job: number; generation: number; state: string; failures: number; signals: number };
export type Transition<S> = {
  // Runs synchronously inside the transaction advancing the cursor.
  commit: () => S;
  delay?: number;
  checkpoint?: string;
};

export function scheduler<S extends { stage: string }>(
  db: Database,
  repo: BooksRepo,
  options: {
    initial: S;
    decode: (stored: unknown) => S;
    advance: (job: JobRow, state: S, scoped: BooksRepo, guard: () => void) => Promise<Transition<S>>;
    checkpoint: (id: number, name: string) => Promise<void>;
    leaseMs: number;
    renewLease?: boolean;
  },
) {
  repo.finishJobJournalMigration();
  db.exec(`CREATE TABLE IF NOT EXISTS pilot_runs (
    id TEXT PRIMARY KEY, job INTEGER NOT NULL REFERENCES jobs(id), generation INTEGER NOT NULL,
    status TEXT NOT NULL, state TEXT NOT NULL CHECK(json_valid(state)),
    stage TEXT GENERATED ALWAYS AS (json_extract(state,'$.stage')) VIRTUAL,
    wake INTEGER NOT NULL DEFAULT 0, lease INTEGER NOT NULL DEFAULT 0,
    signals INTEGER NOT NULL DEFAULT 0, transitions INTEGER NOT NULL DEFAULT 0,
    failures INTEGER NOT NULL DEFAULT 0, error TEXT, updated_at TEXT NOT NULL,
    UNIQUE(job,generation)
  ) STRICT`);
  repo.bindJobJournalReader(machineReader(db));

  // Keep the existing RPC enqueue, retry and cancellation contract for the A/B test.
  function commands() {
    for (const c of repo.listJobCommands()) {
      if (c.kind === "cancel" || repo.jobExecutionGeneration(c.job_id) === c.generation) {
        const id = `pilot:${c.job_id}:${c.generation}`;
        const now = new Date().toISOString();
        if (c.kind === "enqueue") {
          db.run(
            `INSERT OR IGNORE INTO pilot_runs(id,job,generation,status,state,updated_at)
            VALUES (?,?,?,'queued',?,?)`,
            [id, c.job_id, c.generation, JSON.stringify(options.initial), now],
          );
          repo.attachJobExecution(c.job_id, id, c.generation);
        } else if (c.kind === "cancel") {
          db.run(
            "UPDATE pilot_runs SET status='cancelled',updated_at=? WHERE id=? AND status IN ('queued','running')",
            [now, id],
          );
        } else {
          db.run(
            "UPDATE pilot_runs SET status='queued',failures=0,error=NULL,wake=0,updated_at=? WHERE id=? AND status='failed'",
            [now, id],
          );
        }
      }
      repo.acknowledgeJobCommand(c.id);
    }
  }

  async function tick() {
    const token = crypto.randomUUID();
    const row = repo.transaction(() => {
      commands();
      const now = Date.now();
      const run = db
        .query<Run, [number, number]>(
          `SELECT * FROM pilot_runs
        WHERE ((status='queued' AND wake<=?) OR (status='running' AND lease<=?))
        AND EXISTS(SELECT 1 FROM job_executions WHERE run_id=pilot_runs.id)
        ORDER BY wake,job LIMIT 1`,
        )
        .get(now, now);
      if (!run) return;
      if (!repo.ownJobExecution(run.job, run.id, token)) throw new Error("Cannot claim pilot job");
      db.run("UPDATE pilot_runs SET status='running',lease=?,updated_at=? WHERE id=?", [
        now + options.leaseMs,
        new Date(now).toISOString(),
        run.id,
      ]);
      return run;
    });
    if (!row) return false;

    const owns = () =>
      !!db
        .query(
          `SELECT 1 FROM pilot_runs r JOIN job_executions e ON e.run_id=r.id
      JOIN jobs j ON j.id=r.job WHERE r.id=? AND r.status='running' AND r.lease>?
      AND e.owner_token=? AND j.execution_generation=r.generation`,
        )
        .get(row.id, Date.now(), token) && !repo.isJobCancellationRequested(row.job);
    const guard = () => {
      if (!owns()) throw new Error("Pilot worker lost ownership");
    };
    const job = repo.getJob(row.job)!;
    let result: Transition<S>;
    const heartbeat = options.renewLease
      ? setInterval(
          () => {
            repo.transaction(() => {
              if (owns())
                db.run("UPDATE pilot_runs SET lease=? WHERE id=?", [Date.now() + options.leaseMs, row.id]);
            });
          },
          Math.max(1, Math.floor(options.leaseMs / 3)),
        )
      : undefined;
    try {
      result = await options.advance(job, options.decode(JSON.parse(row.state)), repo.forExecution(guard), guard);
      repo.transaction(() => {
        guard();
        const next = options.decode(result.commit());
        // An event racing with inspection must not be overwritten by a new wait.
        db.run(
          `UPDATE pilot_runs SET state=?,status=?,wake=CASE WHEN signals=? THEN ? ELSE 0 END,
          transitions=transitions+1,lease=0,failures=0,error=NULL,updated_at=? WHERE id=?`,
          [
            JSON.stringify(next),
            next.stage === "done" ? "succeeded" : "queued",
            row.signals,
            Date.now() + (result.delay ?? 0),
            new Date().toISOString(),
            row.id,
          ],
        );
      });
    } catch (error) {
      repo.transaction(() => {
        if (!owns()) return;
        const failures = row.failures + 1;
        db.run(`UPDATE pilot_runs SET status=?,failures=?,error=?,wake=?,lease=0,updated_at=? WHERE id=?`, [
          failures >= job.max_attempts ? "failed" : "queued",
          failures,
          String(error),
          Date.now() + Math.min(1000, 10 * 2 ** failures),
          new Date().toISOString(),
          row.id,
        ]);
      });
      return true;
    } finally {
      if (heartbeat) clearInterval(heartbeat);
    }
    if (result.checkpoint) await options.checkpoint(row.job, result.checkpoint);
    return true;
  }

  return {
    tick,
    wake(jobId: number) {
      db.run("UPDATE pilot_runs SET wake=0,signals=signals+1 WHERE job=? AND status IN ('queued','running')", [
        jobId,
      ]);
    },
  };
}
