import { drainBlocker } from "../src/runtime/drain-blocker";
import { convertTvEvidence } from "./rehearse-tv-sources";
import { BooksRepo } from "../src/repo";
import { Database, constants } from "bun:sqlite";
import { constants as fsConstants, mkdirSync, renameSync, rmdirSync, copyFileSync, existsSync, lstatSync, mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import { z } from "zod";
import { copyTerminalHistory, verifyTerminalHistory } from "./terminal-history";
import { openDatabase } from "../src/db";
import { OperationStore, type Claim } from "../src/db/operations";
import { jobOperationInput, operationId, operationJobs } from "../src/db/operation-jobs";
import { jobPolicy } from "../src/job-types";
import { backfillInput, providerCursor, verifyWaitingBackfill } from "../src/media/backfill-progress";

// Only the disposable application copy is writable. Never register the converted
// work in a live worker, even if the caller supplies a production path.
function snapshotStamp(file: string) {
  const stats = lstatSync(file, { bigint: true });
  if (!stats.isFile() || ["-shm","-wal","-journal"].some(s => existsSync(file + s)))
    throw new Error("Expected closed backups");
  return [stats.dev, stats.ino, stats.size, stats.ctimeNs, stats.mtimeNs].join(":");
}

export async function stageHandoff(domain: string, journal: string, destination: string) {
  if (!destination || existsSync(destination)) throw new Error("Destination already exists");
  return convert(domain, journal, undefined, destination);
}

export async function rehearseHandoff(domain: string, journal: string,
  exercise?: (db: Database, work: Claim, now: number) => Promise<void>) {
  return convert(domain, journal, exercise);
}

async function convert(domain: string, journal: string,
  exercise?: (db: Database, work: Claim, now: number) => Promise<void>, destination?: string) {
  const stamp = () => [domain, journal].map(snapshotStamp).join("|");
  const before = stamp();
  const root = mkdtempSync(join(tmpdir(), "handoff-"));
  try {
    const path = join(root, "app.sqlite");
    copyFileSync(domain, path);
    using db = new Database(path, constants.SQLITE_OPEN_READWRITE | constants.SQLITE_OPEN_URI);
    db.exec("PRAGMA foreign_keys=ON; PRAGMA journal_mode=DELETE");
    const uri = pathToFileURL(journal);
    uri.search = "?mode=ro&immutable=1";
    db.query("ATTACH DATABASE ? AS history").run(uri.toString());
    if (db.query("SELECT 1 FROM job_commands LIMIT 1").get()) throw new Error("Pending commands");
    if (db.query(`SELECT 1 FROM history.workflow_runs r LEFT JOIN job_executions e ON e.run_id=r.id
        LEFT JOIN jobs j ON j.id=e.job_id WHERE j.id IS NULL AND
        (r.status IS NULL OR r.status NOT IN ('completed','failed','cancelled')) LIMIT 1`).get())
      throw new Error("Unlinked active run");
    const rows = db.query<{ id: number; type: string; execution_generation: number; run_id: string;
      status: string; wake_at: number | null; payload_json: string; input: string; workflow: string }, []>(`
      SELECT j.id,j.type,j.execution_generation,j.payload_json,e.run_id,r.status,r.wake_at,r.input,r.workflow
      FROM jobs j LEFT JOIN job_executions e ON e.job_id=j.id LEFT JOIN history.workflow_runs r ON r.id=e.run_id
      WHERE r.status IS NULL OR r.status NOT IN ('completed','failed','cancelled')`).all();
    const terminal = db.query<{ type: string; status: string; n: number }, []>(`
      SELECT j.type,r.status,count(*) n FROM jobs j JOIN job_executions e ON e.job_id=j.id
      JOIN history.workflow_runs r ON r.id=e.run_id WHERE r.status IN ('completed','failed','cancelled')
      GROUP BY j.type,r.status`).all();
    if (terminal.some(r => !Object.hasOwn(jobPolicy,r.type))) throw new Error("Unmapped historical type");
    const inactive = terminal.reduce((sum,r) => sum + r.n, 0);
    if (inactive + rows.length !== db.query<{ n: number }, []>("SELECT count(*) n FROM jobs").get()!.n)
      throw new Error("Job count mismatch");
    const read = db.query<{ value_json: string }, [string]>("SELECT value_json FROM app_state WHERE key=?");
    const results = [];
    if (rows.length > 1) throw new Error("Unmapped concurrent active work");
    // A rehearsal may exercise a simulated wake. Never ship the result of
    // an experiment, an expired lease or a partially published file change.
    if (destination && (exercise || rows.length))
      throw new Error("Drain active work before staging");
    const archive = copyTerminalHistory(db, journal);
    if (archive.count !== inactive) throw new Error("Historical count mismatch");
    // The converter needs archived terminal states and the original run IDs.
    // Complete conversion before consulting the shared publication drain fence.
    const sources = convertTvEvidence(path, journal);
    if (sources.incomplete) throw new Error("Unresolved TV sources");
    if (destination && drainBlocker(db)) throw new Error("Drain active work before staging");
    // Release old tokens only on the private copy, after checking the linked run.
    db.exec("UPDATE job_executions SET owner_token=NULL WHERE run_id IN (SELECT run_id FROM terminal_history)");
    function bindApplication() {
      operationJobs(db, new OperationStore(db, () => {}));
      if (db.query("PRAGMA foreign_key_check").get() ||
          db.query<{quick_check:string}, []>("PRAGMA main.quick_check").get()?.quick_check !== "ok")
        throw new Error("Converted database integrity failure");
      db.exec("CREATE TABLE operation_cutover(version INTEGER PRIMARY KEY) STRICT; INSERT INTO operation_cutover VALUES (1)");
    }
    if (!rows.length) bindApplication();
    for (const row of rows) {
      if (row.type !== "torrent_reuse_backfill" || row.status !== "sleeping" ||
          row.workflow !== "media-torrent_reuse_backfill-v1" || !row.wake_at || !Number.isSafeInteger(row.wake_at))
        throw new Error("Unmapped active work");
      const identity = backfillInput.parse({ v: 1, jobId: row.id, generation: row.execution_generation,
        requestId: z.object({ requestId: z.string().uuid() }).strict().parse(JSON.parse(row.payload_json)).requestId });
      const run = JSON.parse(row.input);
      if (run.jobId !== identity.jobId || (run.generation === undefined ? 0 : run.generation) !== identity.generation)
        throw new Error("Wrong execution generation");
      const open = db.query<{ name: string; kind: string; status: string }, [string]>(
        "SELECT name,kind,status FROM history.workflow_steps WHERE run_id=? AND status IS NOT 'completed'").all(row.run_id);
      const match = /^backfill:wait:(0|[1-9][0-9]*)$/.exec(open[0]?.name ?? "");
      if (!match || open.length !== 1 || open[0]!.kind !== "sleep" || open[0]!.status !== "sleeping")
        throw new Error("Ambiguous backfill sleep");
      const last = Number(match[1]);
      const finished = db.query<{ output: string }, [string,string]>(`SELECT output FROM history.workflow_steps
        WHERE run_id=? AND name=? AND status='completed' AND kind='step'`).get(row.run_id, "backfill:round:" + last + ":finish");
      const progress = verifyWaitingBackfill(k => JSON.parse(read.get(k)?.value_json ?? "null"), identity);
      if (!finished) throw new Error("Missing round completion");
      const receipt = JSON.parse(finished.output);
      if (receipt?.requestId !== identity.requestId || receipt.jobId !== identity.jobId || receipt.status !== "waiting" ||
          (["queued","skipped","errors","scanned","total"] as const).some(k => receipt[k] !== progress[k]))
        throw new Error("Round receipt mismatch");
      const cursor = providerCursor.parse({ v: 1, round: last + 1 });
      const id = operationId(row.type, identity.jobId, identity.generation);
      const input = jobOperationInput.parse({ v: 1, jobId: identity.jobId, generation: identity.generation });
      let now = row.wake_at - 1;
      const operations = new OperationStore(db, () => {}, () => now);
      const options = { id, concurrency: 1, leaseMs: 30000 };
      db.transaction(() => {
        if (!operations.enqueue(id, row.type, "providers", input)) throw new Error("Already owned");
        if (db.query("UPDATE job_executions SET owner_token=NULL,run_id=? WHERE job_id=? AND run_id=?")
            .run(id,row.id,row.run_id).changes !== 1) throw new Error("Backfill owner changed");
        const lease = operations.claim(row.type, options)!;
        operations.advance(lease, () => ({ to: "waiting", deadline: now + 1, stage: "providers", state: cursor }));
      })();
      if (operations.claim(row.type, options)) throw new Error("Early wake");
      now++;
      bindApplication();
      using reopened = openDatabase(path);
      const resumed = new OperationStore(reopened, () => {}, () => exercise ? Math.max(now, Date.now()) : now);
      const api = new BooksRepo(reopened);
      if (api.getJobStatus(row.id) !== "queued") throw new Error("API handoff failed");
      const work = resumed.claim(row.type, options);
      if (!work || work.stage !== "providers" || !work.state_json ||
          providerCursor.parse(JSON.parse(work.state_json)).round !== last + 1 ||
          JSON.stringify(jobOperationInput.parse(JSON.parse(work.input_json))) !== JSON.stringify(input) ||
          operations.claim(row.type, options)) throw new Error("Cannot uniquely resume");
      if (exercise) {
        await exercise(reopened, work, now);
        const next = resumed.get(id);
        const after = verifyWaitingBackfill(k => JSON.parse(read.get(k)?.value_json ?? "null"), identity);
        if (next?.status !== "waiting" || next.due_ms <= now || !next.state_json ||
            providerCursor.parse(JSON.parse(next.state_json)).round !== cursor.round + 1 ||
            JSON.stringify(after) !== JSON.stringify(progress) || db.query("SELECT 1 FROM job_commands LIMIT 1").get())
          throw new Error("Backfill changed after unavailable provider");
      }
      results.push({ ...progress, round: cursor.round, wake: new Date(now).toISOString() });
    }
    db.exec("DETACH DATABASE history");
    const failed = terminal.filter(row => row.status === "failed").reduce((sum, row) => sum + row.n, 0);
    let verified: number;
    {
      using detached = openDatabase(path);
      const activity = new BooksRepo(detached).listActivityJobs();
      if (activity.length !== failed + rows.length ||
          activity.filter(job => job.status === "failed").length !== failed)
        throw new Error("Activity mismatch");
      verified = verifyTerminalHistory(detached, archive, operationJobs(detached, new OperationStore(detached, () => {})).reader);
    }
    const report = { inactive, failed, sources, verified, backfills: results };
    if (stamp() !== before) throw new Error("Backup changed during conversion");
    if (destination) {
      // Preserve rowids referenced by registration receipts. VACUUM INTO
      // can renumber them. Fold startup's WAL back into the private file.
      db.exec("PRAGMA main.journal_mode=DELETE");
      // macOS SQLite may leave an inert -shm after switching this private
      // copy from WAL to DELETE. Require the actual mode and no write log;
      // external backups and staged output still reject every sidecar.
      if (db.inTransaction ||
          db.query<{ journal_mode: string }, []>("PRAGMA main.journal_mode").get()?.journal_mode !== "delete" ||
          existsSync(path + "-wal") || existsSync(path + "-journal"))
        throw new Error("Private copy not ready for staging");
      mkdirSync(destination, { mode: 0o700 });
      const output = join(destination, ".staging.sqlite");
      try {
        copyFileSync(path, output, fsConstants.COPYFILE_EXCL);
        {
          // Startup already ran on the private copy. Do not re-enable WAL on the export.
          using staged = new Database(output, { readonly: true });
          const reopened = new BooksRepo(staged);
          if (reopened.listActivityJobs().length !== failed ||
              staged.query<{ integrity_check: string }, []>("PRAGMA integrity_check").get()?.integrity_check !== "ok" ||
              staged.query("PRAGMA foreign_key_check").get() || stamp() !== before)
            throw new Error("Staged database verification failed");
        }
        snapshotStamp(output);
        renameSync(output, join(destination, "podible.sqlite"));
      } catch (error) {
        rmSync(output, { force: true });
        rmdirSync(destination);
        throw error;
      }
    }
    return report;
  } finally { rmSync(root, { recursive: true, force: true }); }
}

if (import.meta.main) {
  try { console.log(JSON.stringify(await rehearseHandoff(Bun.argv[2]!, Bun.argv[3]!))); }
  catch (error) {
    const reason = error instanceof Error ? error.message : "";
    console.error(/^[A-Za-z ]{1,50}$/.test(reason) ? reason : "Invalid handoff data");
    process.exitCode = 1;
  }
}
