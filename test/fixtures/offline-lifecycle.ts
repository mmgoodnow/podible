import { Database } from "bun:sqlite";
import { finalizeJobJournalMigration, initializeApplication } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";
import { installPreCutoverSchema } from "./pre-cutover";

// Only SQL fixtures and the offline converter can use this database until startup.
export function offlineDatabase(file = ":memory:") {
  const db = new Database(file);
  db.exec("PRAGMA foreign_keys=ON");
  installPreCutoverSchema(db);
  finalizeJobJournalMigration(db);
  db.exec("CREATE TABLE operation_cutover(version INTEGER PRIMARY KEY) STRICT; INSERT INTO operation_cutover VALUES(1)");
  return db;
}

export function convertAndStart(db: Database) {
  convertApplication(db);
  initializeApplication(db);
}

export function offlineJob(db: Database, bookId: number, payload: object, options: {
  releaseId?: number;
  dedupeKey?: string;
  status?: "ready" | "failed" | "cancelled" | "done";
  checkpoint?: object;
} = {}) {
  const type = options.releaseId ? "download" : "acquire";
  const id = Number(db.run(`INSERT INTO jobs(type,book_id,release_id,payload_json,dedupe_key,created_at)
    VALUES(?,?,?,?,?,'2026-01-01T00:00:00.000Z')`,
    [type, bookId, options.releaseId ?? null, JSON.stringify(payload), options.dedupeKey ?? null]).lastInsertRowid);
  const run = `job:${type}:${id}:0`;
  db.run("INSERT INTO job_executions(job_id,run_id) VALUES(?,?)", [id, run]);
  db.run(`INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms,state_json)
    VALUES(?,?,?,json_object('v',1,'jobId',?,'generation',0),?,0,0,?)`,
    [run, type, type === "acquire" ? "select" : "download", id, options.status ?? "ready",
      options.checkpoint ? JSON.stringify(options.checkpoint) : null]);
  return { id, run };
}
