import { operationRow } from "./operation-row";
import type { Database } from "bun:sqlite";
import { expect } from "bun:test";
import { operations, openLibraryStore } from "../../src/runtime/persistence/operations";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

// Exercise the real queue and claim. Other captured cases and acquisitions
// stay queued for assertions; this fixture owns no download providers.
export async function dispatchSync(db: Database, host: Parameters<typeof operationDispatcher>[0], jobId: number) {
  const jobs = openLibraryStore(db);
  const run = operationRow(db, jobId)!.id;
  const held = db.query<{ id: string; due_ms: number }, [string]>(
    "SELECT id, due_ms FROM operations WHERE status='ready' AND id<>?",
  ).all(run);
  const due = db.query("UPDATE operations SET due_ms=? WHERE status='ready' AND id=?");
  const later = Date.now() + 60 * 60_000;
  for (const row of held) due.run(later, row.id);
  try {
    // Make an interrupted evaluation's retry due without sleeping through backoff.
    if (operations(db).get(run)?.failures) due.run(0, run);
    expect(await operationDispatcher(host)()).toBe(true);
    expect(jobs.getJob(jobId)?.status).toBe("succeeded");
  } finally {
    for (const row of held) due.run(row.due_ms, row.id);
  }
}
