import type { JobRow } from "../../src/app-types";
import { operations, openLibraryStore } from "../../src/runtime/persistence/operations";
import type { TestStores } from "./stores";
import { currentEffects } from "../../src/runtime/execution-effects";
import type { TvFeedMatcher } from "../../src/tv/feed";
import { tickJob, type WorkerHost } from "./native-worker";

export type FeedHost = WorkerHost;

export function expireCurrentLease(repo: TestStores) {
  const {runId} = currentEffects()!;
  const result = repo.db.query("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'").run(runId);
  if (result.changes !== 1) throw Error("Expected live operation");
}

// Siblings must remain queued (including busy acquisitions) without competing
// for this tick. Restore their deadlines as soon as synchronous admission ends.
export function discoveryTick(host: WorkerHost, jobId: number, options?: Parameters<typeof tickJob>[2]) {
  const { db } = host;
  const run = openLibraryStore(db).getJobExecution(jobId)!.run_id;
  const held = db.query<{id: string; due_ms: number}, [string]>(
    "SELECT id,due_ms FROM operations WHERE status IN ('waiting','ready') AND id<>?",
  ).all(run);
  const reschedule = db.query("UPDATE operations SET due_ms=? WHERE id=?");
  try {
    const later = Date.now() + 3_600_000;
    for (const row of held) reschedule.run(Math.max(later, row.due_ms), row.id);
    return tickJob(host, jobId, options);
  } finally {
    for (const row of held) reschedule.run(row.due_ms, row.id);
  }
}

export async function feedTask(host: WorkerHost, job: JobRow, matcher?: TvFeedMatcher) {
  const { db } = host;
  const run = openLibraryStore(db).getJobExecution(job.id)!.run_id;
  const ops = operations(db);
  // Explicit redelivery simulates a lost acknowledgement. Keep the same batch
  // identity; durable retry and cooldown tests use the scheduler directly.
  const op = ops.get(run)!;
  if (op.status === "done")
    db.query("UPDATE operations SET status='ready',due_ms=0,state_json=NULL WHERE id=?").run(run);
  else if (op.status === "ready" && op.due_ms > Date.now())
    db.query("UPDATE operations SET due_ms=0 WHERE id=?").run(run);
  await discoveryTick(matcher ? {...host, tvFeedMatcher: matcher} : host, job.id);
  return ops.get(run)!.status;
}

const polls = new WeakMap<WorkerHost["db"], JobRow>();
export function pollIndexers(host: WorkerHost) {
  const job: JobRow = polls.get(host.db) ?? openLibraryStore(host.db).schedule({type: "indexer_feed_sync"});
  polls.set(host.db, job);
  return feedTask(host, job);
}
