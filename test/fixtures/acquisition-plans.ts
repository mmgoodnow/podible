import { tickJob, type WorkerHost } from "./native-worker";
import { spyOn } from "bun:test";
import { OperationStore } from "../../src/db/operations";
import { operations, openLibraryStore } from "../../src/runtime/persistence/operations";
import type { JobRow } from "../../src/app-types";

export function acquireMovie(ctx: WorkerHost, job: JobRow, movieServices: NonNullable<WorkerHost["movieServices"]>) {
  return runScreen({ ...ctx, movieServices }, job, "movie_acquire");
}
export function acquireTv(ctx: WorkerHost, job: JobRow, tvServices: NonNullable<WorkerHost["tvServices"]>) {
  return runScreen({ ...ctx, tvServices }, job, "tv_acquire");
}

// Simulate prompt daemon notifications, not an alternative worker implementation.
async function runScreen(ctx: WorkerHost, job: JobRow, kind: "movie_acquire" | "tv_acquire") {
  if (job.type !== kind) throw Error("Wrong screen job");
  const ops = operations(ctx.db);
  const id = openLibraryStore(ctx.db).getJobExecution(job.id)!.run_id;
  for (let turn = 0; turn < 50; turn++) {
    const row = ops.get(id)!;
    if (row.status === "waiting") ops.wake(id);
    if (row.status === "ready" && row.due_ms > Date.now())
      ctx.db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready'", [id]);
    await tickJob(ctx, job.id);
    const state = ops.get(id)!;
    if (state.status === "done") return "done" as const;
    if (state.status === "waiting" && state.stage === "verify-publication")
      await Bun.sleep(1);
  }
  throw new Error("Acquisition never completed at " + ops.get(id)!.stage);
}

export async function processAcquireJob(ctx: WorkerHost, job: JobRow, interrupt?: "before-completion") {
  return runWriter(ctx,job,"acquire",interrupt);
}
export async function processImportJob(ctx: WorkerHost, job: JobRow, interrupt?: "before-completion") {
  await runWriter(ctx,job,"import",interrupt);
  if (interrupt) return;
  if (openLibraryStore(ctx.db).getJobStatus(job.id) !== "succeeded") throw Error("Import did not complete");
  return "done" as const;
}
async function runWriter(ctx:WorkerHost, job:JobRow, kind:"acquire"|"import", interrupt?:"before-completion") {
  const id = openLibraryStore(ctx.db).getJobExecution(job.id)?.run_id;
  if (!id || job.type !== kind) throw new Error("Expected a runnable acquisition");
  if (!interrupt) return tickJob(ctx, job.id);
  // Inject a lost acknowledgement inside the real fenced advance. Changing
  // status in SQL afterwards is too late: transitionWriter would already
  // have released the reservation that the redelivered writer needs.
  const db = ctx.db;
  const advance = OperationStore.prototype.advance;
  let interrupted = false;
  using fault = spyOn(OperationStore.prototype, "advance").mockImplementation(function(this: OperationStore, owner, apply) {
    if (this["db"] !== db || owner.id !== id) return advance.call(this, owner, apply);
    return advance.call(this, owner, () => {
      const saved = this.get(owner.id)!;
      const step = apply();
      if (step.to !== "done" || interrupted) throw Error("Expected a single successful handoff");
      interrupted = true;
      return { to: "ready", stage: saved.stage, state: saved.state_json === null ? undefined : JSON.parse(saved.state_json) };
    });
  });
  await tickJob(ctx, job.id);
  if (!interrupted || operations(db).get(id)?.status !== "ready") throw Error("Missing redelivery");
}
