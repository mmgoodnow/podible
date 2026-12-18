import type { movieInputs, tvInputs } from "../../src/worker/video-plan";
import { mediaOperations } from "../../src/worker/media-adapters";
import { spyOn } from "bun:test";
import { OperationStore } from "../../src/db/operations";
import type { WorkerContext } from "../../src/worker/context";
import type { JobRow } from "../../src/app-types";

export function acquireMovie(ctx: WorkerContext, job: JobRow, movieServices: Parameters<typeof movieInputs>[2]) {
  return runScreen({ ...ctx, movieServices }, job, "movie_acquire");
}
export function acquireTv(ctx: WorkerContext, job: JobRow, tvServices: Parameters<typeof tvInputs>[2]) {
  return runScreen({ ...ctx, tvServices }, job, "tv_acquire");
}

// Simulate prompt daemon notifications, not an alternative worker implementation.
async function runScreen(ctx: WorkerContext, job: JobRow, kind: "movie_acquire" | "tv_acquire") {
  const ops = ctx.repo.operations;
  const id = ctx.repo.getJobExecution(job.id)!.run_id;
  const run = mediaOperations(ctx)[kind];
  for (let turn = 0; turn < 50; turn++) {
    const row = ops.get(id)!;
    if (row.status === "waiting") ops.wake(id);
    if (row.status === "ready" && row.due_ms > Date.now())
      ctx.repo["db"].run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready'", [id]);
    const claim = ops.claim(kind,{id,concurrency:4,leaseMs:90_000});
    if (!claim) throw Error("Cannot claim " + kind + ": " + row.status + " at " + row.stage);
    await run(claim);
    const state = ops.get(id)!;
    if (state.status === "done") return "done" as const;
    if (state.status === "waiting" && state.stage === "verify-publication")
      await Bun.sleep(1);
  }
  throw new Error("Acquisition never completed at " + ops.get(id)!.stage);
}

export async function processAcquireJob(ctx: WorkerContext, job: JobRow, interrupt?: "before-completion") {
  return runWriter(ctx,job,"acquire",interrupt);
}
export async function processImportJob(ctx: WorkerContext, job: JobRow, interrupt?: "before-completion") {
  await runWriter(ctx,job,"import",interrupt);
  return "done" as const;
}
async function runWriter(ctx:WorkerContext, job:JobRow, kind:"acquire"|"import", interrupt?:"before-completion") {
  const id = ctx.repo.getJobExecution(job.id)?.run_id;
  const claim = id && ctx.repo.operations.claim(kind,{id,leaseMs:90_000,concurrency:1});
  if (!claim) throw new Error("Expected a runnable acquisition");
  const run = mediaOperations(ctx)[kind];
  if (!interrupt) return run(claim);
  const advance = OperationStore.prototype.advance;
  // Model lease loss after the last checkpoint, before the terminal write.
  using last = spyOn(OperationStore.prototype,"advance").mockImplementation(function(this:OperationStore,owner,apply) {
    if (owner.id !== id) return advance.call(this,owner,apply);
    const saved = this.get(owner.id)!;
    return advance.call(this,owner,() => {
      const step = apply();
      if (step.to !== "done") throw new Error("Expected a successful handoff");
      return {to:"ready",stage:saved.stage,state:saved.state_json === null ? undefined : JSON.parse(saved.state_json)};
    });
  });
  await run(claim);
  if (!last.mock.calls.some(([owner]) => owner.id === id)) throw new Error("Worker did not reach completion");
}
export async function processDownloadJob(ctx:WorkerContext, job:JobRow) {
  const ops = ctx.repo.operations;
  const id = ctx.repo.getJobExecution(job.id)!.run_id;
  for (let turn = 0; turn < 10; turn++) {
    const claim = ops.claim("download",{id,concurrency:1,leaseMs:30_000});
    if (!claim) throw new Error("Expected a runnable download");
    await mediaOperations(ctx).download(claim);
    const result = ops.get(id)!;
    if (result.status === "done") return result.status;
    if (result.status !== "waiting" || result.stage !== "observe-transfer" || !ops.wake(id))
      throw new Error("Unexpected download transition: " + result.stage);
  }
  throw new Error("Fixture download never completed");
}
