import { movieInputs, tvInputs } from "../../src/worker/video-plan";
import { drive, fulfill } from "@podible/engine/acquisition";
import { mediaOperations } from "../../src/worker/media-adapters";
import { spyOn } from "bun:test";
import { OperationStore } from "../../src/db/operations";
import type { WorkerContext } from "../../src/worker/context";
import type { JobRow } from "../../src/app-types";

// Direct adapter tests omit the worker lease, not the production engine.
export const acquireMovie = (...args: Parameters<typeof movieInputs>) => drive(fulfill(() => movieInputs(...args)));
export const acquireTv = (...args: Parameters<typeof tvInputs>) => drive(fulfill(() => tvInputs(...args)));
export async function processAcquireJob(ctx: WorkerContext, job: JobRow, interrupt?: "before-completion") {
  const id = ctx.repo.getJobExecution(job.id)?.run_id;
  const claim = id && ctx.repo.operations.claim("acquire",{id,leaseMs:90_000,concurrency:1});
  if (!claim) throw new Error("Expected a runnable acquisition");
  const run = mediaOperations(ctx).acquire;
  if (!interrupt) return run(claim);
  const ops = ctx.repo.operations;
  const advance = ops.advance.bind(ops);
  // Model lease loss after the last checkpoint, before the terminal write.
  using last = spyOn(OperationStore.prototype,"advance").mockImplementationOnce((owner,apply) => {
    if (owner.id !== id) throw new Error("Interrupted an unrelated job");
    const saved = ops.get(owner.id)!;
    return advance(owner,() => {
      const step = apply();
      if (step.to !== "done") throw new Error("Expected a successful handoff");
      return {to:"ready",stage:saved.stage,state:saved.state_json === null ? undefined : JSON.parse(saved.state_json)};
    });
  });
  await run(claim);
  if (!last.mock.calls.length) throw new Error("Worker did not reach completion");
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
