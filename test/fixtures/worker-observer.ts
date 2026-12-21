import { spyOn } from "bun:test";
import { currentEffects } from "../../src/runtime/execution-effects";
import { workerInvoker } from "../../src/worker/invoker";
import type { JobName } from "../../src/job-types";

// Observe after admission, not on enqueue or claim: coalesced jobs, for
// example, complete without entering an operation.
export function observeJobs() {
  const started: { kind: JobName; id: number }[] = [];
  const invoke = workerInvoker.invoke;
  const spy = spyOn(workerInvoker, "invoke").mockImplementation((kind, operation, dependencies, input) => {
    started.push({ kind, id: currentEffects()!.jobId });
    return invoke(kind, operation, dependencies, input);
  });
  return {
    started,
    ids: () => started.map(row => row.id),
    [Symbol.dispose]() { spy.mockRestore(); },
  };
}
