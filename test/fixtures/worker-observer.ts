import { spyOn } from "bun:test";
import { currentEffects } from "../../src/runtime/execution-effects";
import { workerInvoker } from "../../src/worker/invoker";
import type { ServiceKind } from "../../src/service-operations";

// Observe after admission, not on enqueue or claim: coalesced jobs, for
// example, complete without entering an operation.
export function observeJobs() {
  const started: { kind: ServiceKind; id: number }[] = [];
  const invoke = workerInvoker.invoke;
  const spy = spyOn(workerInvoker, "invoke").mockImplementation((kind, operation, dependencies, input) => {
    const id = currentEffects()!.jobId;
    if (id === undefined) throw Error("Job invoker started without a job");
    started.push({ kind, id });
    return invoke(kind, operation, dependencies, input);
  });
  return {
    started,
    ids: () => started.map(row => row.id),
    [Symbol.dispose]() { spy.mockRestore(); },
  };
}
