import { validateStallMs } from "../runtime/execution-effects";
import { bindLifecycle } from "./bindings/lifecycle";
import { createWorkerAdmission } from "./operation-admission";
import { bindScheduledJobs, type WorkerStartup } from "./invoker";

type Options = Parameters<typeof bindScheduledJobs>[1] & { leaseMs?: number };

// A single admission owns the reservation through dispatch. The operation
// binding is responsible for its own protocol, including durable completion.
export function operationDispatcher(host: WorkerStartup, options: Options = {}) {
  if ("processJob" in options) throw new Error("Cannot replace worker dispatch");
  if (options.stallMs !== undefined) validateStallMs(options.stallMs);
  const locks = host.activeLocks ??= new Set();
  const runJob = bindScheduledJobs(host, options);
  const { families, dispatchLifecycle } = bindLifecycle(host, options, locks);
  const next = createWorkerAdmission(host.db, families, locks, options.leaseMs);
  return async () => {
    if (host.shouldStop?.()) return false;
    const admitted = next();
    if (!admitted) return false;
    try {
      if ("work" in admitted) await dispatchLifecycle(admitted);
      else await runJob(admitted);
      return true;
    } finally {
      admitted.release();
      host.onAcquisitionChange?.();
    }
  };
}
