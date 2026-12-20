import { createOperationRuntime } from "../../src/worker/operation-runtime";
import type { WorkerContext } from "../../src/worker/context";

type Options = NonNullable<Parameters<typeof createOperationRuntime>[3]> & {
  torrentCompletionDirectory?: string;
  signalTransfers?: boolean;
  plexEventFetcher?: typeof fetch;
};

export async function testWorker(context: WorkerContext, options: Options = {}) {
  const runtime = createOperationRuntime(context, options.torrentCompletionDirectory, options.plexEventFetcher, {
    // The host's free space isn't the test library's storage budget.
    observeDisk: async () => ({
      state:"known", filesystem:"fixture", device:"1", totalBytes:1024 ** 4,
      availableBytes:512 * 1024 ** 3, observedAt:new Date().toISOString(), reason:"Fixture capacity",
    }),
    ...options,
  });
  const interval = setInterval(() => {
    if (!options.torrentCompletionDirectory && options.signalTransfers !== false) context.repo.operations.signalTransfers();
    context.repo.operations["db"].exec("UPDATE operations SET due_ms=0 WHERE status='ready' AND failures>0");
    void runtime.reconcile();
  }, 10);
  return {
    ...runtime,
    async stop() {
      clearInterval(interval);
      await runtime.stop();
    },
  };
}
