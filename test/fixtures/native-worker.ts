import { createOperationRuntime } from "../../src/worker/operation-runtime";
import { processJob } from "../../src/worker/dispatcher";
import type { WorkerContext } from "../../src/worker/context";

type Options = NonNullable<Parameters<typeof createOperationRuntime>[3]> & {
  torrentCompletionDirectory?: string;
  signalTransfers?: boolean;
  onCheckpoint?: (id:number, name:string) => Promise<void>;
  plexEventFetcher?: typeof fetch;
};

export async function testWorker(context: WorkerContext, options: Options = {}) {
  // Fault injection for individual handler tests. No history, retries or
  // synthetic completions: the operation still owns its lease and transaction.
  const handler = options.processJob ?? (options.onCheckpoint ? processJob : undefined);
  const runtime = createOperationRuntime(context, options.torrentCompletionDirectory, options.plexEventFetcher, {
    // The host's free space isn't the test library's storage budget.
    observeDisk: async () => ({
      state:"known", filesystem:"fixture", device:"1", totalBytes:1024 ** 4,
      availableBytes:512 * 1024 ** 3, observedAt:new Date().toISOString(), reason:"Fixture capacity",
    }),
    ...options,
    processJob: handler && ((ctx, job) => handler({ ...ctx, execution: {
      key: ctx.repo.getJobExecution(job.id)!.run_id,
      assertActive: ctx.assertOperationActive!,
      async run(name, action) {
        ctx.assertOperationActive!();
        const value = await action();
        await options.onCheckpoint?.(job.id, name);
        ctx.assertOperationActive!();
        return value;
      },
      sleep: async (_name, ms) => { await Bun.sleep(Math.min(1000,ms)); ctx.assertOperationActive!(); },
    } }, job)),
  });
  const interval = setInterval(() => {
    if (!options.torrentCompletionDirectory && options.signalTransfers !== false) context.repo.operations.signalTransfers();
    context.repo["db"].exec("UPDATE operations SET due_ms=0 WHERE status='ready' AND failures>0");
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
