import { createOperationRuntime } from "../../src/worker/operation-runtime";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import type { BooksRepo } from "../../src/repo";

export type WorkerHost = Parameters<typeof operationDispatcher>[0] & { repo: BooksRepo };

// Single-turn fixtures must not mistake another job's successful tick for
// their own. Admission claims synchronously, before yielding to the operation.
export async function tickJob(host: WorkerHost, jobId: number, options?: Parameters<typeof operationDispatcher>[1]) {
  const { repo } = host;
  const id = repo.getJobExecution(jobId)?.run_id;
  if (!id) throw Error("Missing execution for job " + jobId);
  const before = repo.operations.get(id)!;
  const pending = operationDispatcher(host, options)();
  const admitted = repo.operations.get(id)!;
  const ran = await pending;
  if (!ran || !admitted.lease || admitted.lease === before.lease)
    throw Error("Expected scheduler to admit " + id + " (" + before.status + " at " + before.stage + ")");
  return ran;
}

type Options = NonNullable<Parameters<typeof createOperationRuntime>[3]> & {
  torrentCompletionDirectory?: string;
  signalTransfers?: boolean;
  plexEventFetcher?: typeof fetch;
};

export async function testWorker(context: WorkerHost, options: Options = {}) {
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
