import { expect, spyOn } from "bun:test";
import { workerInvoker } from "../../src/worker/invoker";
import type { TestStores } from "./stores";
import type { RetentionAdapters } from "../../src/media/retention-policy";
import type { TvRetentionAdapters } from "../../src/media/tv-retention";
import { tickJob } from "./native-worker";

// Measure the actual handler (not the scheduler's lease and completion writes).
export async function runCleanup(repo: TestStores, jobId: number, retentionAdapters: RetentionAdapters,
  tvRetentionAdapters?: TvRetentionAdapters, observe?: { before(): void; after(): void }) {
  const invoke = workerInvoker.invoke;
  let result: unknown, observed: Promise<void> | undefined;
  using probe = spyOn(workerInvoker, "invoke").mockImplementation((kind, operation, dependencies, input) => {
    expect(kind).toBe("retention_cleanup");
    expect(input).toMatchObject({ id: jobId });
    observe?.before();
    const dispatched = invoke(kind, operation, dependencies, input);
    observed = Promise.resolve(dispatched).then(value => {
      result = value;
      observe?.after();
    }, () => {});
    return dispatched;
  });
  await tickJob({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), retentionAdapters, tvRetentionAdapters }, jobId);
  await observed;
  expect(result).toBe("done");
  expect(repo.jobs.getJobStatus(jobId)).toBe("succeeded");
  return result;
}
