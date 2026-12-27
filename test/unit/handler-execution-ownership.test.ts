import { expect, spyOn, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { processReconcileJob, processFullLibraryRefreshJob } from "../../src/worker/maintenance";
import { processMetadataHydrationJob } from "../../src/worker/metadata-hydration";
import { processCoverGenerationJob } from "../../src/library/cover-generation";
import { advanceChapters } from "../../src/worker/chapter-operation";
import { workerInvoker } from "../../src/worker/invoker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

const handlers = [
  ["reconcile", processReconcileJob],
  ["full_library_refresh", processFullLibraryRefreshJob],
  ["metadata_hydration", processMetadataHydrationJob],
  ["cover_generation", processCoverGenerationJob],
  ["chapter_analysis", advanceChapters],
] as const;

test("an acquisition without a book cannot be acknowledged by the worker", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  // A nonexistent book cannot reserve a target or leave a runnable timer.
  expect(() => repo.jobs.admit({ kind: "book", bookId: 123, formats: ["audio"] })).toThrow();
  expect(await operationDispatcher({ db, getSettings: () => repo.settings.ensureSettings() })()).toBe(false);
  expect(db.query("SELECT id FROM lifecycle_acquisitions").values()).toEqual([]);
  expect(db.query("SELECT id FROM operations").values()).toEqual([]);
});

test.each(handlers)("%s handler leaves completion to the execution engine", async (type, handler) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-handler-ownership-"));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.updateSettings({ ...repo.settings.ensureSettings(), libraryRoot: root });
  const job = repo.jobs.schedule({ type, payload: type === "chapter_analysis" ? { manifestationId: 1 } : {} });
  const invoke = workerInvoker.invoke;
  const returned: unknown[] = [];
  using probe = spyOn(workerInvoker, "invoke").mockImplementation((kind, operation, dependencies, input) => {
    expect(kind).toBe(type);
    expect(Object.is(operation, handler)).toBe(true);
    for (const key of ["repo", "markJobSucceeded", "markJobFailed", "operations"])
      expect(key in dependencies).toBe(false);
    const result = invoke(kind, operation, dependencies, input);
    void Promise.resolve(result).then(value => {
      returned.push({ value, status: repo.jobs.getJobStatus(job.id) });
    }, () => {});
    return result;
  });
  try {
    expect(await operationDispatcher({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog() {} })()).toBe(true);
    expect(returned).toEqual([{ value: "done", status: "running" }]);
    expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});
