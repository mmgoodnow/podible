import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { processAcquireJob } from "../fixtures/acquisition-plans";
import { processReconcileJob, processFullLibraryRefreshJob } from "../../src/worker/maintenance";
import { processMetadataHydrationJob } from "../../src/worker/metadata-hydration";
import { processCoverGenerationJob } from "../../src/library/cover-generation";
import { processChapterAnalysisJob } from "../../src/library/chapter-analysis";
import type { JobType, JobRow } from "../../src/app-types";
import type { WorkerContext } from "../../src/worker/context";

const handlers: Array<[JobType, (ctx: WorkerContext & Parameters<typeof processChapterAnalysisJob>[0], job: JobRow) => Promise<"done">]> = [
  ["reconcile", processReconcileJob],
  ["full_library_refresh", processFullLibraryRefreshJob],
  ["metadata_hydration", processMetadataHydrationJob],
  ["cover_generation", processCoverGenerationJob],
  ["chapter_analysis", processChapterAnalysisJob],
];

test("an acquisition without a book cannot be acknowledged by the worker", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const job = repo.createJob({type:"acquire",maxAttempts:1});
  await expect(processAcquireJob({repo,getSettings:()=>repo.getSettings()},job)).rejects.toThrow();
  expect(repo.getJobStatus(job.id)).toBe("failed");
});

test.each(handlers)("%s handler leaves completion to the execution engine", async (type, handler) => {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-handler-ownership-"));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  repo.updateSettings({ ...repo.getSettings(), libraryRoot: root });
  const job = repo.createJob({ type });
  const guarded = new Proxy(repo, {
    get(target, key) {
      if (key === "markJobSucceeded" || key === "markJobFailed") {
        return () => { throw new Error("Domain handler tried to own execution lifecycle"); };
      }
      const value = Reflect.get(target, key);
      return typeof value === "function" ? value.bind(target) : value;
    },
  });
  try {
    expect(await handler({ repo: guarded, getSettings: () => repo.getSettings(), onLog() {} }, job)).toBe("done");
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});
