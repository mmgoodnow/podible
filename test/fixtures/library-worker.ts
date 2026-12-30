import { operationRow } from "./operation-row";
import { expect, spyOn } from "bun:test";
import type { Database } from "bun:sqlite";
import type { JobRow } from "../../src/app-types";
import type { ChapterAnalysisDeps } from "../../src/library/chapter-analysis";
import type { CoverGenerationDeps } from "../../src/library/cover-generation";
import * as scanner from "../../src/library/scanner";
import type { TestStores } from "./stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";

// Make only the requested retry due. In particular a reconcile handoff
// must remain queued: these tests never run the downloader or import jobs.
export async function libraryTask(db: Database, repo: TestStores, job: JobRow,
  options: { chapterDeps?: Partial<ChapterAnalysisDeps>; coverDeps?: Partial<CoverGenerationDeps> } = {},
  onLog: (message: string) => void = () => {}) {
  const run = operationRow(repo.db, job.id)!.id;
  const other = db.query<{ id: string; due_ms: number }, [string]>(
    "SELECT id, due_ms FROM operations WHERE status = 'ready' AND id <> ?",
  ).all(run);
  const due = db.query("UPDATE operations SET due_ms = ? WHERE id = ? AND status = 'ready'");
  // Dispatcher startup reads queued siblings' deadlines as ISO dates.
  const later = Date.now() + 3_600_000;
  try {
    for (const row of other) due.run(Math.max(later, row.due_ms), row.id);
    due.run(0, run);
    const tick = operationDispatcher({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog, ...options });
    expect(await tick()).toBe(true);
  } finally {
    for (const row of other) due.run(row.due_ms, row.id);
  }
}

// Lose the acknowledgement, not the task writes. Production retry policy
// must put the exact same operation back on the queue.
export async function loseLibraryReply(db: Database, repo: TestStores, job: JobRow) {
  db.exec(`CREATE TRIGGER lose_reply BEFORE UPDATE ON operations
    WHEN NEW.status = 'done' BEGIN SELECT RAISE(ABORT, 'lost library reply'); END`);
  try {
    await expect(libraryTask(db, repo, job)).rejects.toThrow("lost library reply");
    expect(repo.jobs.getJob(job.id)?.status).toBe("queued");
  } finally {
    db.exec("DROP TRIGGER lose_reply");
  }
}

export async function scanBooks(db: Database, repo: TestStores, root: string, afterScan?: () => void) {
  repo.settings.updateSettings({ ...repo.settings.ensureSettings(), libraryRoot: root });
  const job = repo.jobs.listJobsByType("full_library_refresh").find(job => job.status === "queued" || job.status === "running")
    ?? repo.jobs.schedule({ type: "full_library_refresh" });
  let result: Awaited<ReturnType<typeof scanner.scanLibraryRoot>> | undefined;
  const scan = scanner.scanLibraryRoot;
  using observation = spyOn(scanner, "scanLibraryRoot").mockImplementation(async scope => {
    result = await scan(scope);
    afterScan?.();
    return result;
  });
  await libraryTask(db, repo, job);
  expect(repo.jobs.getJob(job.id)?.status).toBe("succeeded");
  if (!result) throw new Error("Refresh did not scan the library");
  return result;
}
