import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication, finalizeJobJournalMigration } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { createAdminWebRouter } from "../../src/rpc/admin-web-router";

test("Activity hydrates only relevant operations and still reports broken links", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "activity-reads-"));
  const filename = path.join(root, "podible.sqlite");
  const db = new Database(filename);
  try {
    initializeApplication(db);
    finalizeJobJournalMigration(db);
    const repo = new BooksRepo(db);
    const now = Date.now();
    const queued = repo.createJob({ type: "full_library_refresh" });
    const jobs = new Map();
    for (const status of ["completed", "cancelled", "sleeping", "failed"] as const) {
      const job = repo.createJob({ type: "indexer_feed_sync" });
      jobs.set(status, job.id);
      db.query("UPDATE operations SET status=? WHERE id=?").run(status === "completed" ? "done" : status === "sleeping" ? "waiting" : status,repo.getJobExecution(job.id)!.run_id);
    }
    using readonly = new Database(filename, { readonly: true });
    const reader = new BooksRepo(readonly);
    expect(reader.listActivityJobs().map(job => [job.id, job.status])).toEqual([
      [queued.id, "queued"], [jobs.get("sleeping"), "queued"], [jobs.get("failed"), "failed"],
    ]);
    expect(reader.activityReads.newerJobs([jobs.get("sleeping")]).has(jobs.get("sleeping"))).toBe(true);

    const broken = repo.createJob({ type: "indexer_feed_sync" });
    db.query("UPDATE operations SET input_json='{}' WHERE id=?").run(repo.getJobExecution(broken.id)!.run_id);
    expect(() => reader.listActivityJobs()).toThrow();
    const result = await createAdminWebRouter({ transmission: null }).routes.ops.handler(
      { repo: reader, startTime: now, request: new Request("http://localhost/ops"), session: { user_id: 1 } as never },
      { includeJobs: false },
    );
    expect(result.incidents.some(item => item.code === "execution-state-unknown")).toBe(true);
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});
