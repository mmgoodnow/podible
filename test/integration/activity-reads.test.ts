import { rpcContext, rpcToken } from "../fixtures/rpc";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { adminWebRouter } from "../../src/rpc/admin-web-router";

test("Activity hydrates only relevant operations and still reports broken links", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "activity-reads-"));
  const filename = path.join(root, "podible.sqlite");
  const db = new Database(filename);
  try {
    initializeApplication(db);
    const repo = testStores(db);
    const now = Date.now();
    const queued = repo.jobs.createJob({ type: "full_library_refresh" });
    const jobs = new Map();
    for (const status of ["completed", "cancelled", "sleeping", "failed"] as const) {
      const job = repo.jobs.createJob({ type: "indexer_feed_sync" });
      jobs.set(status, job.id);
      db.query("UPDATE operations SET status=? WHERE id=?").run(status === "completed" ? "done" : status === "sleeping" ? "waiting" : status,repo.jobs.getJobExecution(job.id)!.run_id);
    }
    const token = rpcToken(repo, "admin");
    using readonly = new Database(filename, { readonly: true });
    const reader = testStores(readonly);
    expect(reader.jobs.listActivityJobs().map(job => [job.id, job.status])).toEqual([
      [queued.id, "queued"], [jobs.get("sleeping"), "queued"], [jobs.get("failed"), "failed"],
    ]);
    expect(reader.activityReads.newerJobs([jobs.get("sleeping")]).has(jobs.get("sleeping"))).toBe(true);

    const broken = repo.jobs.createJob({ type: "indexer_feed_sync" });
    db.query("UPDATE operations SET input_json='{}' WHERE id=?").run(repo.jobs.getJobExecution(broken.id)!.run_id);
    expect(() => reader.jobs.listActivityJobs()).toThrow();
    const result = await rpcContext(reader, token, { startTime: now, providers: { "admin-web": { transmission: null } } })
      .execute(adminWebRouter.routes.ops, { includeJobs: false });
    expect(result.incidents.some(item => item.code === "execution-state-unknown")).toBe(true);
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});
