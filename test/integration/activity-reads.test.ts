import { operationRow } from "../fixtures/operation-row";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { adminWebRouter } from "../../src/rpc/admin-web-router";

test("Activity lists live acquisitions and reports unreadable operation state", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "activity-reads-"));
  const filename = path.join(root, "podible.sqlite");
  const db = new Database(filename);
  try {
    initializeApplication(db);
    const repo = testStores(db);
    const now = Date.now();
    const queued = repo.jobs.schedule({ type: "full_library_refresh" });
    const jobs = new Map();
    for (const status of ["completed", "cancelled", "sleeping", "failed"] as const) {
      const job = repo.jobs.schedule({ type: "indexer_feed_sync" });
      jobs.set(status, job.id);
      db.query("UPDATE operations SET status=? WHERE id=?").run(status === "completed" ? "done" : status === "sleeping" ? "waiting" : status,operationRow(repo.db, job.id)!.id);
    }
    const token = rpcToken(repo, "admin");
    using readonly = new Database(filename, { readonly: true });
    const reader = testStores(readonly);
    expect(reader.jobs.listActivityJobs().map(job => [job.id, job.status])).toEqual([
      [queued.id, "queued"], [jobs.get("sleeping"), "queued"], [jobs.get("failed"), "failed"],
    ]);
    expect(reader.activityReads.newerJobs([jobs.get("sleeping")]).has(jobs.get("sleeping"))).toBe(true);

    const book = repo.catalog.createBook({title:"Piranesi", author:"Susanna Clarke"});
    const admitted = repo.jobs.admit({kind:"book",bookId:book.id,formats:["audio"]}).primary!;
    const receipt = repo.jobs.acquisitionReceipt(admitted.acquisition.id);
    const activity = await rpcContext(reader, token, {startTime:now,providers:{"admin-web":{transmission:null}}})
      .execute(adminWebRouter.routes.ops, {includeJobs:false});
    expect(activity.activeAcquisitions).toContainEqual(expect.objectContaining({
      title: "Piranesi", media:"book", targetId:book.id, job:expect.objectContaining({id:receipt,type:"acquisition"}),
    }));

    const broken = repo.jobs.schedule({ type: "indexer_feed_sync", payload: {} });
    expect(reader.jobs.getJob(broken.id)?.payload_json).toBe("{}");
    // The stored value is a valid SQLite integer but outside the range of
    // an ISO timestamp. Activity must report an incomplete read.
    db.query("UPDATE operations SET status='waiting',due_ms=9000000000000000 WHERE receipt=?").run(broken.id);
    expect(() => reader.jobs.listActivityJobs()).toThrow();
    const result = await rpcContext(reader, token, { startTime: now, providers: { "admin-web": { transmission: null } } })
      .execute(adminWebRouter.routes.ops, { includeJobs: false });
    expect(result.incidents.some(item => item.code === "execution-state-unknown")).toBe(true);
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});
