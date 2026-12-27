import { defaultSettings } from "@podible/application/settings";
import { expect, spyOn, test } from "bun:test";
import * as openLibrary from "../../src/library/openlibrary";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { Database } from "bun:sqlite";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { hashSessionToken } from "../../src/auth";
import { initializeApplication } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { testStores } from "../fixtures/stores";
import { observeJobs } from "../fixtures/worker-observer";

test("job RPC reads operation failures and cancellation without a reconciliation pump", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-job-api-authority-"));
  const db = new Database(path.join(root, "books.sqlite"));
  initializeApplication(db);
  const repo = testStores(db);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "authority-admin", username: "admin", displayName: "Admin", isAdmin: true });
  const token = "journal-authority-test";
  repo.identity.createSession(user.id, hashSessionToken(token), new Date(Date.now() + 60_000).toISOString());
  const book = repo.catalog.createBook({title:"Fixture", author:"Fixture"});
  const settings = defaultSettings({ libraryRoot: await realpath(root) });
  const failed = repo.jobs.schedule({ type: "metadata_hydration", maxAttempts: 1 });
  using lookup = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockRejectedValue(new Error("private provider failure"));
  using worker = observeJobs();
  const tick = operationDispatcher({ db, getSettings: () => settings, onLog() {} }, {
    async observeDisk() { throw new Error("probe timed out"); },
  });
  const handler = createPodibleFetchHandler(repo.db, Date.now());
  const rpc = async (method: string, params: unknown) => {
    const response = await handler(new Request("http://localhost/rpc", {
      method: "POST", headers: { "Content-Type": "application/json", cookie: `podible_session=${token}` },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
    }));
    expect(response.status).toBe(200);
    const body = await response.json() as any;
    expect(body.error).toBeUndefined();
    return body.result;
  };
  try {
    // No timer or second dispatch can reconcile the exposed status for us.
    await expect(tick()).rejects.toThrow("Open Library metadata hydration failed");
    expect(lookup).toHaveBeenCalledTimes(1);
    const cancelled = repo.jobs.schedule({ type: "cover_generation", bookId: book.id });
    repo.jobs.cancel(cancelled.id);
    const failedResult = await rpc("jobs.get", { jobId: failed.id });
    expect(failedResult.job.status).toBe("failed");
    expect(failedResult.job.error).toBe("metadata_hydration-failed");
    expect(worker.started).toEqual([{ kind: "metadata_hydration", id: failed.id }]);
    expect(failedResult.job.error).toBe(repo.jobs.getJob(failed.id)!.error);
    expect(failedResult.job.attempt_count).toBe(1);
    const cancelledResult = await rpc("jobs.get", { jobId: cancelled.id });
    expect(cancelledResult.job.status).toBe("cancelled");
    const listed = await rpc("jobs.list", {});
    expect(listed.jobs.find((job: { id: number }) => job.id === failed.id)?.status).toBe("failed");
    expect(listed.jobs.find((job: { id: number }) => job.id === cancelled.id)?.status).toBe("cancelled");
    const health = await rpc("system.health", {});
    expect(health.jobs).toEqual({ failed: 1, cancelled: 1 });
    expect(health.queueSize).toBe(0);

    // Acquisition receipts expose the same authoritative failure directly.
    // Failure before any transfer must never fabricate a download.
    const { acquisition } = repo.jobs.admit({ kind: "book", bookId: book.id, formats: ["ebook"] }).primary!;
    const jobId = repo.jobs.acquisitionReceipt(acquisition.id);
    expect(db.run("UPDATE operations SET failures=4 WHERE receipt=? AND status='ready'", [jobId]).changes).toBe(1);
    await expect(tick()).rejects.toThrow("probe timed out");
    const acquired = await rpc("jobs.get", { jobId });
    expect(acquired.job).toMatchObject({ type: "acquisition", status: "failed", error: "provider-unavailable",
      attempt_count: 5, book_id: book.id, id: jobId });
    expect(JSON.parse(acquired.job.payload_json)).toEqual({ acquisitionId: acquisition.id });
    expect(await rpc("downloads.list", {})).toEqual({ downloads: [] });
    expect(worker.started).toHaveLength(1);
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
}, 15_000);
