import { forQueueBookSelection } from "../fixtures/inputs";
import { queueBookSelection } from "../../src/media/book-selection";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { defaultSettings } from "@podible/application/settings";
import { bookTorrentMetainfo } from "../mocks/book-torrent";
import { MockBookTorrentClient } from "../mocks/book-torrents";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { hashSessionToken } from "../../src/auth";
import { initializeApplication } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { testStores } from "../fixtures/stores";
import { testWorker } from "../fixtures/native-worker";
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
  const client = new MockBookTorrentClient(path.join(settings.libraryRoot, ".podible", "downloads"));
  client.failResumeOnce = true;
  const part = { title:book.title, provider:"fixture", guid:"book", providerGuid:"book", mediaType:"ebook", url:"https://fixture.invalid/book" };
  repo.registrationCache.put({ ...part, key:torrentCacheKeyFor(part),
    torrentBytes:bookTorrentMetainfo("book.pdf") });
  const {jobId} = queueBookSelection(forQueueBookSelection(repo),{bookId:book.id,mediaType:"ebook",parts:[part]});
  db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [jobId]);
  const failed = repo.jobs.getJob(jobId)!;
  const cancelled = repo.jobs.createJob({ type: "cover_generation", bookId:book.id, maxAttempts: 1 });
  using worker = observeJobs();
  const cover = Promise.withResolvers<Buffer>();
  const runtime = await testWorker({
    db: repo.db, getSettings: () => settings, bookTorrentClient:client, downloadNetworkAvailable:async () => true, onLog() {},
    coverDeps: { generateImage: () => cover.promise },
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
    // Only dispatch once. API correctness must not require a status-copying loop.
    await runtime.reconcile();
    const failedRun = repo.jobs.getJobExecution(failed.id)!.run_id;
    const cancelledRun = repo.jobs.getJobExecution(cancelled.id)!.run_id;
    const deadline = Date.now() + 5_000;
    while (repo.operations.get(failedRun)?.status !== "failed") {
      if (Date.now() > deadline) throw new Error("Failure did not reach the operation store");
      await Bun.sleep(10);
    }
    repo.jobs.markJobCancelled(cancelled.id);
    const failedResult = await rpc("jobs.get", { jobId: failed.id });
    expect(failedResult.job.status).toBe("failed");
    expect(client.adds).toHaveLength(1);
    expect(failedResult.job.error).toBe("book-acquisition-failed");
    expect(client.failResumeOnce).toBe(false);
    expect(worker.started.filter(row => row.id === failed.id)).toEqual([{ kind: "acquire", id: failed.id }]);
    expect(failedResult.job.error).toBe(repo.jobs.getJob(failed.id)!.error);
    expect(failedResult.job.attempt_count).toBe(1);
    const cancelledResult = await rpc("jobs.get", { jobId: cancelled.id });
    expect(cancelledResult.job.status).toBe("cancelled");
    const listed = await rpc("jobs.list", {});
    expect(listed.jobs.find((job: { id: number }) => job.id === failed.id)?.status).toBe("failed");
    expect(listed.jobs.find((job: { id: number }) => job.id === cancelled.id)?.status).toBe("cancelled");
    const download = await rpc("downloads.get", { jobId: failed.id });
    expect(download.job_status).toBe("failed");
    expect(download.job_error).toBe(repo.jobs.getJob(failed.id)!.error);
    const health = await rpc("system.health", {});
    expect(health.jobs).toEqual({ failed: 1, cancelled: 1 });
    expect(health.queueSize).toBe(0);
  } finally {
    cover.resolve(Buffer.alloc(0));
    await runtime.stop();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
}, 15_000);
