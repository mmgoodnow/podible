import { Database } from "bun:sqlite";
import { expect, spyOn, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { finalizeJobJournalMigration, runMigrations } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { defaultSettings } from "../../src/settings";
import { processAcquireJob } from "../../src/worker/acquire";
import { createJobExecutionRuntime } from "../../src/worker/execution";
import bencode from "bencode";
import { MockBookTorrentClient } from "../mocks/book-torrents";

async function until(check: () => boolean | Promise<boolean>) {
  const deadline = Date.now() + 5000;
  while (!(await check())) {
    if (Date.now() >= deadline) throw new Error("Indexer durability acceptance timed out");
    await Bun.sleep(15);
  }
}

function torrent(name: string) {
  return bencode.encode({ info: { name, length: 10, "piece length": 16384, pieces: Buffer.alloc(20, 1) } });
}

async function fixture(native = false) {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-indexer-execution-"));
  const db = new Database(path.join(root, "books.sqlite"));
  runMigrations(db);
  if (native) finalizeJobJournalMigration(db);
  const repo = new BooksRepo(db);
  const logs: string[] = [];
  const libraryRoot = path.join(root, "library");
  const bookTorrentClient = new MockBookTorrentClient(path.join(libraryRoot, ".podible", "downloads"));
  const context = { repo, bookTorrentClient, getSettings: () => ({ ...repo.getSettings(), libraryRoot }), onLog: (line: string) => { logs.push(line); }, activeLocks: new Set<string>() };
  const start = () => createJobExecutionRuntime(context, path.join(root, "execution.sqlite"), {
    retryDelayMs: 1,
    processJob: (ctx, job) => job.type === "acquire" ? processAcquireJob(ctx, job) : Promise.resolve("done" as const),
  });
  return { db, repo, context, bookTorrentClient, logs, start, async close() { db.close(); await rm(root, { recursive: true, force: true }); } };
}

test.each(["Reflow", "SQLite"])("a queued ebook outage survives %s restart while completed audio work is preserved", async engine => {
  const native = engine === "SQLite";
  const f = await fixture(native);
  const calls = { audio: 0, ebook: 0, torrents: 0 };
  let recovered = false;
  const server = Bun.serve({ port: 0, fetch(request) {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/torrent/")) {
      calls.torrents++;
      return new Response(torrent(url.pathname.endsWith("audio") ? "dune.m4b" : "dune.epub"));
    }
    const media = url.searchParams.get("cat") === "3030" ? "audio" : "ebook";
    calls[media]++;
    if (media === "ebook" && !recovered) return new Response("upstream credential details must not escape", { status: 429, headers: { "Retry-After": "60" } });
    const download = new URL(`/torrent/${media}`, request.url);
    return new Response(`<rss><channel><item><title>Dune Frank Herbert [${media === "audio" ? "M4B" : "EPUB"}]</title><enclosure url="${download}" length="100" /></item></channel></rss>`);
  } });
  let runtime: Awaited<ReturnType<typeof f.start>> | undefined;
  let clock: ReturnType<typeof spyOn<typeof Date, "now">> | undefined;
  try {
    f.repo.updateSettings(defaultSettings({
      torznab: [{ name: "MAM", baseUrl: server.url.origin, apiKey: "private-key", categories: { audio: "3030", ebook: "7020" } }],
    }));
    if (native) f.repo.useOperationJobs();
    else runtime = await f.start();
    const book = f.repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    const job = f.repo.createJob({ type: "acquire", bookId: book.id, maxAttempts: 5, payload: { bookId: book.id, media: ["audio", "ebook"], requireResult: true } });
    if (!runtime) {
      const id = f.repo.getJobExecution(job.id)!.run_id;
      expect(await operationDispatcher(f.context)()).toBe(true);
      expect(f.repo.operations.get(id)).toMatchObject({ stage: "wait-provider", status: "waiting", failures: 0 });
      expect(f.repo.jobWaits([job.id]).get(job.id)).toEqual([{ reason: "provider-search", media: "ebook" }]);
      expect(calls).toEqual({ audio: 1, ebook: 1, torrents: 1 });
      const reopened = new BooksRepo(f.db);
      recovered = true;
      const realNow = Date.now.bind(Date);
      clock = spyOn(Date, "now").mockImplementation(() => realNow() + 61_000);
      const next = operationDispatcher({ ...f.context, repo: reopened });
      expect(await next()).toBe(true);
      expect(reopened.getJobStatus(job.id)).toBe("succeeded");
      expect(calls).toEqual({ audio: 1, ebook: 2, torrents: 2 });
      expect(reopened.listJobsByType("download")).toHaveLength(2);
      expect(reopened.jobWaits([job.id]).size).toBe(0);
      expect(reopened.listJobCommands()).toEqual([]);
      expect(new Set(f.bookTorrentClient.adds).size).toBe(2);
      return;
    }
    await runtime.reconcile();
    await until(async () => {
      const link = f.repo.getJobExecution(job.id);
      return Boolean(link && (await runtime!.engine.getRunStatus(link.run_id))?.run.status === "sleeping");
    });
    const runId = f.repo.getJobExecution(job.id)!.run_id;
    const before = await runtime.engine.getRunStatus(runId);
    expect(Array.isArray(before!.steps.find((step) => step.name === "audio:search")!.output)).toBe(true);
    expect(before!.steps.find((step) => step.name === "ebook:search")!.output).toMatchObject({ kind: "indexer-search-deferred", results: [], failures: [{ status: 429 }] });
    expect(before!.steps.find((step) => step.name === "ebook:search")!.attempts).toBe(1);
    expect(before!.steps.find((step) => step.name === "ebook:search:wait:0")!.status).toBe("sleeping");
    expect(f.repo.bookReleases.forBook(book.id)).toHaveLength(1);
    expect(f.bookTorrentClient.adds).toHaveLength(1);
    expect(f.context.activeLocks.size).toBe(0);
    expect(calls).toEqual({ audio: 1, ebook: 1, torrents: 1 });
    expect(JSON.stringify(before!.steps.filter((step) => step.name.startsWith("ebook:search")))).not.toContain("private-key");
    expect(f.logs.join("\n")).not.toContain("upstream credential details");

    await runtime.stop();
    runtime = await f.start();
    await runtime.reconcile();
    await Bun.sleep(650);
    expect((await runtime.engine.getRunStatus(runId))!.run.status).toBe("sleeping");
    expect(calls).toEqual({ audio: 1, ebook: 1, torrents: 1 });
    expect(f.repo.getJob(job.id)?.status).not.toBe("failed");

    recovered = true;
    const realNow = Date.now.bind(Date);
    clock = spyOn(Date, "now").mockImplementation(() => realNow() + 61_000);
    await until(() => f.repo.getJob(job.id)?.status === "succeeded");
    const after = await runtime.engine.getRunStatus(runId);
    expect(after!.run.status).toBe("completed");
    expect(calls).toEqual({ audio: 1, ebook: 2, torrents: 2 });
    expect(f.bookTorrentClient.adds).toHaveLength(2);
    expect(new Set(f.bookTorrentClient.adds).size).toBe(2);
    expect(f.repo.bookReleases.forBook(book.id)).toHaveLength(2);
    expect(f.repo.assets.listManifestationsByBook(book.id)).toHaveLength(2);
    expect(f.repo.listJobsByType("download")).toHaveLength(2);
    expect(after!.steps.find((step) => step.name === "ebook:search:retry:1")!.attempts).toBe(1);
    expect(Array.isArray(after!.steps.find((step) => step.name === "ebook:search:retry:1")!.output)).toBe(true);
    expect(after!.steps.find((step) => step.name === "ebook:selection:retry:1")!.status).toBe("completed");
    expect(after!.steps.find((step) => step.name === "ebook:search:wait:0")!.status).toBe("completed");
  } finally {
    if (runtime) await runtime.stop();
    clock?.mockRestore();
    await server.stop(true);
    await f.close();
  }
}, 15_000);

test("only-provider downtime queues both media with one upstream request, and remains cancellable", async () => {
  const f = await fixture();
  let calls = 0;
  const server = Bun.serve({ port: 0, fetch() { calls++; return new Response("private error", { status: 429 }); } });
  let runtime: Awaited<ReturnType<typeof f.start>> | undefined;
  try {
    f.repo.updateSettings(defaultSettings({ torznab: [{ name: "MAM", baseUrl: server.url.origin, apiKey: "secret" }] }));
    runtime = await f.start();
    const book = f.repo.catalog.createBook({ title: "Unloved", author: "Peyton Corinne" });
    const job = f.repo.createJob({ type: "acquire", bookId: book.id, payload: { bookId: book.id, requireResult: true } });
    await runtime.reconcile();
    await until(async () => {
      const link = f.repo.getJobExecution(job.id);
      return Boolean(link && (await runtime!.engine.getRunStatus(link.run_id))?.run.status === "sleeping");
    });
    const runId = f.repo.getJobExecution(job.id)!.run_id;
    const status = await runtime.engine.getRunStatus(runId);
    expect(calls).toBe(1);
    for (const media of ["audio", "ebook"]) {
      expect(status!.steps.find((step) => step.name === `${media}:search`)!.attempts).toBe(1);
      expect(status!.steps.find((step) => step.name === `${media}:search:wait:0`)!.status).toBe("sleeping");
      expect(status!.steps.some((step) => step.name === `${media}:selection`)).toBe(false);
    }
    expect(f.context.activeLocks.size).toBe(0);
    f.repo.markJobCancelled(job.id, "User cancelled queued indexer search");
    await runtime.reconcile();
    await until(async () => (await runtime!.engine.getRunStatus(runId))!.run.status === "cancelled");
    expect(f.repo.getJob(job.id)?.status).toBe("cancelled");
    expect(calls).toBe(1);
    expect(f.repo.bookReleases.forBook(book.id)).toHaveLength(0);
  } finally {
    if (runtime) await runtime.stop();
    await server.stop(true);
    await f.close();
  }
}, 10_000);

test("configuration failures avoid generic retries and explicit retry probes again after credential repair", async () => {
  const f = await fixture();
  let calls = 0;
  let repaired = false;
  const server = Bun.serve({ port: 0, fetch() { calls++; return repaired ? new Response("<rss><channel></channel></rss>") : new Response("mam_id=private", { status: 403 }); } });
  let runtime: Awaited<ReturnType<typeof f.start>> | undefined;
  let clock: ReturnType<typeof spyOn<typeof Date, "now">> | undefined;
  try {
    f.repo.updateSettings(defaultSettings({ torznab: [{ name: "MAM", baseUrl: server.url.origin, apiKey: "private-key" }] }));
    runtime = await f.start();
    const book = f.repo.catalog.createBook({ title: "Unloved", author: "Peyton Corinne" });
    const job = f.repo.createJob({ type: "acquire", bookId: book.id, maxAttempts: 5, payload: { bookId: book.id, media: ["audio"] } });
    await runtime.reconcile();
    await until(() => f.repo.getJob(job.id)?.status === "failed");
    const runId = f.repo.getJobExecution(job.id)!.run_id;
    const status = await runtime.engine.getRunStatus(runId);
    expect(calls).toBe(1);
    expect(status!.steps.find((step) => step.name === "audio:search")!.attempts).toBe(1);
    expect(status!.steps.some((step) => step.name.includes(":wait:"))).toBe(false);
    expect(f.repo.getJob(job.id)?.error).toContain("HTTP 403");
    expect(f.repo.getJob(job.id)?.error).toContain("credentials");
    expect(f.repo.getJob(job.id)?.error).not.toContain("no usable release");
    expect(f.logs.join("\n")).not.toContain("private-key");
    expect(f.logs.join("\n")).not.toContain("mam_id=private");

    f.repo.retryJob(job.id);
    await runtime.reconcile();
    await until(() => f.repo.getJob(job.id)?.status === "failed");
    expect(calls).toBe(1); // Cached configuration failure prevents an immediate retry storm.
    expect((await runtime.engine.getRunStatus(runId))!.steps.find((step) => step.name === "audio:search:retry:1")!.attempts).toBe(1);

    repaired = true;
    const realNow = Date.now.bind(Date);
    clock = spyOn(Date, "now").mockImplementation(() => realNow() + 61_000);
    f.repo.retryJob(job.id);
    await runtime.reconcile();
    await until(() => f.repo.getJob(job.id)?.status === "succeeded");
    expect(f.repo.getJobExecution(job.id)!.run_id).toBe(runId);
    expect(calls).toBe(2);
    expect((await runtime.engine.getRunStatus(runId))!.steps.find((step) => step.name === "audio:search:retry:2")!.output).toEqual([]);
  } finally {
    if (runtime) await runtime.stop();
    clock?.mockRestore();
    await server.stop(true);
    await f.close();
  }
}, 10_000);
