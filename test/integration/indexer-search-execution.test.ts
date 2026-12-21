import { forBookAdmission } from "../fixtures/inputs";
import { admitBookFormats } from "../../src/library/service";
import { Database } from "bun:sqlite";
import { expect, spyOn, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { testWorker } from "../fixtures/native-worker";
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

async function fixture() {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-indexer-execution-"));
  const db = new Database(path.join(root, "books.sqlite"));
  initializeApplication(db);
  const repo = testStores(db);
  const logs: string[] = [];
  const libraryRoot = path.join(root, "library");
  const bookTorrentClient = new MockBookTorrentClient(path.join(libraryRoot, ".podible", "downloads"));
  const context = { db: repo.db, bookTorrentClient, getSettings: () => ({ ...repo.settings.ensureSettings(), libraryRoot }), onLog: (line: string) => { logs.push(line); }, activeLocks: new Set<string>() };
  const start = () => testWorker(context);
  return { db, repo, context, bookTorrentClient, logs, start, async close() { db.close(); await rm(root, { recursive: true, force: true }); } };
}

test.each(["audio","ebook","waiting"] as const)("active acquisition rejects legacy checkpoint key: %s", async key => {
  const f = await fixture();
  try {
    const bookId = f.repo.catalog.createBook({title:"Fixture",author:"Author"}).id;
    const job = f.repo.jobs.createJob({type:"acquire",bookId,payload:{bookId,media:["ebook"]}});
    const id = f.repo.jobs.getJobExecution(job.id)!.run_id;
    const state = {v:1,book:bookId,[key]:key === "waiting" ? ["ebook"] : "queued"};
    expect(f.db.run("UPDATE operations SET state_json=? WHERE id=?", [JSON.stringify(state),id]).changes).toBe(1);
    await expect(operationDispatcher(f.context)()).rejects.toThrow(key);
    expect(f.bookTorrentClient.adds).toEqual([]);
  } finally { await f.close(); }
});

test.each(["completed","audio"] as const)("retry leaves the completed ebook alone: %s", async scenario => {
  const f = await fixture();
  const categories:string[] = [];
  const server = Bun.serve({port:0,fetch(request) {
    categories.push(new URL(request.url).searchParams.get("cat") ?? "");
    return new Response("<rss><channel></channel></rss>");
  }});
  try {
    f.repo.settings.updateSettings(defaultSettings({torznab:[{name:"Fixture", baseUrl:server.url.origin,
      apiKey:"fixture",categories:{audio:"3030",ebook:"7020"}}]}));
    const bookId = f.repo.catalog.createBook({title:"Fixture",author:"Author"}).id;
    const completed = scenario === "completed";
    const job = f.repo.jobs.createJob({type:"acquire", bookId, payload:{bookId,media:[completed ? "ebook" : "audio"]}});
    const id = f.repo.jobs.getJobExecution(job.id)!.run_id;
    const claim = f.repo.operations.claim("acquire",{id,concurrency:1,leaseMs:30_000})!;
    f.repo.operations.checkpoint(claim,{v:1,book:bookId,...(completed && {completed:true})},"select");
    f.repo.operations.advance(claim,()=>({to:"retry",at:Date.now(),limit:1,reason:"provider-unavailable"}));
    const repo = testStores(f.db);
    repo.jobs.retryJob(job.id);
    await operationDispatcher({...f.context,db: repo.db})();
    expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
    expect(new Set(categories)).toEqual(new Set(completed ? [] : ["3030"]));
    expect(f.bookTorrentClient.adds).toEqual([]);
  } finally {
    await server.stop(true);
    await f.close();
  }
});

test("a queued ebook outage survives restart while the audio transfer stays attached", async () => {
  const realNow = Date.now.bind(Date);
  let offset = 0;
  using clock = spyOn(Date, "now").mockImplementation(() => realNow() + offset);
  const f = await fixture();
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
  try {
    f.repo.settings.updateSettings(defaultSettings({
      torznab: [{ name: "MAM", baseUrl: server.url.origin, apiKey: "private-key", categories: { audio: "3030", ebook: "7020" } }],
    }));
    const book = f.repo.catalog.createBook({ title: "Dune", author: "Frank Herbert" });
    const {jobIds} = admitBookFormats(forBookAdmission(f.repo),book.id,["audio","ebook"],{requireResult:true});
    const job = f.repo.jobs.getJob(jobIds[1]!)!;
    f.db.run("UPDATE jobs SET max_attempts=1 WHERE id=?", [job.id]);
    expect(await operationDispatcher(f.context)()).toBe(true);
    const audio = f.repo.jobs.getJobExecution(jobIds[0]!)!.run_id;
    expect(f.repo.operations.get(audio)).toMatchObject({stage:"observe-transfer",status:"waiting",failures:0});
      const id = f.repo.jobs.getJobExecution(job.id)!.run_id;
      expect(await operationDispatcher(f.context)()).toBe(true);
      expect(f.repo.operations.get(id)).toMatchObject({ stage: "wait-provider", status: "waiting", failures: 0 });
      expect(f.repo.jobs.jobWaits([job.id]).get(job.id)).toEqual([{ reason: "provider-search", media: "ebook" }]);
      expect(calls).toEqual({ audio: 1, ebook: 1, torrents: 1 });
      const reopened = testStores(f.db);
      recovered = true;
      offset = 61_000;
      const next = operationDispatcher({ ...f.context, db: reopened.db });
      for (let i=0;i<2 && reopened.operations.get(id)?.stage==="wait-provider";i++)
        expect(await next()).toBe(true);
      for (const run of [audio,id])
        expect(reopened.operations.get(run)).toMatchObject({stage:"observe-transfer",status:"waiting",failures:0});
      expect(calls).toEqual({ audio: 1, ebook: 2, torrents: 2 });
      expect(reopened.jobs.listJobsByType("download")).toHaveLength(0);
      expect(reopened.jobs.jobWaits([job.id]).size).toBe(0);
      expect(reopened.jobs.listExecutionJobs().every(job => reopened.jobs.getJobExecution(job.id) !== null)).toBe(true);
      expect(f.bookTorrentClient.adds).toHaveLength(2);
      expect(new Set(f.bookTorrentClient.adds).size).toBe(2);
      expect(f.logs.join("\n")).not.toContain("upstream credential details");
  } finally {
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
    f.repo.settings.updateSettings(defaultSettings({ torznab: [{ name: "MAM", baseUrl: server.url.origin, apiKey: "secret" }] }));
    runtime = await f.start();
    const book = f.repo.catalog.createBook({ title: "Unloved", author: "Peyton Corinne" });
    const {jobIds} = admitBookFormats(forBookAdmission(f.repo),book.id,["audio","ebook"],{requireResult:true});
    await runtime.reconcile();
    await until(async () => {
      return jobIds.every(job => f.repo.operations.get(f.repo.jobs.getJobExecution(job)!.run_id)?.status === "waiting");
    });
    expect(calls).toBe(1);
    for (const [i,media] of (["audio", "ebook"] as const).entries()) {
      const id = jobIds[i]!;
      expect(f.repo.jobs.jobWaits([id]).get(id)).toContainEqual({reason:"provider-search",media});
      f.repo.jobs.markJobCancelled(id, "User cancelled queued indexer search");
    }
    expect(f.context.activeLocks.size).toBe(0);
    await runtime.reconcile();
    for (const id of jobIds) expect(f.repo.jobs.getJobStatus(id)).toBe("cancelled");
    expect(calls).toBe(1);
    expect(f.repo.bookReleases.forBook(book.id)).toHaveLength(0);
  } finally {
    if (runtime) await runtime.stop();
    await server.stop(true);
    await f.close();
  }
}, 10_000);

test("configuration failures avoid generic retries and explicit retry probes again after credential repair", async () => {
  const realNow = Date.now.bind(Date);
  let offset = 0;
  using clock = spyOn(Date, "now").mockImplementation(() => realNow() + offset);
  const f = await fixture();
  let calls = 0;
  let repaired = false;
  const server = Bun.serve({ port: 0, fetch() { calls++; return repaired ? new Response("<rss><channel></channel></rss>") : new Response("mam_id=private", { status: 403 }); } });
  let runtime: Awaited<ReturnType<typeof f.start>> | undefined;
  try {
    f.repo.settings.updateSettings(defaultSettings({ torznab: [{ name: "MAM", baseUrl: server.url.origin, apiKey: "private-key" }] }));
    runtime = await f.start();
    const book = f.repo.catalog.createBook({ title: "Unloved", author: "Peyton Corinne" });
    const job = f.repo.jobs.createJob({ type: "acquire", bookId: book.id, maxAttempts: 1, payload: { bookId: book.id, media: ["audio"] } });
    await runtime.reconcile();
    await until(() => f.repo.jobs.getJob(job.id)?.status === "failed");
    const runId = f.repo.jobs.getJobExecution(job.id)!.run_id;
    expect(calls).toBe(1);
    expect(f.repo.operations.get(runId)).toMatchObject({status:"failed",failures:1});
    expect(f.repo.jobs.getJob(job.id)?.error).not.toContain("no usable release");
    expect(f.logs.join("\n")).not.toContain("private-key");
    expect(f.logs.join("\n")).not.toContain("mam_id=private");

    f.repo.jobs.retryJob(job.id);
    await runtime.reconcile();
    await until(() => f.repo.jobs.getJob(job.id)?.status === "failed");
    expect(calls).toBe(1); // Cached configuration failure prevents an immediate retry storm.
    expect(f.repo.jobs.getJobExecution(job.id)?.run_id).toBe(runId);

    repaired = true;
    offset = 61_000;
    f.repo.jobs.retryJob(job.id);
    await runtime.reconcile();
    await until(() => f.repo.jobs.getJob(job.id)?.status === "succeeded");
    expect(f.repo.jobs.getJobExecution(job.id)?.run_id).toBe(runId);
    expect(calls).toBe(2);
  } finally {
    if (runtime) await runtime.stop();
    await server.stop(true);
    await f.close();
  }
}, 10_000);
