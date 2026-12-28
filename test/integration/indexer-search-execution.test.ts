import { forBookAdmission } from "../fixtures/inputs";
import { admitBookFormats } from "../../src/library/service";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import { testWorker } from "../fixtures/native-worker";
import { MockBookTorrentClient } from "../mocks/book-torrents";

async function until(check: () => boolean | Promise<boolean>) {
  const deadline = Date.now() + 5000;
  while (!(await check())) {
    if (Date.now() >= deadline) throw new Error("Indexer durability acceptance timed out");
    await Bun.sleep(15);
  }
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

test("only-provider downtime queues both media with one upstream request, and remains cancellable", async () => {
  const f = await fixture();
  let calls = 0;
  const server = Bun.serve({ port: 0, fetch() { calls++; return new Response("private error", { status: 429 }); } });
  let runtime: Awaited<ReturnType<typeof f.start>> | undefined;
  try {
    f.repo.settings.updateSettings(defaultSettings({ torznab: [{ name: "MAM", baseUrl: server.url.origin, apiKey: "secret" }] }));
    runtime = await f.start();
    const book = f.repo.catalog.createBook({ title: "Unloved", author: "Peyton Corinne" });
    const {acquisitionIds} = admitBookFormats(forBookAdmission(f.repo),book.id,["audio","ebook"],{requireResult:true});
    const jobIds = acquisitionIds.map(id => f.repo.jobs.acquisitionReceipt(id));
    await runtime.reconcile();
    await until(async () => {
      return jobIds.every(job => f.repo.operations.get(f.repo.jobs.getJobExecution(job)!.run_id)?.status === "waiting");
    });
    expect(calls).toBe(1);
    for (const [i,media] of (["audio", "ebook"] as const).entries()) {
      const id = jobIds[i]!;
      expect(f.repo.jobs.jobWaits([id]).get(id)).toContainEqual({reason:"provider-search",media});
      f.repo.operations.cancel(f.repo.jobs.getJobExecution(id)!.run_id);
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
