import { operationRow } from "../fixtures/operation-row";
import { Database } from "bun:sqlite";
import { expect, spyOn, test } from "bun:test";
import * as openLibrary from "../../src/library/openlibrary";
import { initializeApplication } from "../../src/db";
import { storesForJobs, testStores } from "../fixtures/stores";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { defaultSettings } from "@podible/application/settings";
import { testWorker } from "../fixtures/native-worker";
import { deliverNextNotification } from "../../src/notifications/delivery";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { LibraryStore } from "../../src/db/library-store";
import { LostLease } from "../../src/runtime/lease";
import { importRouter } from "../../src/rpc/import-router";
import { rpcContext, rpcToken } from "../fixtures/rpc";

test("direct operations and manifestations have stable retry identities", () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const book = repo.catalog.createBook({ title: "Acceptance", author: "Test" });
  const schedule = () => repo.jobs.schedule({ type: "cover_generation", bookId: book.id, idempotencyKey: "cover:" + book.id });
  expect(schedule().id).toBe(schedule().id);
  const makeManifestation = () => repo.assets.ensureManifestation("acquire:1:audio:0", { bookId: book.id, kind: "audio" });
  expect(makeManifestation().id).toBe(makeManifestation().id);
  expect(repo.assets.listManifestationsByBook(book.id)).toHaveLength(1);
  db.close();
});

test("a cancelled writer stays fenced after the same operation is retried", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const book = repo.catalog.createBook({ title: "Acceptance", author: "Test" });
  const receipt = repo.jobs.schedule({ type: "metadata_hydration" });
  const id = operationRow(repo.db, receipt.id)!.id;
  const entered = Promise.withResolvers<void>(), release = Promise.withResolvers<void>();
  using scopes = spyOn(LibraryStore.prototype, "guarded");
  using lookup = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockImplementation(async () => {
    entered.resolve();
    await release.promise;
    return {};
  });
  const tick = operationDispatcher({ db, getSettings: () => repo.settings.ensureSettings(), onLog() {} });
  const pending = tick();
  try {
    await Promise.race([entered.promise, pending.then(() => { throw Error("Hydration did not start"); })]);
    const scoped = scopes.mock.results[0]!.value;
    if (!(scoped instanceof LibraryStore)) throw Error("Missing scoped writer");
    const fenced = storesForJobs(db, scoped);
    const first = repo.operations.get(id)!.lease;
    expect(first).toBeString();
    repo.jobs.cancel(receipt.id);
    repo.jobs.retry(receipt.id);
    expect(repo.operations.get(id)).toMatchObject({ status: "ready", lease: null });
    expect(() => fenced.assets.addManifestation({ bookId: book.id, kind: "audio" })).toThrow(LostLease);
    expect(() => fenced.jobs.schedule({ type: "cover_generation" })).toThrow(LostLease);
    expect(repo.assets.listManifestationsByBook(book.id)).toHaveLength(0);
    expect(await tick()).toBe(false);
  } finally {
    release.resolve();
    await expect(pending).rejects.toThrow(LostLease);
  }
  expect(repo.operations.get(id)).toMatchObject({ status: "ready", failures: 0 });
  expect(await tick()).toBe(true);
  expect(repo.operations.get(id)).toMatchObject({ status: "done", lease: null });
  expect(lookup).toHaveBeenCalledTimes(2);
});

test("durable import respects the filesystem-refresh lane", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-execution-lane-"));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.updateSettings(defaultSettings({ libraryRoot: path.join(root, "library") }));
  const book = repo.catalog.createBook({ title: "Lane fixture", author: "Test" });
  await mkdir(path.join(root, "library"),{recursive:true});
  const source = path.join(root, "library", "source.pdf");
  await writeFile(source, "%PDF-fixture");
  const rpc = rpcContext(repo, rpcToken(repo, "admin"));
  const { jobId, release } = await rpc.execute(importRouter.routes.manual,
    { bookId: book.id, mediaType: "ebook", path: source }, "import.manual");
  const job = repo.jobs.getJob(jobId)!;
  expect(job.type).toBe("local_files");
  expect(job.release_id).toBe(release.id);
  const activeLocks = new Set(["*"]);
  const runtime = await testWorker({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), activeLocks, onLog: () => {} });
  try {
    await runtime.reconcile();
    await Bun.sleep(100);
    expect(repo.jobs.getJob(job.id)?.status).toBe("queued"); // Durable lane wait releases the engine slot.
    expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(0);
    activeLocks.clear();
    const deadline = Date.now() + 3_000;
    while (repo.jobs.getJob(job.id)?.status !== "succeeded" && Date.now() < deadline) await Bun.sleep(30);
    expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(1);
    expect(repo.jobs.getJob(job.id)?.status).toBe("succeeded");
  } finally {
    activeLocks.clear();
    await runtime.stop();
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});

test("failure notifications cannot mutate authoritative execution status or attempts", async () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const job = repo.jobs.schedule({ type: "metadata_hydration", payload: {}, maxAttempts: 1 });
  repo.catalog.createBook({ title: "Notification", author: "Fixture" });
  using lookup = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockRejectedValue(new Error("original failure"));
  const settings = repo.settings.ensureSettings();
  settings.notifications.delivery = "live";
  settings.notifications.pushover = { enabled: true, lifecycleEnabled: true, apiToken: "fixture", userKey: "fixture" };
  repo.settings.updateSettings(settings);
  const runtime = await testWorker({ db: repo.db, getSettings: () => defaultSettings(), onLog() {} });
  try {
    await runtime.reconcile();
    const id = operationRow(repo.db, job.id)!.id;
    await runtime.stop();
    expect(lookup).toHaveBeenCalledTimes(1);
    expect(repo.operations.get(id)?.status).toBe("failed");
    const original = repo.jobs.getJob(job.id);
    const outbox = repo.notifications.delivery;
    const failure = { title: "Failed", message: original!.error! };
    const now = new Date().toISOString();
    outbox.enqueue(id, failure, [], now);
    outbox.enqueue(id, failure, [], now);
    const transport = { fetcher: async () => new Response(null, { status: 401 }) };
    expect(await deliverNextNotification(outbox, transport)).toMatchObject({ state: "failed", reason: "http_401" });
    expect(await deliverNextNotification(outbox, transport)).toBeNull();
    expect(repo.jobs.getJob(job.id)).toEqual(original);
    expect(original?.attempt_count).toBe(1);
    expect(original?.status).toBe("failed");
  } finally {
    await runtime.stop();
    db.close();
  }
});
