import { Database } from "bun:sqlite";
import { expect, spyOn, test } from "bun:test";
import * as openLibrary from "../../src/library/openlibrary";
import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { defaultSettings } from "@podible/application/settings";
import { testWorker } from "../fixtures/native-worker";
import { notifyJobFailure } from "../../src/worker/failure";

test("job handoffs and manifestations have stable retry identities", () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const book = repo.catalog.createBook({ title: "Acceptance", author: "Test" });
  const makeJob = () => repo.createJob({ type: "import", bookId: book.id, idempotencyKey: "download:1:import" });
  expect(makeJob().id).toBe(makeJob().id);
  const makeManifestation = () => repo.assets.ensureManifestation("acquire:1:audio:0", { bookId: book.id, kind: "audio" });
  expect(makeManifestation().id).toBe(makeManifestation().id);
  expect(repo.assets.listManifestationsByBook(book.id)).toHaveLength(1);
  db.close();
});

test("superseded execution cannot publish or complete after cancellation", () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const book = repo.catalog.createBook({ title: "Acceptance", author: "Test" });
  const job = repo.createJob({ type: "acquire", bookId: book.id });
  const first = repo.getJobExecution(job.id)!;
  const fenced = repo.forExecution(() => {
    if (repo.getJobExecution(job.id)?.run_id !== first.run_id || repo.getJobStatus(job.id) === "cancelled") {
      throw new Error("Execution lost ownership");
    }
  });
  repo.markJobCancelled(job.id);
  repo.retryJob(job.id);
  expect(() => fenced.assets.addManifestation({ bookId: book.id, kind: "audio" })).toThrow("lost ownership");
  expect(() => fenced.createJob({ type: "import" })).toThrow("lost ownership");
  expect(repo.assets.listManifestationsByBook(book.id)).toHaveLength(0);
  repo.markJobCancelled(job.id);
  expect(repo.getJobStatus(job.id) === "cancelled").toBe(true);
  expect(repo.operations.get(first.run_id)?.status).toBe("cancelled");
  db.close();
});

test("durable import respects the filesystem-refresh lane", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-execution-lane-"));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  repo.updateSettings(defaultSettings({ libraryRoot: path.join(root, "library") }));
  const book = repo.catalog.createBook({ title: "Lane fixture", author: "Test" });
  const source = path.join(root, "source.pdf");
  await writeFile(source, "%PDF-fixture");
  const release = repo.bookReleases.create({
    bookId: book.id,
    mediaType: "ebook",
    provider: "fixture",
    title: book.title,
    infoHash: "b".repeat(40),
    url: "https://unused.invalid",
    status: "downloaded"
  });
  const job = repo.createJob({ type: "import", bookId: book.id, releaseId: release.id, payload: { basePath: source } });
  const activeLocks = new Set(["*"]);
  const runtime = await testWorker({ repo, getSettings: () => repo.getSettings(), activeLocks, onLog: () => {} });
  try {
    await runtime.reconcile();
    await Bun.sleep(100);
    expect(repo.getJob(job.id)?.status).toBe("queued"); // Durable lane wait releases the engine slot.
    expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(0);
    activeLocks.clear();
    const deadline = Date.now() + 3_000;
    while (repo.getJob(job.id)?.status !== "succeeded" && Date.now() < deadline) await Bun.sleep(30);
    expect(repo.assets.listAssetsByBook(book.id)).toHaveLength(1);
    expect(repo.getJob(job.id)?.status).toBe("succeeded");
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
  const repo = new BooksRepo(db);
  const job = repo.createJob({ type: "metadata_hydration", payload: {}, maxAttempts: 1 });
  repo.catalog.createBook({ title: "Notification", author: "Fixture" });
  using lookup = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockRejectedValue(new Error("original failure"));
  const ctx = { book: () => null, send: async () => ({ delivered: false }), onLog() {} };
  const runtime = await testWorker({ repo, getSettings: () => defaultSettings(), onLog() {} });
  try {
    await runtime.reconcile();
    const id = repo.getJobExecution(job.id)!.run_id;
    await runtime.stop();
    expect(lookup).toHaveBeenCalledTimes(1);
    expect(repo.operations.get(id)?.status).toBe("failed");
    const original = repo.getJob(job.id);
    await notifyJobFailure(ctx, job, new Error("old failure"));
    await notifyJobFailure(ctx, job, new Error("duplicate failure"));
    expect(repo.getJob(job.id)).toEqual(original);
    expect(original?.attempt_count).toBe(1);
    expect(original?.status).toBe("failed");
  } finally {
    await runtime.stop();
    db.close();
  }
});
