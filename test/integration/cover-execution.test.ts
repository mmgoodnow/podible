import { operationRow } from "../fixtures/operation-row";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { tickJob } from "../fixtures/native-worker";

test("SQLite cover retry after reopening reuses the paid image artifact", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "podible-cover-sqlite-"));
  const databasePath = path.join(root, "books.sqlite");
  let db = new Database(databasePath);
  initializeApplication(db);
  let repo = testStores(db);
  repo.settings.updateSettings({ ...repo.settings.ensureSettings(), libraryRoot: path.join(root, "library") });
  const book = repo.catalog.createBook({ title: "Cover recovery", author: "Fixture" });
  const job = repo.jobs.schedule({ type: "cover_generation", bookId: book.id, maxAttempts: 1 });
  let requests = 0;
  let watermarkWorks = false;
  const generate = () => tickJob({
    db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog() {},
    coverDeps: {
      generateImage: async () => { requests++; return Buffer.from("saved image"); },
      watermark: async bytes => {
        if (!watermarkWorks) throw new Error("watermark temporarily unavailable");
        return Buffer.from(bytes);
      },
    },
  }, job.id);
  try {
    await expect(generate()).rejects.toThrow("watermark temporarily unavailable");
    expect(repo.jobs.getJob(job.id)?.status).toBe("failed");
    expect(requests).toBe(1);
    expect(repo.catalog.getBookRow(book.id)?.cover_path).toBeNull();
    const runId = operationRow(repo.db, job.id)!.id;
    db.close();
    db = new Database(databasePath);
    repo = testStores(db);
    watermarkWorks = true;
    repo.jobs.retry(job.id);
    await generate();
    expect(repo.jobs.getJob(job.id)?.status).toBe("succeeded");
    expect(operationRow(repo.db, job.id)?.id).toBe(runId);
    expect(requests).toBe(1);
    expect(await readFile(repo.catalog.getBookRow(book.id)!.cover_path!, "utf8")).toBe("saved image");
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});
