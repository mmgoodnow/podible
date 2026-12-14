import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { runMigrations } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { runWorker } from "../../src/worker";

test("pending copy checks run even when the old scheduler cannot reconcile", async () => {
  using db = new Database(":memory:");
  runMigrations(db);
  const repo = new BooksRepo(db);
  const settings = repo.ensureSettings();
  const kind = "dispatch-selected-copies";
  const scope = { media: "ebook", targetId: repo.catalog.createBook({ title: "Fixture", author: "Test" }).id };
  // The original asset was removed, so dispatch should settle without a reuse job.
  for (let i = 0; i < 10; i++) repo.operations.enqueue("work:" + i, kind, "enqueue", { scope, acquisitionId: i + 1 });
  let reconciled = false, stopped = false;
  await runWorker({ repo, getSettings: () => settings, shouldStop: () => reconciled, onLog() {} }, {
    runtime: {
      async reconcile() { reconciled = true; throw new Error("Old journal unavailable"); },
      async stop() { stopped = true; },
    },
  });
  expect(stopped).toBe(true);
  expect(db.query("SELECT COUNT(*) AS count FROM operations WHERE status = 'done'").get()).toEqual({ count: 8 });
  expect(repo.listJobsByType("torrent_reuse")).toEqual([]);
});
