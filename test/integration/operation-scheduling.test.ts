import { copyId } from "@podible/application/reuse-command";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { runWorker } from "../../src/worker";

test("pending copy checks run even when job admission is unavailable", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  const kind = "dispatch-selected-copies";
  const scope = { media: "ebook", targetId: repo.catalog.createBook({ title: "Fixture", author: "Test" }).id };
  // The original asset was removed, so dispatch should settle without a reuse job.
  for (let i = 0; i < 10; i++) {
    const input = { scope, acquisitionId: i + 1 };
    repo.operations.enqueue(copyId(JSON.stringify(input)), kind, "enqueue", input);
  }
  let reconciled = false, stopped = false;
  await runWorker({ db: repo.db, getSettings: () => settings, shouldStop: () => reconciled, onLog() {} }, {
    runtime: {
      async reconcile() { reconciled = true; throw new Error("Injected dispatcher outage"); },
      async stop() { stopped = true; },
    },
  });
  expect(stopped).toBe(true);
  expect(db.query("SELECT COUNT(*) AS count FROM operations WHERE status = 'done'").get()).toEqual({ count: 8 });
  expect(repo.jobs.listJobsByType("torrent_reuse")).toEqual([]);
});
