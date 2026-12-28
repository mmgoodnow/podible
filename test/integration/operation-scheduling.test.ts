import { copyId } from "@podible/application/reuse-command";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { fixture } from "../fixtures/pressure";
import { mirror, seedLibrary } from "../fixtures/seed-library";
import { runWorker } from "../../src/worker";

test("worker startup rejects an unconverted selected-copy dispatch before executing any work", async () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  const kind = "dispatch-selected-copies";
  const scope = { media: "ebook", targetId: repo.catalog.createBook({ title: "Fixture", author: "Test" }).id };
  const input = { scope, acquisitionId: 1 };
  const id = copyId(JSON.stringify(input));
  repo.operations.enqueue(id, kind, "enqueue", input);
  const before = repo.operations.get(id);
  await expect(runWorker({ db, getSettings: () => settings, shouldStop: () => true, onLog() {} }))
    .rejects.toThrow("Unconverted operation dispatch-selected-copies/enqueue");
  expect(repo.operations.get(id)).toEqual(before);
  expect(db.query("SELECT id FROM operations WHERE kind IN ('reuse','torrent_reuse')").values()).toEqual([]);
});

test("a saved alternative survives a dispatcher outage and resumes exactly once", async () => {
  await using f = await fixture();
  const app = await seedLibrary(f, [{ ...mirror, visible: true }], "crash-shared-reuse");
  const [saved] = f.repo.crossSeed.receipts();
  expect(saved).toMatchObject({ origin: "acquisition-search" });
  const command = saved!.command;
  const before = app.owner(command);
  expect(before.id).toBe("reuse:" + command.operationId);
  expect(app.count("linked-add")).toBe(0);

  let reconciled = false, stopped = false;
  await runWorker({ ...f.context, shouldStop: () => reconciled, transferMetricsAdapters: { connection: null } }, {
    runtime: {
      async reconcile() { reconciled = true; throw new Error("Injected dispatcher outage"); },
      async stop() { stopped = true; },
    },
  });
  expect(reconciled).toBe(true);
  expect(stopped).toBe(true);
  expect(app.owner(command)).toEqual(before);
  expect(app.count("linked-add")).toBe(0);
  // Keep periodic maintenance from the outage tick outside the replay window.
  f.db.run(`UPDATE operations SET due_ms=? WHERE status='ready' AND kind IN
    ('indexer_feed_sync','movie_reconcile','torrent_stewardship_collect','retention_cleanup')`, [Date.now() + 60_000]);
  await app.run();
  await app.run();
  expect(app.owner(command)).toMatchObject({ id: before.id, status: "done" });
  expect(f.repo.crossSeed.receipts()).toMatchObject([{ command, outcome: { kind: "seeding" } }]);
  expect(app.count("linked-add")).toBe(1);
  expect(app.count("seed-start")).toBe(1);
  expect(app.count("search")).toBe(1);
  expect(app.count("file-list")).toBe(2);
  await app.assertPlayback();
}, 30_000);
