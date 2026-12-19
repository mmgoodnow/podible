import { expect, spyOn, test } from "bun:test";
import { STEWARDSHIP_INTERVAL_MS } from "../../src/media/torrent-stewardship-types";
import { Database } from "bun:sqlite";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { runWorker } from "../../src/worker";
import { processJob } from "../../src/worker/dispatcher";
import { testWorker } from "../fixtures/native-worker";

test("normal scheduler dispatches one durable observation per slot, including after restart", async () => {
  const slot = Math.ceil(Date.now() / STEWARDSHIP_INTERVAL_MS);
  const start = performance.now();
  let offset = 0;
  using clock = spyOn(Date,"now").mockImplementation(() =>
    (slot + offset) * STEWARDSHIP_INTERVAL_MS + Math.floor(performance.now() - start));
  const root = await mkdtemp(path.join(os.tmpdir(), "stewardship-scheduler-"));
  const db = new Database(path.join(root, "domain.sqlite"));
  initializeApplication(db);
  const repo = new BooksRepo(db);
  repo.ensureSettings();
  const book = repo.catalog.createBook({ title: "Owned library", author: "Fixture" });
  repo.bookTorrents.reserve({ infoHash: "a".repeat(40), bookId: book.id,
    clientId: "transmission:11111111-1111-4111-8111-111111111111", rootPath: root,
    rootToken: "22222222-2222-4222-8222-222222222222" });
  let stopped = false;
  const ctx = { repo, getSettings: () => repo.getSettings(), shouldStop: () => stopped, onLog() {},
    stewardshipAdapters: { connection: null } };

  try {
    for (offset of [0,0,1]) {
      stopped = false;
      const runtime = await testWorker(ctx, {
        processJob: (owned, job) => job.type === "torrent_stewardship_collect" ? processJob(owned, job) : Promise.resolve("done"),
      });
      const worker = runWorker(ctx, { runtime });
      try {
        const deadline = Date.now() + 5000;
        while (repo.listJobsByType("torrent_stewardship_collect").filter(job => job.status === "succeeded").length < offset + 1) {
          if (Date.now() > deadline) throw new Error("Scheduled collection did not complete");
          await Bun.sleep(15);
        }
        await Bun.sleep(150);
        expect(repo.listJobsByType("torrent_stewardship_collect")).toHaveLength(offset + 1);
        expect(db.query("SELECT key FROM app_state WHERE key LIKE 'torrent-stewardship:v1:collection:%'").all()).toHaveLength(offset + 1);
        expect(repo.listJobsByType("acquire")).toHaveLength(0);
      } finally { stopped = true; await worker; }
    }
  } finally { db.close(); await rm(root, { recursive: true, force: true }); }
});
