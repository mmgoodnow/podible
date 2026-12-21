import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { runWorker } from "../../src/worker";

test("a book-only installation schedules shared RSS once, without per-book search jobs", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "book-feed-schedule-"));
  const db = new Database(path.join(root, "domain.sqlite"));
  initializeApplication(db);
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.torznab = [
    { name: "Book feed", baseUrl: "https://fixture.invalid/api" },
  ];
  repo.settings.updateSettings(settings);
  repo.catalog.createBook({ title: "A wanted book", author: "Synthetic Author" });
  expect(repo.movies.hasTargets()).toBe(false);
  let stop = false;
  const seen: string[] = [];
  const worker = runWorker(
    {
      db: repo.db,
      getSettings: () => repo.settings.ensureSettings(),
      shouldStop: () => stop,
      onLog() {},
      indexerFeedMediaSources: async (media) => {
        seen.push(media);
        return [];
      },
    },
    {  },
  );
  try {
    const deadline = Date.now() + 5000;
    while (
      repo.jobs.listJobsByType("indexer_feed_sync")[0]?.status !== "succeeded"
    ) {
      if (Date.now() > deadline)
        throw new Error("Book-only RSS scheduling timed out");
      await Bun.sleep(20);
    }
    await Bun.sleep(220);
    expect(seen).toContain("audio");
    expect(seen).toContain("ebook");
    expect(repo.jobs.listJobsByType("indexer_feed_sync")).toHaveLength(1);
    expect(repo.jobs.listJobsByType("acquire")).toHaveLength(0);
    expect(repo.jobs.listJobsByType("movie_acquire")).toHaveLength(0);
    expect(repo.jobs.listJobsByType("movie_reconcile")).toHaveLength(0);
  } finally {
    stop = true;
    await worker;
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});
