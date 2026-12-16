import { Database } from "bun:sqlite";
import { expect, spyOn, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { TvRetentionService } from "../../src/media/tv-retention";
import { runRetentionCleanup } from "../../src/media/retention-execution";
import type { WorkerContext } from "../../src/worker/context";
import { pressureSeason } from "../fixtures/pressure-season";
import type { TvRetentionAudit } from "../../src/media/tv-retention-types";
import type { RetentionDisk } from "../../src/media/retention-policy-types";

function runTvRetentionPressure(ctx: WorkerContext, job: Parameters<typeof runRetentionCleanup>[1],
  tvRetentionAdapters: WorkerContext["tvRetentionAdapters"]) {
  return runRetentionCleanup({ ...ctx, tvRetentionAdapters }, job);
}

async function fixture() {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-pressure-")));
  const db = new Database(":memory:"); initializeApplication(db);
  const repo = new BooksRepo(db), settings = repo.ensureSettings();
  settings.tv.managedRoot = root; settings.tv.plexViewPath = "/fixture/tv"; settings.tv.plexSectionId = "3";
  repo.updateSettings(settings); await prepareVideoStorage(repo, path.join(root, "objects"));
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "pressure", username: "pressure", isAdmin: true });
  for (let number = 1; number <= 4; number++) {
    pressureSeason(repo, user, number);
  }
  const ctx = { repo, getSettings: () => repo.getSettings(), execution: { key: "pressure-test", assertActive() {},
    async run<T>(_name: string, action: () => T | Promise<T>) { return action(); }, async sleep() {} } };
  const job = repo.createJob({ type: "tv_retention_pressure" });
  const disk = (available: number | null): RetentionDisk => ({ state: available === null ? "unknown" : "known", filesystem: "fixture", device: "1",
    totalBytes: 100 * 1024 ** 3, availableBytes: available, observedAt: new Date().toISOString(), reason: "Fixture space" });
  return { db, root, repo, settings, ctx, job, disk, async [Symbol.asyncDispose]() { db.close(); await fs.rm(root, { recursive: true, force: true }); } };
}

test("healthy/unknown TV space is a read-only no-op without metadata audits or writes", async () => {
  await using f = await fixture();
  const audit = spyOn(TvRetentionService.prototype, "audit").mockImplementation(async () => { throw new Error("No audit expected"); });
  try {
    for (const free of [100 * 1024 ** 3, null]) {
      const before = f.db.query("SELECT total_changes() AS n").get();
      await runTvRetentionPressure(f.ctx, f.job, { observeDisk: async () => f.disk(free) });
      expect(f.db.query("SELECT total_changes() AS n").get()).toEqual(before);
    }
    expect(audit).not.toHaveBeenCalled();
  } finally { audit.mockRestore(); }
});

test("TV pressure scans bounded whole targets, ranks low plays/old watch, and rechecks space before queueing", async () => {
  await using f = await fixture();
  // Evidence and destructive execution are covered by the real whole-season suite; this tests intake/ranking only.
  const audit = spyOn(TvRetentionService.prototype, "audit").mockImplementation(async scope => ({ season: scope,
    membership: { episodeIds: f.repo.tv.activeEpisodes(scope.targetId).map(row => row.episode_id) },
    eligible: true, planReclaimableBytes: 4096, revision: "a".repeat(64), watch: { episodes: [{ playCount: scope.targetId === 3 ? 1 : 5, lastViewedAt: "2020-01-01" }] },
  } as unknown as TvRetentionAudit));
  const evict = spyOn(TvRetentionService.prototype, "evict").mockResolvedValue({ status: "queued", evictionId: randomUUID(), jobId: 99, blockers: [] });
  try {
    await runTvRetentionPressure(f.ctx, f.job, { observeDisk: async () => f.disk(1) });
    expect(audit.mock.calls.map(([scope]) => scope.targetId)).toEqual([1, 2, 3]);
    expect(evict.mock.calls[0]![0].targetId).toBe(3);
    expect(f.repo.getJsonState("tv-retention-pressure-cursor")).toMatchObject({ targetId: 3 });
    evict.mockClear(); f.repo.setJsonState("tv-retention-pressure-cursor", 0);
    let reads = 0;
    await runTvRetentionPressure(f.ctx, f.job, { observeDisk: async () => f.disk(++reads === 3 ? 100 * 1024 ** 3 : 1) });
    expect(reads).toBe(3);
    expect(evict).not.toHaveBeenCalled();
    f.repo.setJsonState("tv-retention-pressure-cursor", 0);
    const mount = path.join(f.root, "objects", ".podible-content.json"); await fs.unlink(mount);
    audit.mockClear();
    await runTvRetentionPressure(f.ctx, f.job, { observeDisk: async () => { throw new Error("Missing mount must short circuit"); } });
    expect(audit).not.toHaveBeenCalled();
  } finally { audit.mockRestore(); evict.mockRestore(); }
});
