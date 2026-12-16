import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication, finalizeJobJournalMigration } from "../../src/db";
import { queueCrossSeed } from "../../src/media/cross-seed";
import { BooksRepo } from "../../src/repo";
import { createAdminWebRouter } from "../../src/rpc/admin-web-router";
import { fixtureTvEntry } from "../fixtures/tv-catalog";

test("Activity identifies a reuse metainfo failure without exposing or guessing from raw errors", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "activity-reuse-"));
  const domain = path.join(root, "podible.sqlite");
  const db = new Database(domain);
  try {
    initializeApplication(db);
    finalizeJobJournalMigration(db);
    const repo = new BooksRepo(db), settings = repo.getSettings();
    settings.prowlarr = { url: "http://prowlarr.invalid:9696", apiKey: "settings-secret" };
    repo.updateSettings(settings);
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: "reuse-fixture", username: "Admin", isAdmin: true });
    const catalog = { ...fixtureTvEntry(), title: "Sense8" };
    const request = repo.tv.request(user.id, catalog, {}, [catalog.episodes[0]!.key]);
    const now = Date.now(), at = new Date(now).toISOString();
    const feed = repo.releaseInbox.ensureFeed("reuse-fixture", "PrivateHD", "tv", at);
    const [releaseId] = repo.releaseInbox.ingest(feed.id, [{ mediaType: "tv", title: "raw-release-title",
      provider: "PrivateHD", url: settings.prowlarr.url + "/download?apikey=offer-secret", guid: "candidate",
      infoHash: null, sizeBytes: 100, seeders: 1, leechers: 0, raw: {} }], at);
    const receipt = queueCrossSeed(repo, { operationId: randomUUID(), scope: { media: "tv", targetId: request.targetId }, releaseId });
    const fail = (code: string) => db.query("UPDATE operations SET status='failed',failure=?,failures=3 WHERE id=?")
      .run(code,repo.getJobExecution(receipt.jobId)!.run_id);
    fail("podible:metainfo-http:429");

    using readOnly = new Database(domain, { readonly: true });
    const route = createAdminWebRouter({ transmission: null }).routes.ops;
    const read = async () => {
      const result = await route.handler({ repo: new BooksRepo(readOnly), startTime: now, request: new Request("http://localhost/ops"),
        session: { user_id: user.id } as never }, { includeJobs: false });
      return result.incidents.find(incident => incident.jobId === receipt.jobId)!;
    };
    const legacy = await read();
    expect(legacy).toMatchObject({ title: "Sense8: cross-seeding", code: "provider-cooldown", recovery: "manual-retry" });
    expect(legacy.detail).toContain("Prowlarr returned HTTP 429");
    expect(legacy.detail).toContain("expired cookie");
    expect(legacy.detail).toContain("Test PrivateHD in Prowlarr, then retry.");

    const raw = "Upstream mentioned HTTP 429 https://private.invalid/?apikey=error-secret";
    fail(raw);
    expect(repo.activityReuseFailure(receipt.jobId)).toBeNull();
    expect(JSON.stringify(await read())).not.toMatch(/settings-secret|offer-secret|error-secret|raw-release-title|private\.invalid/);

    fail("reuse-inventory");
    const inventory = await read();
    expect(inventory).toMatchObject({ title: "Sense8: cross-seeding", code: "reuse-local-files", recovery: "manual-retry" });
    expect(inventory.detail).toContain("Retry to check the files again");
    expect(JSON.stringify(inventory)).not.toMatch(/PrivateHD|HTTP 429|error-secret|private\.invalid/);
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});
