import { reuseFailure } from "@podible/application/reuse-failure";
import { historicalSeed } from "../fixtures/historical-reuse";
import { forQueueCrossSeed } from "../fixtures/inputs";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { adminWebRouter } from "../../src/rpc/admin-web-router";
import { fixtureTvEntry } from "../fixtures/tv-catalog";

test("Activity identifies a reuse metainfo failure without exposing or guessing from raw errors", async () => {
  const root = await mkdtemp(path.join(os.tmpdir(), "activity-reuse-"));
  const domain = path.join(root, "podible.sqlite");
  const db = new Database(domain);
  try {
    initializeApplication(db);
    const repo = testStores(db), settings = repo.settings.ensureSettings();
    settings.prowlarr = { url: "http://prowlarr.invalid:9696", apiKey: "settings-secret" };
    repo.settings.updateSettings(settings);
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: "reuse-fixture", username: "Admin", isAdmin: true });
    const catalog = { ...fixtureTvEntry(), title: "Sense8" };
    const request = repo.tv.request(user.id, catalog, {}, [catalog.episodes[0]!.key]);
    const now = Date.now(), at = new Date(now).toISOString();
    const feed = repo.releaseInbox.ensureFeed("reuse-fixture", "PrivateHD", "tv", at);
    const [releaseId] = repo.releaseInbox.ingest(feed.id, [{ mediaType: "tv", title: "raw-release-title",
      provider: "PrivateHD", url: settings.prowlarr.url + "/download?apikey=offer-secret", guid: "candidate",
      infoHash: null, sizeBytes: 100, seeders: 1, leechers: 0, raw: {} }], at);
    const receipt = historicalSeed(forQueueCrossSeed(repo), { operationId: randomUUID(), scope: { media: "tv", targetId: request.targetId }, releaseId });
    const fail = (code: string) => db.query(
      "UPDATE operations SET status='failed',stage='archived',failure=?,state_json=?,failures=3 WHERE receipt=?")
      .run(code, JSON.stringify(reuseFailure(code)), receipt.jobId);
    fail("podible:metainfo-http:429");

    const token = rpcToken(repo, user.id);
    using readOnly = new Database(domain, { readonly: true });
    const read = async () => {
      const result = await rpcContext(testStores(readOnly), token, {
        startTime: now, providers: { "admin-web": { transmission: null } },
      }).execute(adminWebRouter.routes.ops, { includeJobs: false });
      return result.incidents.find(incident => incident.jobId === receipt.jobId)!;
    };
    const legacy = await read();
    expect(legacy).toMatchObject({ title: "Sense8: cross-seeding", code: "provider-cooldown", recovery: "unknown" });
    expect(legacy.detail).toContain("Prowlarr returned HTTP 429");
    expect(legacy.detail).toContain("expired cookie");
    expect(legacy.detail).toContain("Test PrivateHD in Prowlarr, then start a new cross-seed request.");

    expect(() => repo.jobs.retry(receipt.jobId)).toThrow(/historical/i);
    expect(repo.jobs.getJobStatus(receipt.jobId)).toBe("failed");
    const raw = "Upstream mentioned HTTP 429 https://private.invalid/?apikey=error-secret";
    fail(raw);
    expect(repo.jobs.activityReuseFailure(receipt.jobId)).toBeNull();
    expect(JSON.stringify(await read())).not.toMatch(/settings-secret|offer-secret|error-secret|raw-release-title|private\.invalid/);

    fail("reuse-inventory");
    const inventory = await read();
    expect(inventory).toMatchObject({ title: "Sense8: cross-seeding", code: "reuse-local-files", recovery: "unknown" });
    expect(inventory.detail).toContain("Check the library storage");
    expect(JSON.stringify(inventory)).not.toMatch(/PrivateHD|HTTP 429|error-secret|private\.invalid/);
  } finally {
    db.close();
    await rm(root, { recursive: true, force: true });
  }
});
