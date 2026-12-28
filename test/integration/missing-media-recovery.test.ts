import { videoProviders } from "../fixtures/video-providers";
import { forMovieAdmission, forMovieRequestView, forRecoveryService } from "../fixtures/inputs";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { RecoveryService } from "../../src/media/recovery";
import { queueMovieAcquisition, movieRequestView } from "../../src/movies/service";
import { testWorker } from "../fixtures/native-worker";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";

for (const loseSeed of [false, true]) test(`SQLite restores a lost selected movie at equal quality; seed loss=${loseSeed}`, async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "missing-movie-")));
  const db = new Database(path.join(root, "app.sqlite")); initializeApplication(db);
  const repo = testStores(db), settings = repo.settings.ensureSettings();
  settings.movies.managedRoot = root; settings.movies.plexViewPath = "/fixture/movies";
  repo.settings.updateSettings(settings);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "loss", username: "loss", isAdmin: true });
  const requested = repo.movies.request(user.id, fixtureMovie, settings.movies.qualityPolicy);
  const fixture = createFixtureMovieServices(root);
  using ports = videoProviders({ movie: fixture.services }); fixture.addOffer("only-release", 1280);
  const runtime = await testWorker({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), movieServices: fixture.services, onLog() {} });
  const until = async (check: () => boolean) => {
    const deadline = Date.now() + 10000;
    while (!check()) { await runtime.reconcile(); if (Date.now() > deadline) throw new Error("Recovery runtime timed out"); await Bun.sleep(15); }
  };
  try {
    const initial = queueMovieAcquisition(forMovieAdmission(repo), requested.targetId, "initial").acquisition;
    await until(() => repo.operations.get("acquisition:movie:"+initial.id)?.status === "done");
    const oldId = repo.movies.target(requested.targetId)!.active_version_id!, old = repo.movies.version(oldId)!;
    await fs.unlink(path.join(root, "objects", old.files[0]!.relativePath));
    if (loseSeed) for (const download of repo.movies.downloads(requested.targetId)) {
      const ref = { clientId: download.client_id, nativeId: download.native_id };
      for (const file of await fixture.services.client.files(ref)) await fs.unlink(file.path);
    }
    const service = new RecoveryService(forRecoveryService(repo)), key = { namespace: "movie-target" as const, id: String(requested.targetId) };
    const preview = service.preview({ targets: [key] }).resources[0]!;
    expect(preview.action).toBe("queue-acquisition");
    const command = { operationId: randomUUID(), targets: [{ key, expectedRevision: preview.revision, action: "queue-acquisition" as const }] };
    const result = service.recover(command);
    expect(movieRequestView(forMovieRequestView(repo), requested.requestId).available).toBe(false);
    expect(repo.movies.target(requested.targetId)!.active_version_id).toBeNull();
    await until(() => result.results[0]!.jobIds.every(id => repo.jobs.getJob(id)?.status === "succeeded"));
    const nextId = repo.movies.target(requested.targetId)!.active_version_id!, next = repo.movies.version(nextId)!;
    expect(nextId).not.toBe(oldId);
    expect(next.facts).toEqual(old.facts);
    expect(next.files[0]!.id).not.toBe(old.files[0]!.id);
    expect(await fs.readFile(path.join(root, "objects", next.files[0]!.relativePath), "utf8")).toContain("synthetic movie bytes");
    expect(movieRequestView(forMovieRequestView(repo), requested.requestId).available).toBe(true);
    expect(repo.movies.requests(user.id).map(request => request.id)).toEqual([requested.requestId]);
    expect(service.recover(command)).toEqual(result);
    expect(fixture.stats.snatches).toBe(1);
    expect(fixture.stats.removals).toBe(0);
    expect(fixture.stats.rechecks).toBe(loseSeed ? 1 : 0);
  } finally { await runtime.stop(); db.close(); await fs.rm(root, { recursive: true, force: true }); }
}, 15000);
