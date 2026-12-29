import { videoClock, videoProviders } from "../fixtures/video-providers";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { promises as fs } from "node:fs";
import path from "node:path";
import os from "node:os";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { moviesRouter } from "../../src/rpc/movies-router";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { movieRoots } from "../../src/movies/acquisition-input";
import { movieViewEntries } from "../../src/movies/publication";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { movieVersionSpecSchema, policyForMovieVersion } from "@podible/movies/versions";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";

test("independent 1080p and 4K movie targets publish together; compatible requests reuse canonical bytes without snatching", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "movie-versions-")));
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db), settings = repo.settings.ensureSettings();
  settings.movies.managedRoot = root;
  settings.movies.plexViewPath = "/data/view";
  repo.settings.updateSettings(settings);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "versions", username: "requester", isAdmin: false });
  const fixture = createFixtureMovieServices(root);
  using ports = videoProviders({ movie: fixture.services });
  fixture.addOffer("1080p", 1920);
  fixture.addOffer("4k", 3840);
  const token = rpcToken(repo, user.id);
  const ctx = () => rpcContext(repo, token, { movieServices: fixture.services });
  const request = (version?: { resolution?: 1080 | 2160; audioLanguage?: string }) =>
    ctx().execute(moviesRouter.routes.request, { tmdbId: fixtureMovie.tmdbId, ...(version ? { version } : {}) });
  const host = { db: repo.db, getSettings: () => settings, onLog() {}, movieServices: fixture.services };
  using clock = videoClock(db);
  const tick = operationDispatcher(host);
  const work = async (key: number) => {
    for (let i = 0; i < 20; i++) {
      if (repo.operations.get("acquisition:movie:" + key)?.status === "done") return;
      clock.advance();
      if (!await tick()) break;
    }
    throw Error("Movie acquisition did not finish");
  };
  try {
    const hd = (await request({ resolution: 1080 })).request;
    const uhd = (await request({ resolution: 2160 })).request;
    expect(hd.targetId).not.toBe(uhd.targetId);
    expect(hd.acquisition!.id).not.toBe(uhd.acquisition!.id);
    expect((await request({ resolution: 2160 })).request.id).toBe(uhd.id);
    expect(hd.versionLabel).toBe("1080p");
    expect(uhd.versionLabel).toBe("4K");
    // Admit both requests before delivering either transfer's completion.
    for (let turn = 0; turn < 20 && fixture.stats.snatches < 2; turn++)
      if (!await tick()) break;
    expect(fixture.stats.snatches).toBe(2);
    for (const job of [hd.acquisition!, uhd.acquisition!]) {
      expect(repo.operations.get("acquisition:movie:" + job.id)).toMatchObject({
        status: "waiting", kind: "acquisition", state_json: expect.stringContaining("transfer-poll"),
      });
    }
    await work(hd.acquisition!.id);
    const originalVersion = repo.movies.target(hd.targetId)!.active_version_id;
    await work(uhd.acquisition!.id);
    expect(repo.movies.target(hd.targetId)!.active_version_id).toBe(originalVersion);
    expect(repo.movies.target(uhd.targetId)!.active_version_id).not.toBe(originalVersion);
    const roots = movieRoots(root, settings.movies.plexViewPath);
    const entries = movieViewEntries(repo.movies, roots);
    expect(entries).toHaveLength(2);
    expect(new Set(entries.map(entry => entry.relativePath)).size).toBe(2);
    for (const entry of entries) {
      const view = path.join(roots.viewRoot, entry.relativePath);
      expect((await fs.lstat(view)).isSymbolicLink()).toBe(true);
      expect(await fs.realpath(view)).toBe(entry.contentPath);
    }
    const before = { ...fixture.stats };
    const english = (await request({ resolution: 1080, audioLanguage: "en" })).request;
    await work(english.acquisition!.id);
    expect(repo.movies.target(english.targetId)!.active_version_id).toBe(originalVersion);
    expect(fixture.stats.snatches).toBe(before.snatches);
    expect(fixture.stats.searches).toBe(before.searches);
    expect(fixture.stats.probes).toBe(before.probes);
    expect(fixture.stats.scans).toBeGreaterThan(before.scans);
    const page = await ctx().execute(moviesRouter.routes.get, { tmdbId: fixtureMovie.tmdbId });
    expect(page.requests).toHaveLength(3);
    expect(page.requests.every(request => request.available)).toBe(true);
    expect(new Set(movieViewEntries(repo.movies, roots).map(entry => entry.contentPath)).size).toBe(2);
    // An unverified sibling must not veto a different, proved match.
    expect(db.run("DELETE FROM lifecycle_playback_records WHERE item_id=?",["movie:"+hd.targetId]).changes).toBe(1);
    const uhdEnglish = (await request({ resolution:2160, audioLanguage:"en" })).request;
    await work(uhdEnglish.acquisition!.id);
    expect(repo.movies.target(uhdEnglish.targetId)!.active_version_id).toBe(repo.movies.target(uhd.targetId)!.active_version_id);
    expect(fixture.stats).toMatchObject({searches:before.searches,snatches:before.snatches,probes:before.probes});
    const corrupt = entries.find(entry => entry.relativePath.includes(`t${hd.targetId}v`))!.contentPath;
    await fs.chmod(corrupt, 0o600);
    await fs.writeFile(corrupt, "truncated");
    const sdr = (await ctx().execute(moviesRouter.routes.request, { tmdbId: fixtureMovie.tmdbId,
      version: { resolution: 1080, sdrOnly: true } })).request;
    await tick();
    expect(repo.operations.get("acquisition:movie:"+sdr.acquisition!.id)?.status).toBe("waiting");
    expect(repo.movies.target(sdr.targetId)!.active_version_id).toBeNull();
    expect(fixture.stats.snatches).toBe(before.snatches);
  } finally { db.close(); await fs.rm(root, { recursive: true, force: true }); }
});

test("version specs preserve unrelated policy and reject missing or unrecognized requirements", () => {
  for (const input of [{}, { resolution: 1440 }, { audioLanguage: "not-a-language" }, { cut: " " }, { sdrOnly: false }])
    expect(movieVersionSpecSchema.safeParse(input).success).toBe(false);
  const spec = movieVersionSpecSchema.parse({ resolution: 2160, cut: " Extended ", audioLanguage: "ja-JP", sdrOnly: true });
  const policy = policyForMovieVersion(defaultVideoQualityPolicy, spec);
  expect(policy.tiers.every(tier => tier.resolution === 2160)).toBe(true);
  expect(policy).toMatchObject({ cut: "extended", audioLanguages: ["ja"], allowHdr: false,
    allowedCodecs: defaultVideoQualityPolicy.allowedCodecs, preferredCodecs: defaultVideoQualityPolicy.preferredCodecs });
  expect(defaultVideoQualityPolicy.cut).toBeNull();
});
