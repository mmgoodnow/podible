import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { defaultSettings, parseSettings } from "@podible/application/settings";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import { tickJob } from "../fixtures/native-worker";

test("stored movie settings drop retired controls without resetting the quality policy", () => {
  const settings = defaultSettings();
  const qualityPolicy = { ...settings.movies.qualityPolicy, minimumPreferenceGain: 30 };
  const movies = { ...settings.movies, qualityPolicy, automaticUpgrades: false, downloadGroupId: 1000, crossSeedPreference: "off" };
  const parsed = parseSettings(JSON.stringify({ ...settings, movies }));
  expect(parsed.movies).not.toHaveProperty("automaticUpgrades");
  expect(parsed.movies).not.toHaveProperty("downloadGroupId");
  expect(parsed.movies).not.toHaveProperty("crossSeedPreference");
  expect(parsed.movies.qualityPolicy).toEqual(settings.movies.qualityPolicy);
  expect(parsed.movies.qualityPolicy).not.toHaveProperty("minimumPreferenceGain");
  expect(() => parseSettings(JSON.stringify({ ...settings, movies: { ...movies, typo: true } }))).toThrow();
});

test("movie maintenance does not require configuration when there are no native requests", async () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  try {
    const job = repo.jobs.createJob({ type: "movie_reconcile" });
    await tickJob({ db: repo.db, getSettings: () => repo.settings.ensureSettings() }, job.id);
    expect(repo.operations.get(repo.jobs.getJobExecution(job.id)!.run_id)?.status).toBe("done");
  } finally {
    db.close();
  }
});

test("old preference thresholds do not fork a viewer's movie or TV target", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const user = repo.identity.upsertUser({provider:"local",providerUserId:"viewer",username:"viewer"});
  const base = repo.settings.ensureSettings().movies.qualityPolicy;
  const previous = { ...base, minimumPreferenceGain: 30 }, changed = { ...base, minimumPreferenceGain: 4 };
  for (const family of ["movie", "tv"] as const) {
    const request = (policy: typeof base) => family === "movie" ? repo.movies.request(user.id, fixtureMovie, policy)
      : repo.tv.request(user.id, fixtureTvEntry(), policy, ["tvdb:7001"]);
    const first = request(previous);
    const table = family + "_target_keys";
    expect(db.query("SELECT policy_json FROM " + table).values()[0]![0]).not.toContain("minimumPreferenceGain");
    db.run("UPDATE " + table + " SET policy_json=json_set(policy_json, '$.minimumPreferenceGain', 30), policy_key='historical'");
    db.run("UPDATE lifecycle_items SET policy_key='historical' WHERE format=?", [family]);
    expect(request(changed)).toEqual(first);
    expect(request(base)).toEqual(first);
    expect(db.query("SELECT policy_key FROM " + table).values()).toEqual([["historical"]]);
    expect(request({ ...base, preferredCodecs: ["hevc"] }).targetId).not.toBe(first.targetId);
  }
});
