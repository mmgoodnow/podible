import { operationRow } from "../fixtures/operation-row";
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

test("old comparison settings retain the two library connections and TV request interval", () => {
  const stored = {
    movies: { shadow: { enabled: true, radarrUrl: "https://radarr.invalid", radarrApiKey: "old-key", pollIntervalMinutes: 10 } },
    tv: { sonarrUrl: "https://sonarr.invalid", sonarrApiKey: "sonarr-key", pollIntervalMinutes: 4,
      lookbackDays: 7, maxCasesPerSync: 6, pathMappings: [{ remoteRoot: "/src", localRoot: "/mnt" }] },
  };
  const parsed = parseSettings(JSON.stringify(stored));
  expect(parsed.movies).toMatchObject({ radarrUrl: stored.movies.shadow.radarrUrl, radarrApiKey: "old-key" });
  expect(parsed.movies).not.toHaveProperty("shadow");
  expect(parsed.tv).toEqual({ ...defaultSettings().tv, sonarrUrl: stored.tv.sonarrUrl, sonarrApiKey: "sonarr-key", pollIntervalMinutes: 4 });
  expect(parseSettings(JSON.stringify(parsed))).toEqual(parsed);
  // Never pair an old key with a different host.
  const mixed = { ...stored.movies, radarrUrl: "https://new.invalid" };
  expect(parseSettings(JSON.stringify({ movies: mixed })).movies.radarrApiKey).toBe("");
});

test("movie maintenance does not require configuration when there are no native requests", async () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  try {
    const job = repo.jobs.schedule({ type: "movie_reconcile" });
    await tickJob({ db: repo.db, getSettings: () => repo.settings.ensureSettings() }, job.id);
    expect(repo.operations.get(operationRow(repo.db, job.id)!.id)?.status).toBe("done");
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

test("older video defaults gain explicit Unknown tiers once without duplicating movie or TV targets", () => {
  const settings = defaultSettings();
  const current = settings.movies.qualityPolicy;
  const {tierVersion: _version, ...legacy} = current;
  legacy.tiers = legacy.tiers.filter(t => t.source !== "unknown");
  const read = (policy: typeof current) => parseSettings(JSON.stringify({
    ...settings, movies: {...settings.movies, qualityPolicy: policy},
  })).movies.qualityPolicy;
  const upgraded = read(legacy);
  expect(upgraded).toEqual(current);
  upgraded.tiers[0]!.resolution = 2160;
  upgraded.tiers.pop();
  expect(read(legacy)).toEqual(current);
  const namedOnly = { ...current, tiers: legacy.tiers };
  expect(read(namedOnly)).toEqual(namedOnly);
  const restricted = [legacy.tiers[1]!, legacy.tiers[3]!];
  expect(read({...legacy, tiers: restricted}).tiers).toEqual(restricted);
  const oldSize = legacy.tiers.slice(0,3).map(t => ({...t, resolution: 2160 as const}));
  expect(read({...legacy, tiers: oldSize}).tiers).toEqual([{source:"unknown", resolution:2160}, ...oldSize]);

  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const user = repo.identity.upsertUser({provider:"local",providerUserId:"viewer",username:"viewer"});
  for (const family of ["movie", "tv"] as const) {
    const request = (policy: typeof current) => family === "movie" ? repo.movies.request(user.id, fixtureMovie, policy)
      : repo.tv.request(user.id, fixtureTvEntry(), policy, ["tvdb:7001"]);
    const first = request(current);
    const table = family + "_target_keys";
    db.run("UPDATE " + table + " SET policy_json=?,policy_key='historical'", [JSON.stringify(legacy)]);
    db.run("UPDATE lifecycle_items SET policy_key='historical' WHERE format=?", [family]);
    expect(request(current)).toEqual(first);
    expect(db.query("SELECT policy_key FROM " + table).values()).toEqual([["historical"]]);
    expect(request(namedOnly).targetId).not.toBe(first.targetId);
    expect(request({...current, tiers: [...current.tiers].reverse()}).targetId).not.toBe(first.targetId);
    expect(request(current)).toEqual(first);
  }
});
