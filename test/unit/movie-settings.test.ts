import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { convertAndStart, offlineDatabase } from "../fixtures/offline-lifecycle";
import { runMigrations } from "../../src/db/offline-migrations";
import { BooksRepo } from "../../src/repo";
import { defaultSettings, parseSettings } from "../../src/settings";
import { movieSettingsSchema } from "../../src/movies/settings";
import { reconcileMovies } from "../../src/movies/maintenance";
import { defaultVideoQualityPolicy } from "@podible/video/quality";

function migrateSettings(raw: unknown, migration: 39 | 40) {
  using db = offlineDatabase();
  db.query("INSERT INTO settings(id,value_json) VALUES(1,?)").run(JSON.stringify(raw));
  db.query("DELETE FROM schema_migrations WHERE id=?").run(migration);
  runMigrations(db);
  convertAndStart(db);
  return new BooksRepo(db).getSettings().movies;
}

test("stored movie settings drop retired controls without resetting the quality policy", () => {
  const settings = defaultSettings();
  const qualityPolicy = { ...settings.movies.qualityPolicy, minimumPreferenceGain: 30 };
  const movies = { ...settings.movies, qualityPolicy, automaticUpgrades: false, downloadGroupId: 1000, crossSeedPreference: "off" };
  const parsed = parseSettings(JSON.stringify({ ...settings, movies }));
  expect(parsed.movies).not.toHaveProperty("automaticUpgrades");
  expect(parsed.movies).not.toHaveProperty("downloadGroupId");
  expect(parsed.movies).not.toHaveProperty("crossSeedPreference");
  expect(parsed.movies.qualityPolicy).toEqual(qualityPolicy);
  expect(() => parseSettings(JSON.stringify({ ...settings, movies: { ...movies, typo: true } }))).toThrow();
});

test("movies have no feature flag; migration removes old flags without changing other settings", () => {
  for (const enabled of [false, true]) {
    const settings = defaultSettings();
    const raw = {
      ...settings,
      movies: {
        ...settings.movies,
        enabled,
        tmdbAccessToken: "preserve-token",
        shadow: { ...settings.movies.shadow, enabled: true },
      },
    };
    const movies = migrateSettings(raw, 39);
    expect(movies).not.toHaveProperty("enabled");
    expect(movies.tmdbAccessToken).toBe("preserve-token");
    expect(movies.shadow.enabled).toBe(true);
    expect(movieSettingsSchema.safeParse(raw.movies).success).toBe(false);
  }
});

test("movie maintenance does not require configuration when there are no native requests", async () => {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = new BooksRepo(db);
  repo.ensureSettings();
  try {
    expect(
      await reconcileMovies({ repo, getSettings: () => repo.getSettings() }),
    ).toBe("done");
  } finally {
    db.close();
  }
});
test("policy migration corrects untouched stock defaults but preserves customized constraints", () => {
  for (const custom of [false, true]) {
    const settings = defaultSettings();
    settings.movies.qualityPolicy = {
      ...defaultVideoQualityPolicy,
      cut: "theatrical",
      audioLanguages: ["en"],
      allowHdr: false,
      minimumPreferenceGain: custom ? 30 : 10,
    };
    const { qualityPolicy } = migrateSettings(settings, 40);
    expect(qualityPolicy.cut).toBe(
      custom ? "theatrical" : null,
    );
    expect(qualityPolicy.audioLanguages).toEqual(
      custom ? ["en"] : [],
    );
  }
});
