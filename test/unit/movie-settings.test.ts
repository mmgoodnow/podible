import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { defaultSettings, parseSettings } from "@podible/application/settings";
import { reconcileMovies } from "../../src/worker/video-maintenance";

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
