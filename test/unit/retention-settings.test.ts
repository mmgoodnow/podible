import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { appSettingsSchema } from "../../src/rpc/schemas";
import { defaultSettings, parseSettings } from "@podible/application/settings";

test("retention observation never initializes absent settings", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const before = db.query("SELECT total_changes() AS n").get();
  expect(repo.settings.readSettings()).toBeNull();
  expect(db.query("SELECT total_changes() AS n").get()).toEqual(before);
});

test("legacy configuration gains conservative retention defaults without a write or credential change", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const { retention: _, ...legacy } = defaultSettings({ agents: { apiKey: "fixture-secret" } });
  const raw = JSON.stringify(legacy);
  db.query("INSERT INTO settings(id,value_json) VALUES(1,?)").run(raw);
  const repo = testStores(db);
  const before = db.query("SELECT total_changes() AS n").get();
  expect(repo.settings.readSettings()?.retention).toEqual({ minimumFreeBytes: 20 * 1024 ** 3 });
  expect(repo.settings.readSettings()?.agents.apiKey).toBe("fixture-secret");
  expect(db.query("SELECT value_json FROM settings WHERE id=1").get()).toEqual({ value_json: raw });
  expect(db.query("SELECT total_changes() AS n").get()).toEqual(before);
});

test("retention settings round trip through typed RPC and persistence; unsafe overrides are rejected", () => {
  const settings = defaultSettings({ retention: { minimumFreeBytes: 100 * 1024 ** 3 } });
  expect(appSettingsSchema.parse(settings).retention).toEqual(settings.retention);
  expect(parseSettings(JSON.stringify(settings)).retention).toEqual(settings.retention);
  for (const retention of [
    { minimumFreeBytes: -1 }, { minimumFreeBytes: Number.MAX_SAFE_INTEGER + 1 },
    { protectedMovieTargetIds: [1] }, { protectedTvTargetIds: [3] },
    { deleteSeedData: true }, { ignoreWatchHistory: true },
  ]) {
    expect(() => appSettingsSchema.parse({ ...settings, retention })).toThrow();
    expect(() => parseSettings(JSON.stringify({ ...settings, retention }))).toThrow();
  }
});
