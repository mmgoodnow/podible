import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import { libraryFormats } from "@podible/application/formats";
import { stewardshipBindingFromSettings } from "../../src/media/stewardship-binding";
import { testStores } from "../fixtures/stores";

test("every registered format survives feed ingestion and lookup with overlapping provider IDs", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const { releaseInbox } = testStores(db);
  const now = new Date().toISOString();
  for (const mediaType of libraryFormats) {
    const feed = releaseInbox.ensureFeed("fixture:" + mediaType, "fixture", mediaType, now);
    const ids = releaseInbox.ingest(feed.id, [{
      title: "Release", provider: "fixture", mediaType, sizeBytes: 10, guid: "same",
      url: "https://example.test/release", infoHash: null, seeders: null, leechers: null, raw: {},
    }], now);
    expect(ids).toHaveLength(1);
  }
  for (const media of libraryFormats) {
    const entries = releaseInbox.retainedPage(media, 0, releaseInbox.retainedHighWater());
    expect(entries.map(entry => entry.result.mediaType)).toEqual([media]);
  }
});

test("screen torrent ownership never falls back to another root", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const settings = testStores(db).settings.ensureSettings();
  settings.movies.managedRoot = "/film";
  settings.tv.managedRoot = "/series";
  const client = "transmission:" + crypto.randomUUID();
  const binding = (rootId: string) => stewardshipBindingFromSettings(settings, "screen", {
    id: 1, client_id: client, native_id: "a".repeat(40),
    location_json: JSON.stringify({ rootId, relativePath: "job" }),
  }, client);
  expect(binding("movies")?.directory).toBe("/film/downloads/job");
  expect(binding("tv")?.directory).toBe("/series/downloads/job");
  expect(binding("books")).toBeNull();
  expect(binding("unknown")).toBeNull();
});
