import { expect, spyOn, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { defaultSettings } from "@podible/application/settings";
import { IndexerSearchError } from "@podible/application/providers";
import { indexerGateway } from "../../src/media/indexer-gateway";
import { prepareTransmission } from "../../src/media/managed-transmission";
import { downloadLocation, providers } from "../../src/worker/lifecycle/providers";

function fixture() {
  const directory = mkdtempSync(join(tmpdir(), "podible-provider-test-"));
  const settings = defaultSettings({ libraryRoot: join(directory, "books") });
  settings.movies.managedRoot = join(directory, "movies");
  settings.tv.managedRoot = join(directory, "tv");
  for (const name of ["books", "movies", "tv"]) mkdirSync(join(directory, name));
  const config = join(directory, "transmission");
  const identity = prepareTransmission(config);
  return { directory, settings, config, clientId: "transmission:" + identity.id,
    [Symbol.dispose]() { rmSync(directory, { recursive: true, force: true }); } };
}

test("the provider uses each configured managed root and the same private client", () => {
  using f = fixture();
  for (const [format, storage, subdir] of [
    ["audiobook", "books", ".podible/downloads"], ["ebook", "books", ".podible/downloads"],
    ["movie", "movies", "downloads"], ["tv", "tv", "downloads"],
  ] as const) {
    const p = providers(f.settings, format, f.config);
    expect(p.client.id).toBe(f.clientId);
    expect(p.rootId).toBe(storage);
    expect(p.root).toBe(join(f.directory, storage, subdir));
  }
});

test("reject relative and redirected managed directories without touching a download client", () => {
  using f = fixture();
  expect(() => downloadLocation(f.settings, "invalid")).toThrow();
  f.settings.tv.managedRoot = "relative";
  expect(() => downloadLocation(f.settings, "tv")).toThrow();
  symlinkSync(f.settings.movies.managedRoot, join(f.settings.libraryRoot, ".podible"));
  expect(() => downloadLocation(f.settings, "audiobook")).toThrow();
  symlinkSync(f.settings.libraryRoot, join(f.settings.movies.managedRoot, "downloads"));
  expect(() => downloadLocation(f.settings, "movie")).toThrow();
});

test("the search adapter preserves every offer and distinguishes unavailable sources from no results", async () => {
  using f = fixture();
  const provider = providers(f.settings, "audiobook", f.config);
  await expect(provider.search("Orchard")).rejects.toBeInstanceOf(IndexerSearchError);
  f.settings.torznab = [{ name: "fixture", baseUrl: "https://example.invalid/api" }];
  const search = spyOn(indexerGateway, "search");
  try {
    search.mockImplementation(async (_sources, _query, media) => ({
      results: ["Orchard MP3", "An obscure volume", "Orchard M4B"].map((title, i) => ({
        mediaType: media, title, provider: "fixture", sizeBytes: 42, seeders: 1, leechers: 0,
        url: "https://example.invalid/" + i, guid: String(i), infoHash: null, raw: {},
      })), failures: [],
    }));
    const {offers} = await provider.search("Orchard");
    expect(offers.map(o => o.title)).toEqual(["Orchard MP3", "An obscure volume", "Orchard M4B"]);
    expect(search.mock.calls[0]?.[2]).toBe("audio");
    search.mockResolvedValue({ results: [], failures: [] });
    expect(await provider.search("Nothing")).toEqual({offers:[],deferred:[],matchedQueries:new Map()});
  } finally {
    search.mockRestore();
  }
});
