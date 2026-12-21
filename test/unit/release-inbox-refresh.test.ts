import { forRefreshFeedOffer } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { releaseOfferFromResult } from "../../src/media/offers";
import { refreshFeedOffer } from "../../src/media/feed-offers";
import type { SearchResult } from "../../src/media/indexer-gateway";

const result: SearchResult<"movie"> = {
  title: "A Film",
  provider: "Fixture",
  mediaType: "movie",
  guid: "same-guid",
  infoHash: "a".repeat(40),
  sizeBytes: 100,
  url: "https://download.invalid/old-token",
  seeders: 1,
  leechers: 0,
  raw: {},
};
test("changed torrent contents under the same GUID receive distinct acquisition identities", () => {
  const first = releaseOfferFromResult(result);
  expect(
    releaseOfferFromResult({ ...result, infoHash: "b".repeat(40) }).key,
  ).not.toBe(first.key);
  expect(
    releaseOfferFromResult({ ...result, infoHash: null, sizeBytes: 200 }).key,
  ).not.toBe(first.key);
  expect(
    releaseOfferFromResult({
      ...result,
      url: "https://download.invalid/new-token",
      seeders: 100,
    }).key,
  ).toBe(first.key);
});
test("inbox replay refreshes an expiring URL without fanout and queued acquisition resolves the latest payload", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const now = new Date().toISOString();
  repo.releaseInbox.ensureFeed("fixture", "Fixture", "movie", now);
  const [id] = repo.releaseInbox.ingest("fixture", [result], now);
  const queued = { ...releaseOfferFromResult(result), inboxId: id };
  const rotated = {
    ...result,
    url: "https://download.invalid/new-token",
    seeders: 100,
  };
  expect(repo.releaseInbox.ingest("fixture", [rotated], now)).toEqual([]);
  expect(refreshFeedOffer(forRefreshFeedOffer(repo), "movie", queued)).toMatchObject({
    key: queued.key,
    inboxId: id,
    url: rotated.url,
    seeders: 100,
  });
  expect(
    refreshFeedOffer(forRefreshFeedOffer(repo), "movie", { ...queued, inboxId: undefined }),
  ).toMatchObject({ url: result.url });
  expect(() =>
    refreshFeedOffer(forRefreshFeedOffer(repo), "movie", { ...queued, inboxId: 999 }),
  ).toThrow("missing from the inbox");
});
