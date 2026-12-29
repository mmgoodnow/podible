import { expect, test } from "bun:test";
import { releaseOfferFromResult } from "../../src/media/offers";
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
