import bencode from "bencode";
import { expect, test } from "bun:test";
import { nextProviderDelay, providerDelay } from "../../src/media/indexer-errors";
import { readRelease, retrieveRelease } from "../../src/media/release-retrieval";

test("alternatives use the first usable deadline, not a one-hour retry loop", () => {
  const now = Date.now();
  expect(nextProviderDelay([{ retryAt: null }], now)).toBeNull();
  expect(nextProviderDelay([{ retryAt: null }, { retryAt: "bad" }, { retryAt: new Date(now + 7200000).toISOString() },
    { retryAt: now + 7300000 }], now)).toBe(7200000);
  expect(nextProviderDelay([{ retryAt: "bad" }], now)).toBe(60000);
  expect(providerDelay(-1)).toBe(1000);
});

test("a fresh URL is used only for the same release", async () => {
  const offer: import("../../src/media/offers").ReleaseOffer = { key: "a", provider: "p", title: "test", infoHash: null, sizeBytes: null, seeders: null, url: "old", attributes: {} };
  const fetched: string[] = [];
  const fetch = async (current: typeof offer) => { fetched.push(current.url); return Uint8Array.of(1); };
  expect(await retrieveRelease(offer, () => ({ ...offer, url: "new" }), fetch)).toBe("AQ==");
  await expect(retrieveRelease(offer, () => ({ ...offer, key: "b" }), fetch)).rejects.toThrow("identity");
  expect(fetched).toEqual(["new"]);
});

test("a pinned release rejects substituted bytes before registration", () => {
  const bytes = bencode.encode({ info: { name: "movie.mkv", "piece length": 4, length: 4, pieces: Buffer.alloc(20) } });
  expect(() => readRelease(bytes, "a".repeat(40))).toThrow("advertised identity");
});
