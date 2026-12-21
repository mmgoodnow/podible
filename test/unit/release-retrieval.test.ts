import bencode from "bencode";
import { expect, test } from "bun:test";
import { nextProviderDelay, providerDelay } from "@podible/application/providers";
import { readRelease, retainedRelease } from "../../src/media/release-retrieval";

test("alternatives use the first usable deadline, not a one-hour retry loop", () => {
  const now = Date.now();
  expect(nextProviderDelay([{ retryAt: null }], now)).toBeNull();
  expect(nextProviderDelay([{ retryAt: null }, { retryAt: "bad" }, { retryAt: new Date(now + 7200000).toISOString() },
    { retryAt: now + 7300000 }], now)).toBe(7200000);
  expect(nextProviderDelay([{ retryAt: "bad" }], now)).toBe(60000);
  expect(providerDelay(-1)).toBe(1000);
});

test("a fresh URL is used only for the same release", () => {
  const offer: import("../../src/media/offers").ReleaseOffer = { key: "a", provider: "p", title: "test", infoHash: null, sizeBytes: null, seeders: null, url: "old", attributes: {} };
  const fresh = { ...offer, url: "new", attributes: { guid: "other" } };
  expect(retainedRelease(offer, fresh)).toEqual({ ...offer, url: "new" });
  for (const change of [{ key: "b" }, { title: "other" }, { sizeBytes: 10 }, { provider: "other" }, { infoHash: "other" }])
    expect(() => retainedRelease(offer, { ...fresh, ...change })).toThrow("identity");
});

test("a pinned release rejects substituted bytes before registration", () => {
  const bytes = bencode.encode({ info: { name: "movie.mkv", "piece length": 4, length: 4, pieces: Buffer.alloc(20) } });
  expect(() => readRelease(bytes, "a".repeat(40))).toThrow("advertised identity");
});
