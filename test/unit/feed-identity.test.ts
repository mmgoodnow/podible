import { expect, test } from "bun:test";
import { itemKey } from "@podible/engine/item";
import { bookIdentity } from "../../src/library/feed-matcher";
import {
  RecentWorkMatches, feedEvidence, identityByItem, identityReceipt, matchUnidentified, validateMatches,
  type IdentityAdapter,
} from "../../src/media/feed-identity";

test("the same work has independent audiobook and ebook items even when the title changes", () => {
  const book = { bookId: 1, title: "Dune", author: "Frank Herbert", language: "en" };
  const audio = itemKey(bookIdentity.reference({ ...book, media: "audio" }));
  expect(audio).not.toBe(itemKey(bookIdentity.reference({ ...book, media: "ebook" })));
  expect(audio).toBe(itemKey(bookIdentity.reference({ ...book, title: "Dune (1965)", media: "audio" })));
});

// A synthetic format keeps catalog IDs and model input out of the shared router.
type Album = { album: number; title: string };
type Match = { album: number; releaseIndexes: number[]; reason: string };
const adapter: IdentityAdapter<Album, Match> = {
  reference: item => ({ id: item.album, media: "album" }),
  fields: item => [item.title],
  restore: ({ album }, releaseIndexes) => ({ album, releaseIndexes, reason: "Saved identity" }),
};

test("overlapping catalogs with different order and batch sizes match every pair once", async () => {
  const entries = Array.from({ length: 100 }, (_, i) => ({
    id: 700 + i, result: { title: "Release " + i, mediaType: "album", provider: "fixture", raw: {} },
  }));
  const catalog = Array.from({ length: 1200 }, (_, i) => ({ album: i + 1, title: "Work " + i }));
  const wanted = catalog.slice(0, 1000);
  const retained = catalog.slice(200).reverse();
  const baseline = (items: Album[]) => items.filter(t => t.album % 4 === 0)
    .map(t => ({ album: t.album, releaseIndexes: [t.album % entries.length], reason: "Synthetic match" }));
  const checked: number[] = [];
  const match = async (items: Album[]) => {
    checked.push(...items.map(t => t.album));
    return baseline(items);
  };

  const matches: Match[] = [];
  for (let i = 0; i < wanted.length; i += 100) {
    const batch = wanted.slice(i, i + 100);
    const result = await match(batch);
    validateMatches(adapter, batch, entries, result);
    matches.push(...result);
  }
  const receipt = identityReceipt.parse(JSON.parse(JSON.stringify({
    evidence: feedEvidence(entries),
    byTarget: identityByItem(adapter, wanted, entries, matches),
  })));
  const reuse: Match[] = [];
  for (let i = 0; i < retained.length; i += 50) {
    reuse.push(...await matchUnidentified(retained.slice(i, i + 50), adapter, receipt, entries, match));
  }
  const pairs = (rows: Match[]) => rows.map(row => [row.album, row.releaseIndexes]).sort();
  expect(pairs(reuse)).toEqual(pairs(baseline(retained)));
  expect(checked.sort((a, b) => a - b)).toEqual(catalog.map(t => t.album));
});

test("work identity cache respects failure, catalog correction, capacity and expiry", async () => {
  let now = 0, calls = 0;
  const cache = new RecentWorkMatches(1, () => now);
  const entries = [{ id: 5, result: { mediaType: "album", title: "LP", provider: "fixture", raw: {}, infoHash: null, sizeBytes: 2 } }];
  const identify = (title: string) => cache.identify([{ album: 1, title }], entries, adapter, async () => {
    if (++calls === 1) throw new Error("unavailable");
    if (calls === 2) return [{ album: 1, releaseIndexes: [2], reason: "invalid" }];
    return [];
  });
  await expect(identify("First")).rejects.toThrow("unavailable");
  await expect(identify("First")).rejects.toThrow("unknown scope");
  await identify("First");
  await identify("First");
  expect(calls).toBe(3);
  now += 300_000;
  await identify("First");
  expect(calls).toBe(4);
  await identify("Correction");
  await identify("First");
  expect(calls).toBe(6);
});
