import { expect, test } from "bun:test";
import {
  feedEvidence, identityByTarget, identityReceipt, matchUnidentified, validateMatches,
  type IdentityAdapter,
} from "../../src/media/feed-identity";

// A synthetic format keeps catalog IDs and model input out of the shared router.
type Album = { album: number; title: string };
type Match = { album: number; releaseIndexes: number[]; reason: string };
const adapter: IdentityAdapter<Album, Match> = {
  reference: work => ({ id: work.album, media: "album" }),
  fields: work => [work.title],
  restore: ({ album }, releaseIndexes) => ({ album, releaseIndexes, reason: "Saved identity" }),
};

test("overlapping catalogs with different order and batch sizes match every pair once", async () => {
  const entries = Array.from({ length: 100 }, (_, i) => ({
    id: 700 + i, result: { title: "Release " + i, mediaType: "album", provider: "fixture", raw: {} },
  }));
  const catalog = Array.from({ length: 1200 }, (_, i) => ({ album: i + 1, title: "Work " + i }));
  const wanted = catalog.slice(0, 1000);
  const retained = catalog.slice(200).reverse();
  const baseline = (targets: Album[]) => targets.filter(t => t.album % 4 === 0)
    .map(t => ({ album: t.album, releaseIndexes: [t.album % entries.length], reason: "Synthetic match" }));
  const checked: number[] = [];
  const match = async (targets: Album[]) => {
    checked.push(...targets.map(t => t.album));
    return baseline(targets);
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
    byTarget: identityByTarget(adapter, wanted, entries, matches),
  })));
  const reuse: Match[] = [];
  for (let i = 0; i < retained.length; i += 50) {
    reuse.push(...await matchUnidentified(retained.slice(i, i + 50), adapter, receipt, entries, match));
  }
  const pairs = (rows: Match[]) => rows.map(row => [row.album, row.releaseIndexes]).sort();
  expect(pairs(reuse)).toEqual(pairs(baseline(retained)));
  expect(checked.sort((a, b) => a - b)).toEqual(catalog.map(t => t.album));
});
