import { expect, test } from "bun:test";
import { matchesSearch, prepareSearch, rankSearchHits, type SearchHit, type SearchMedia } from "../../web/src/search-relevance";

const hit = (key: string, title: string, extra: Partial<SearchHit> = {}): SearchHit => ({
  key, title, local: false, media: key.split(":")[0] as SearchMedia, ...extra,
});

test("exact titles outrank incidental movie and book matches even when the books are owned", () => {
  const results = rankSearchHits(prepareSearch("friends"), [
    hit("book:1", "How to Win Friends and Influence People", { local: true }),
    hit("book:2", "Thomas and Friends"), hit("movie:1", "Friends with Benefits"),
    hit("tv:1", "Friends"), hit("book:3", "Unrelated title"),
  ]);
  expect(results.map(result => result.key)).toEqual(["tv:1", "movie:1", "book:1", "book:2", "book:3"]);
});

test("handles punctuation, accents, alternate titles and word boundaries without erasing non-Latin distinctions", () => {
  expect(matchesSearch(prepareSearch("Amelie"), hit("movie:1", "Le Fabuleux Destin d'Amelie Poulain", { aliases: ["Am\u00e9lie"] }))).toBe(true);
  expect(matchesSearch(prepareSearch("spiderman"), hit("movie:2", "Spider-Man"))).toBe(true);
  expect(matchesSearch(prepareSearch("Up"), hit("movie:3", "Setup"))).toBe(false);
  expect(matchesSearch(prepareSearch("\u30ab\u30ca"), hit("tv:4", "\u30ac\u30ca"))).toBe(false);
});

test("uses years to disambiguate remakes but keeps an exact title ending in a number first", () => {
  const dunes = [hit("movie:1", "Dune", { year: 2021, local: true }), hit("movie:2", "Dune", { year: 1984 })];
  expect(rankSearchHits(prepareSearch("Dune (1984)"), dunes)[0]?.key).toBe("movie:2");
  expect(rankSearchHits(prepareSearch("Blade Runner 2049"), [
    hit("movie:1", "Blade Runner", { year: 1982, local: true }), hit("movie:2", "Blade Runner 2049", { year: 2017 }),
  ])[0]?.key).toBe("movie:2");
});

test("finds a book by title plus author and keeps distinct adaptations", () => {
  expect(matchesSearch(prepareSearch("Dune Frank Herbert"), hit("book:1", "Dune", { author: "Frank Herbert" }))).toBe(true);
  expect(rankSearchHits(prepareSearch("Dune"), [hit("book:1", "Dune"), hit("movie:1", "Dune"), hit("tv:1", "Dune")])).toHaveLength(3);
});

test("uses an alternate title and artwork from a duplicate without losing the local card", () => {
  const local = { ...hit("tv:1", "House of Paper", { local: true }), art: [] as string[], href: "/tv/library/1" };
  const remote = { ...hit("tv:1", "Money Heist"), art: ["poster"], href: "/tv/1" };
  const partial = { ...hit("tv:2", "Money Heist Specials"), art: [], href: "/tv/2" };
  const results = rankSearchHits(prepareSearch("Money Heist"), [partial, remote, local], (preferred, duplicate) => ({
    ...preferred, art: [...preferred.art, ...duplicate.art],
  }));
  expect(results).toEqual([{ ...local, art: ["poster"] }, partial]);
});
