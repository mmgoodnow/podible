import { expect, test } from "bun:test";
import { itemKey } from "@podible/engine/item";
import { bookImport } from "@podible/books/files";
import { movieLink } from "@podible/movies/plex";
import { tvLink } from "@podible/tv/plex";

test("book formats keep distinct items and explicit part order", () => {
  expect(["ebook", "audio"].map(media => itemKey({ media, id: 7 }))).toEqual(["ebook:7", "audio:7"]);
  const parts = ["B.mp3", "A.mp3"].map(sourcePath => ({ sourcePath, ext: ".mp3", size: 100 }));
  expect(bookImport("audio", parts, true).files.map(file => file.sourcePath)).toEqual(["B.mp3", "A.mp3"]);
  expect(() => bookImport("ebook", parts, true)).toThrow("exactly one ebook");
});

test("movie publication keeps targets and versions distinct", () => {
  const link = (target: number, version: number) => movieLink({ title: "Film", tmdbId: 2 }, target, version, 0, ".mkv");
  expect(link(12, 3)).toContain("t12v3");
  expect(link(13, 3)).not.toBe(link(12, 3));
  expect(link(12, 4)).not.toBe(link(12, 3));
});

test("a double episode publishes its exact range and cannot imply a missing episode", () => {
  const link = (...episodes: number[]) => tvLink({ title: "Series", tvdbId: 1 }, 2, 3,
    episodes.map(episode => ({ season: 1, episode })), ".mkv");
  expect(link(1, 2)).toContain("S01E01-E02");
  expect(() => link(1, 3)).toThrow("contiguous");
});
