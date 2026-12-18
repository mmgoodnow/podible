import { expect, test } from "bun:test";
import { movieLink } from "@podible/movies/plex";
import { tvLink, tvdbAiredNumber } from "@podible/tv/plex";

const title = '  Cafe\u0301<>:"/\\|?*\x00\x1f   Noir  ';
const series = { title, year: 2020, tvdbId: 41 };
const first = { season: 2, episode: 9 };

test("movie links distinguish targets sharing a version and only suffix later parts", () => {
  const movie = { title, year: 1999, tmdbId: 42 };
  expect(movieLink(movie, 3, 17, 0, ".mkv")).toBe("Caf\u00e9 Noir (1999) {tmdb-42}/Caf\u00e9 Noir - t3v17.mkv");
  expect(movieLink(movie, 4, 17, 1, ".mp4")).toBe("Caf\u00e9 Noir (1999) {tmdb-42}/Caf\u00e9 Noir - t4v17 - pt2.mp4");
});

test("TV links render contiguous ranges and season zero specials", () => {
  expect(tvLink(series, 3, 17, [first, { season: 2, episode: 10 }], ".mkv"))
    .toBe("Caf\u00e9 Noir (2020) {tvdb-41}/Season 02/Caf\u00e9 Noir - S02E09-E10 - t3v17.mkv");
  expect(tvLink({ title: "/?", tvdbId: 41 }, 3, 17, [{ season: 0, episode: 101 }], ".mp4"))
    .toBe("Series {tvdb-41}/Season 00/Series - S00E101 - t3v17.mp4");
});

test("title fallback and truncation are family specific", () => {
  expect(movieLink({ title: "/?", tmdbId: 42 }, 1, 2, 0, ".mkv")).toBe("Movie {tmdb-42}/Movie - t1v2.mkv");
  const long = "a".repeat(101);
  const movie = long.slice(0, 100);
  const show = long.slice(0, 90);
  expect(movieLink({ title: long, tmdbId: 42 }, 1, 2, 0, ".mkv"))
    .toBe(`${movie} {tmdb-42}/${movie} - t1v2.mkv`);
  expect(tvLink({ title: long, tvdbId: 41 }, 1, 2, [first], ".mkv"))
    .toBe(`${show} {tvdb-41}/Season 02/${show} - S02E09 - t1v2.mkv`);
});

test("TVDB aired coordinates cannot be inferred from other numbering schemes", () => {
  const dvd = { scheme: "tvdb:dvd", season: 1, episode: 1 };
  const aired = { scheme: "tvdb:aired", season: 0, episode: 2 };
  expect(tvdbAiredNumber({ numbering: [dvd, aired] })).toEqual({ season: 0, episode: 2 });
  for (const numbering of [[dvd], [{ ...aired, season: null }], [{ ...aired, episode: null }]])
    expect(() => tvdbAiredNumber({ numbering })).toThrow("A verified TVDB aired mapping is required for this Plex view");
});

test("TV links require series identity and an ordered contiguous range within one season", () => {
  expect(() => tvLink({ title }, 1, 2, [first], ".mkv")).toThrow("Plex TV publication needs an explicit TVDB series identity");
  for (const coordinates of [
    [], [first, first], [first, { season: 2, episode: 8 }],
    [first, { season: 2, episode: 11 }], [first, { season: 3, episode: 10 }],
  ])
    expect(() => tvLink(series, 1, 2, coordinates, ".mkv"))
      .toThrow("A multi-episode Plex file requires contiguous provider episodes in one season");
});
