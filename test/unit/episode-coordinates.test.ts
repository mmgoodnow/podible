import { expect, test } from "bun:test";
import { coordinatesIn } from "../../packages/engine-readers/episode-coordinates";

function single(name: string, printed: string, season: number, episode: number, allowCompact = false) {
  const start = name.indexOf(printed);
  expect(coordinatesIn(name, allowCompact), name).toEqual([
    { season, first: episode, last: episode, range: false, start, end: start + printed.length },
  ]);
}

test("explicit TV coordinates keep original spans, including punctuation and non-BMP prefixes", () => {
  for (const label of ["2x05", "2 x 05", "2×5", "S02 E05", "S02.Ep5", "S2xE05", "s02-x05",
    "Season 2 Episode 5", "Season.2of4.5of7", "2nd_Season_-_05", "S2 (Ep 5"]) {
    single("🎬 [group] " + label + " 1080p", label, 2, 5);
  }
  single("[0x539]     - S01E01", "S01E01", 1, 1);
  single("  2nd Season 5v2-10bit", "2nd Season 5", 2, 5);
  single("  S2 - 01 [1080p]", "S2 - 01", 2, 1);
  single("1940x01.mkv", "1940x01", 1940, 1);
  single("S2014E18.mkv", "S2014E18", 2014, 18);
  single("S01E02 - 014 [1080p]", "S01E02", 1, 2);
});

test("ranges and separate episodes retain distinct meanings and original order", () => {
  const name = "S01E02-E04+S01E06E08";
  expect(coordinatesIn(name, false)).toEqual([
    { season: 1, first: 2, last: 4, range: true, start: 0, end: 10 },
    { season: 1, first: 6, last: 8, range: false, start: 11, end: 20 },
  ]);
  expect(coordinatesIn("2x03+S01E02", false).map(c => [c.season, c.first])).toEqual([[2,3], [1,2]]);
  // The caller rejects a descending range. Do not silently trim it to the first episode.
  expect(coordinatesIn("S02E08-E06", false)[0]).toMatchObject({ range: true, first: 8, last: 6 });
});

test("localized season and episode pairs use the same coordinate format", () => {
  for (const label of ["Saison 2 Épisode 5", "Staffel.2.Folge.5", "Stagione 2 (2016) 720p Episodio 5",
    "2.Sezon.5.Bölüm", "シーズン2 第5話", "第二季 第五集", "Temporada 2 Capítulo 5"]) {
    single(label + ".mkv", label, 2, 5);
  }
  single("第十一季 第二十三集.mp4", "第十一季 第二十三集", 11, 23);
  single("Temporada.2.720p.HDTV.x264[Cap.205]", "Temporada.2.720p.HDTV.x264[Cap.205", 2, 5, true);
  expect(coordinatesIn("Temporada.1.[Cap.205]", true)).toEqual([]);
});

test("compact TV labels require supporting evidence and no competing numbering scheme", () => {
  for (const [name, printed] of [
    ["   .102.hdtv-x264", "102"], ["   .0102.720p.mkv", "0102"],
    ["    [102] The Pilot.avi", "102"], ["    .2014.102.1080p", "102"], ["    - 102 (02)", "102"],
  ]) {
    single(name, printed, 1, 2, true);
    expect(coordinatesIn(name, false), name).toEqual([]);
  }
  single("Season 2 205.mkv", "Season 2 205", 2, 5, true);
  expect(coordinatesIn("Season 1 105 E02.mkv", true)).toEqual([]);
  single("Season 1 105 E05.mkv", "Season 1 105 E05", 1, 5, true);
  single("Season 2 105 E05.mkv", "Season 2 105 E05", 2, 5, true);
  single("Season 2 - 105.mkv", "Season 2 - 105", 2, 105, true);
  for (const name of ["Season 2 205", "Season 2 105 E05", "Temporada 2 Cap.205"])
    expect(coordinatesIn(name, false), name).toEqual([]);
});

test("bare numbers, pack hints, dates and technical labels cannot assign episodes", () => {
  for (const name of [
    "  - 102", "  - 102 [1080p].mkv", "   .102 (03).mkv", "   .102-104.1080p", "  .001.mkv", "  .102.S01.mkv", "   .102.103.1080p",
    "   .102.Complete.mkv", "   .102.10-bit.mkv", "   .264.mkv", "   .720.mkv", "   .1080.1080p",
    "   .2019.360.720p", "   .2024-01-02.mkv", "   .2024.01.02.1080p", "   .20240102.1080p",
    "   1280x720", "   1920x800", "   16x9", "   2x264", "   S01-02", "   S01 - 02", "   S01-S02",
    "   .102 [103].mkv", "   .101 102.mkv", "   .101 Part 2.mkv", "    S2 - 01-10", "   Season 1 01 02",
    "   S01.1080p", "   Season 1.1080p", "   Season 1 10-bit", "   Season 1 5.1", "   Season 1 12 Episodes",
    "   Season 1 1-12", "   Season 1 24 Complete", "   Season 1-2", "   fooS02E05", "   S02E05beta",
  ]) expect(coordinatesIn(name, true), name).toEqual([]);
});
