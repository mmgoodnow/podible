import { expect, test } from "bun:test";
import { episodeNumber } from "../../packages/engine-readers/episode-numbers";

function parse(text: string) {
  const index = text.indexOf("Orchard");
  return episodeNumber(text.replace("Orchard", "       "), index < 0 ? undefined : index + 7);
}

test("recognize one episode and retain its raw digit span across punctuation, revisions and tags", () => {
  for (const [name, digits] of [
    ["[🎞️ Group] Orchard - 01v2 [720p][12F00E89].mkv", "01"],
    ["[Studio]_Orchard_-_011_-_Next_Story_[H.264_AAC].mkv", "011"],
    ["Orchard.Episode.0.HDTV.1080p", "0"],
    ["[Group] Orchard Ep.5 - New Story Part 1 [BD 10-bit]", "5"],
    ["Orchard Ep_02 [1080p][E-AC-3]", "02"],
    ["Orchard E06v1.5 [1080p][AAC]", "06"],
    ["Orchard+Episode+3.mkv", "3"],
    ["Orchard#01", "01"],
    ["Orchard #02V2 [1080p]", "02"],
    ["Orchard 第01話「春」.mp4", "01"],
    ["【字幕組】【Orchard】[24（END）].mp4", "24"],
    ["Orchard 第12集.mkv", "12"],
    ["Orchard (2008)_04_[720p]", "04"],
    ["Orchard (DVD) - 015 [10bit]", "015"],
    ["[Orchard][20_of_25] [Dual Audio]", "20"],
    ["[Orchard HD Remaster][07][AVC AAC]", "07"],
    ["Orchard! ‒ 100 [1280x720]", "100"],
    ["Orchard-656 Professor's Video Site (Part 1)", "656"],
    ["Orchard.08.A.New.Story.720p.BluRay", "08"],
    ["Orchard-episode-25-1080p.mp4", "25"],
    ["Orchard_05_1080.BD.FLAC.mkv", "05"],
    ["Orchard Part 2 - 03 [1080p]", "03"],
    ["Orchard Episode 1080 (720p)", "1080"],
    ["Orchard - 01 (720p 8 bit AAC)", "01"],
    ["03 - Orchard - New Story.mkv", "03"],
    ["[Group][Subs] 03 [1280x720].mkv", "03"],
    ["02v2.mkv", "02"],
    ["03 [Subs] Orchard - 03v2.mkv", "03"],
  ] as const) {
    const result = parse(name);
    expect(result?.digits, name).toBe(digits);
    expect(name.slice(result!.start, result!.end), name).toBe(digits);
  }
});

test("ignore years, dates, seasons, release metadata, checksums and other non-episode numbers", () => {
  for (const name of [
    "Orchard (2024)", "Orchard - 2024", "Orchard - 2024-04-03", "Orchard - 2024 - 01",
    "Orchard.10.22.2024", "Orchard [20240129]", "Orchard 2nd Cour", "Orchard Part 2",
    "Orchard [1080]", "Orchard - 1080", "Orchard 720p", "Orchard.1080i",
    "Orchard 1280x720", "Orchard 640×480", "Orchard - 640 * 480", "Orchard - 10 bit",
    "Orchard 5.1ch", "Orchard [8-bit]", "Orchard - 24 fps", "Orchard - 256kbps",
    "Orchard 2 GB", "Orchard [H.264][x265]", "Orchard [E-AC-3]", "Orchard - 264",
    "[5F] Orchard [01234567]", "[Subs] Orchard [E83AD672]", "[2023] [Studio] Orchard [BD]",
    "Orchard 12 episodes", "Orchard 4 discs", "Orchard 2 seasons", "Orchard - 12345", "Orchard [DVD-5]", "Orchard OVA 1", "Orchard - 01st",
  ]) expect(parse(name), name).toBeUndefined();
});

test("abstain on conflicting, multiple or fractional episode numbers", () => {
  for (const name of [
    "Orchard - 01-03", "Orchard - 01 - 03", "Orchard - 01-03v2", "Orchard - 01v2-03v2",
    "Orchard.02.5", "Orchard E02.5", "Orchard - 1.25", "Orchard - 01 02", "Orchard - 01+02",
    "Orchard - 01~02", "Orchard - 01&02", "Orchard - 01 to 02", "Orchard - 01 and 02",
    "Orchard #01#02", "Orchard 第01話-03話", "Orchard - 01.12345", "Orchard 01:02",
    "Orchard [01][02]", "Orchard E01E02", "Orchard E01 - E02", "Orchard Ep01 #02",
    "Orchard 1 Episode 2", "Orchard 第1話 第2話", "02 [Group] Orchard - 03",
  ]) expect(parse(name), name).toBeUndefined();
});
