import type { Catalog, Some, Terms } from "../../packages/engine/values/evidence";

// Public titles, synthetic release labels and tiny catalog excerpts only. No
// provider URLs, private release IDs, model responses or production files.
type Format = "audiobook" | "ebook" | "movie" | "tv";
type Context = { format: Format; catalog: Catalog };
type Case = {
  context: Context;
  // Each expected member is an item, its advertised or declared coverage,
  // and (for audio and movies) performance or cut. [] means do not match.
  // Separate file expectations are allowed when labels differ.
  examples: Some<[title: string, expected: string[], file?: string | Some<string>, declared?: string[]]>;
};
const source = { provider: "fixture", revision: "1" };
function work(format: Format, title: string, properties: Terms = [], identity: Terms = [],
  subjects: Some<string> = ["work"]): Context {
  return { format, catalog: {
    work: title, revision: "1", searches: [], numbers: [],
    groups: [{ id: "work", names: [title], scope: "work", subjects, source, properties }],
    subjects: [{ id: subjects[0], titles: [], properties }, ...subjects.slice(1).map(id => ({ id, titles: [], properties }))],
    items: subjects.map(subject => ({ id: subject, format, identity, subject })),
  }};
}
function episodes(title: string, ids: Some<string>, absolute: [string, string][], aliases: string[] = []) {
  const c = work("tv", title, [], [], ids);
  c.catalog.groups[0].names = [title, ...aliases];
  c.catalog.numbers = [
    { id: "aired", group: "work", scheme: "aired", source, rows: ids.map(subject => ({ label: subject, subject })) },
    { id: "absolute", group: "work", scheme: "series", source, rows: absolute.map(([label, subject]) => ({label, subject})) },
  ];
  return c;
}

// Run split from docs/tv-anime.md and test/unit/tv-anime.test.ts.
// R2 restarts its numbering. Both episodes stay visible to the reader.
const geass = episodes("Code Geass", ["S01E01", "S02E01"], [["1", "S01E01"]]);
geass.catalog.groups = [...geass.catalog.groups, {
  id: "r2", source, scope: "run", names: ["Code Geass R2"], subjects: ["S02E01"], properties: [],
}];
geass.catalog.numbers = [...geass.catalog.numbers, { id: "r2-local", group: "r2", source,
  scheme: "local", rows: [{ label: "1", subject: "S02E01" }] }];

export const corpus: Case[] = [
  // Reconstruction of the wrong-work and missing part cases from the audit.
  { context: work("audiobook", "Dune", [["author","Frank Herbert"]]), examples: [
    ["Frank Herbert - Dune", ["work"], "Dune - Frank Herbert.m4b"],
    ["Dune by Frank Herbert", ["work"], "Dune [B012345678].m4b"],
    ["Dune by Frank Herbert", ["work"], "Dune - Chronicles, Book 1.m4b"],
    ["Dune by Frank Herbert", ["work"], "Dune Messiah, Book 2.m4b", []],
    ["Dune by Frank Herbert MP3", ["work"], ["Dune/CD 1/01.mp3","Dune/CD 2/01.mp3"]],
    ["Dune by Frank Herbert MP3", ["work"], ["Dune/Part 1/01.mp3","Dune/Part 2/01.mp3"], ["work 1/?","work 2/?"]],
    ["Dune by Frank Herbert MP3", ["work"], ["Dune/CD 1/01.mp3","Dune/CD 3/01.mp3"], []],
    ["Dune by Frank Herbert M4B", ["work"], "Frank Herbert - Dune.m4b"],
    ["Dune Messiah Frank Herbert MP3", [], "Dune Messiah Frank Herbert.mp3"],
    ["Dune Brian Herbert M4B", [], "Dune Brian Herbert.m4b"],
    ["Dune Frank Herbert sample", [], "Dune Frank Herbert sample.mp3"],
    ["Dune Frank Herbert Read by Simon Vance MP3", ["work narrated"], "Dune Frank Herbert Read by Simon Vance.mp3"],
  ]},
  { context: work("audiobook", "Red Rising", [["author","Pierce Brown"]]), examples: [
    ["Red Rising Pierce Brown GraphicAudio Part 1 of 2 M4B", ["work 1/2 dramatized"], "Red Rising Pierce Brown GraphicAudio Part 1 of 2.m4b"],
    ["Red Rising Pierce Brown GraphicAudio Part 2 of 2 M4B", ["work 2/2 dramatized"], "Red Rising Pierce Brown GraphicAudio Part 2 of 2.m4b"],
    ["Red Rising Pierce Brown GA Vol I M4B", ["work 1/? dramatized"], "Red Rising Pierce Brown GA Vol I.m4b"],
    ["Red Rising Pierce Brown GA Vol II M4B", ["work 2/? dramatized"], "Red Rising Pierce Brown GA Vol II.m4b"],
    ["Red Rising Pierce Brown GraphicAudio Part 4 M4B", ["work 4/? dramatized"]],
  ]},
  // Recreated shapes of historical cases in docs/engine-adoption.md. A
  // numbered work title is valid. A numeric filename is insufficient alone.
  { context: work("audiobook", "1984", [["author","George Orwell"]]), examples: [
    ["1984 by George Orwell M4B", ["work"], "1984 George Orwell.m4b"],
    ["George Orwell - 1984 Part 1 of 3", ["work 1/3"], "George Orwell - 1984 Part 1 of 3.m4b"],
    ["George Orwell - 1984 Part 2 of 3", ["work 2/3"], "George Orwell - 1984 Part 2 of 3.m4b"],
    ["George Orwell - 1984 Part 3 of 3", ["work 3/3"], "George Orwell - 1984 Part 3 of 3.m4b"],
  ]},
  { context: work("ebook", "Piranesi", [["author","Susanna Clarke"]]), examples: [
    ["Piranesi by Susanna Clarke EPUB", ["work"], "Piranesi/book.epub"],
    ["Piranesi Susanna Clarke EPUB", ["work"], "Piranesi Susanna Clarke.epub"],
    ["Piranesi by Susanna Clarke PDF", ["work"], "001.pdf", []],
    ["Piranesi by Another Writer EPUB", [], "Piranesi by Another Writer.epub"],
  ]},
  { context: work("movie", "Justice League", [["year","2017"]]), examples: [
    ["Justice League 2017 WEB", ["work normal"], "Justice.League.2017.WEB/movie.mkv"],
    ["Justice League 2017 1080p", ["work normal"], "Justice.League.2017.1080p.mkv"],
    ["Zack Snyder's Justice League 2021 1080p", [], "Zack.Snyders.Justice.League.2021.mkv"],
  ]},
  { context: work("movie", "Zack Snyder's Justice League", [["year","2021"]]), examples: [
    ["Zack Snyder's Justice League 2021 1080p", ["work normal"], "Zack Snyder's Justice League 2021.mkv"],
    ["Justice League 2017 1080p", []],
  ]},
  { context: work("movie", "Blade Runner", [["year","1982"]], [["cut","final"]]), examples: [
    ["Blade Runner 1982 Final Cut 1080p", ["work final"], "Blade.Runner.1982.Final.Cut.mkv"],
    ["Blade Runner 1982 Director's Cut 1080p", [], "Blade Runner 1982 Director's Cut.mkv"],
    ["Blade Runner 1982 Final Cut WEB", ["work final"], "Blade Runner 1982 Theatrical.mkv", []],
  ]},
  // docs/one-piece-canary.md records absolute 590 as special S00E39.
  { context: episodes("One Piece", ["S00E39","S21E01"], [["590","S00E39"],["892","S21E01"]]), examples: [
    ["One Piece S21E01", ["S21E01"], "One.Piece.S21E01/video.mkv"],
    ["One Piece S21E01", ["S21E01"], "One.Piece.S00E39/video.mkv", []],
    ["One Piece - 590 [1080p]", ["S00E39"], "One Piece - 590.mkv"],
    ["One Piece S21E01 - 590", []],
  ]},
  { context: geass, examples: [
    ["Code Geass - 01", ["S01E01"]],
    ["Code Geass R2 - 01", ["S02E01"], "Code Geass R2 - 01.mkv"],
  ]},
  // Alias and absolute start from test/fixtures/tv-feed-eval.ts.
  { context: episodes("Attack on Titan", ["S04E04"], [["63","S04E04"]], ["Shingeki no Kyojin"]), examples: [
    ["Shingeki no Kyojin - 63", ["S04E04"], "Shingeki no Kyojin - 63.mkv"],
    ["Titan A.E. 2000", []],
  ]},
  { context: episodes("A Work", ["S02E01","S02E02"], [["13","S02E01"],["14","S02E02"]]), examples: [
    ["A Work - 13 [1080p]", ["S02E01"]],
    ["A Work S02E01 - 13", ["S02E01"]],
    ["A Work S02E02 - 13", [], "A Work S02E02 - 13.mkv"],
    ["A Work S02 complete", ["S02E01","S02E02"], "A Work S02/S02E01.mkv", ["S02E01"]],
  ]},
];
