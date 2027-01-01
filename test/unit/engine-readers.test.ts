import { expect, test } from "bun:test";
import { emptySlice, step } from "@podible/engine/step";
import { defaultVideoQualityPolicy, videoReadingProfile, type VideoQualityPolicy } from "@podible/video/quality";
import { defaultPolicy } from "../../src/media/lifecycle-policy";
import type { Basis, Catalog, FileEntry, FileInput, Listing, ListingInput, Terms } from "../../packages/engine/values/evidence";
import { registrationFor, registrations } from "../../src/runtime/lifecycle-readers";
import { albumCatalog, albumOffers, albumRegistration } from "../fixtures/album-family/lifecycle";

const source = { provider: "test", revision: "one" };
function catalog(format: string): Catalog {
  const ids = format === "tv" ? ["a", "b"] as const : ["a"] as const;
  return {
    work: "w", revision: "1", searches: [],
    groups: [{ id: "work", scope: "work", names: ["Orchard"], subjects: ids, source, properties: [] }],
    subjects: [{ id: "a", titles: [], properties: [] }, { id: "b", titles: [], properties: [] }],
    items: ids.map(subject => ({ id: "item-" + subject, subject, format, identity: [] })),
    numbers: [{ id: "aired", group: "work", source, scheme: "aired", rows: [
      { label: "S01E01", subject: "a" }, { label: "S01E02", subject: "b" },
    ] }],
  };
}

function fixture(format: string, scope = catalog(format), registration = registrationFor(format)) {
  const { reader, readerVersion, schema } = registration;
  const basis: Basis = { format, work: scope.work, catalog: scope.revision, schema, reader: readerVersion };
  function listings(a: Listing, ...others: Listing[]) {
    const input: ListingInput = {
      catalog: scope, listings: [a, ...others], key: { ...basis, kind: "listings", batch: "batch", revision: "1" },
    };
    return reader.readListings(input);
  }
  function files(stage: "observed" | "declared", first: FileEntry, ...rest: FileEntry[]) {
    const input: FileInput = {
      catalog: scope, files: [first, ...rest], title: "Orchard", neighbors: [],
      key: { ...basis, kind: "files", release: "A", revision: "1", stage },
    };
    return reader.readFiles(input);
  }
  return { listings, files };
}

function listing(id: string, title: string, labels: Terms = []): Listing {
  return { id, revision: "1", title, labels, foundBy: [{ via: "manual", source: "fixture" }] };
}

function file(path: string, index = 0, properties: Terms = []): FileEntry {
  return { index, path, properties, tracks: [], bytes: 32000 };
}

test("four static registrations and no inherited property lookup", () => {
  expect(Object.keys(registrations).sort()).toEqual(["audiobook", "ebook", "movie", "tv"]);
  expect(() => registrationFor("toString")).toThrow();
});

test("a held-out registration supplies ordered tracks and shared file indices without joining the defaults", () => {
  const format = albumRegistration.format;
  const reg = registrationFor(format, [albumRegistration]);
  expect(() => registrationFor(format)).toThrow();
  expect(() => registrationFor(format, [reg, reg])).toThrow();
  expect(() => registrationFor("tv", [{ ...reg, format: "tv" }])).toThrow();
  expect(reg.playback).toBe("require-end");
  const { listings, files } = fixture(format, albumCatalog, reg);
  const [pair, last] = albumOffers;
  const first = listings(listing("pair", pair.title)).results[0].prospects[0]!;
  expect(first.coverage).toMatchObject({ kind: "parts", end: { kind: "stated", total: 3 },
    parts: [{ position: 1 }, { position: 2 }] });
  for (const stage of ["declared", "observed"] as const) {
    const read = files(stage, file(pair.path, 5), file(last.path, 9));
    expect(read.bundles.flatMap(bundle => bundle.coverage.kind === "parts"
      ? bundle.coverage.parts.map(p => [p.position, p.content[0].index]) : [])).toEqual([[1, 5], [2, 5], [3, 9]]);
  }
});

test("open GraphicAudio releases retain gaps, a late fourth part and one stable recording across sources", () => {
  const { listings, files } = fixture("audiobook");
  expect(registrationFor("audiobook").playback).toBe("gap-free");
  const label = (i: number) => "Orchard GraphicAudio Part " + i;
  const offer = (i: number) => listing(String(i), label(i) + " M4B");
  const open = listings(offer(3), offer(1)).results;
  expect(open.map(row => row.prospects[0]?.coverage)).toMatchObject([3, 1].map(position =>
    ({ kind: "parts", end: { kind: "open" }, parts: [{ position }] })));
  const choice = open[0].prospects[0]!.coverage;
  if (choice.kind !== "parts") throw Error("Missing parts");
  for (const i of [1, 2, 3, 4]) {
    const value = file(label(i) + ".m4b");
    const stages = [listings(offer(i)).results[0].prospects[0], files("declared", value).bundles[0],
      files("observed", { ...value, tracks: [{ kind: "audio", language: "en" }] }).bundles[0]];
    for (const read of stages) expect(read?.coverage).toMatchObject({ kind: "parts", group: choice.group,
      end: { kind: "open" }, parts: [{ position: i }] });
  }
  for (const other of [file("Orchard Part 2.m4b"), file(label(2) + ".m4b", 1, [["narrator", "Another"]])]) {
    const read = files("observed", other).bundles[0]?.coverage;
    expect(read?.kind === "parts" && read.group !== choice.group).toBe(true);
  }
});

test("book boundaries separate work titles, writing credits and production labels", () => {
  const read = (title: string, author: string, label: string) => {
    const scope = catalog("audiobook");
    scope.groups[0].names = [title];
    scope.subjects[0].properties = [["author",author]];
    return fixture("audiobook",scope).listings(listing("a",label)).results[0].prospects[0];
  };
  const dune = (text:string) => read("Dune","Frank Herbert",text);
  for (const text of ["Dune [English] by Brian Herbert","Dune Graphic Audio by Brian Herbert",
    "[MP3] Children of Dune - Frank Herbert","Frank Herbert - Children of Dune",
    "Dune - Vol 1 of 2 - Part 1 of 6","Dune Vol IIX","Dune Vol. II and III"]) {
    expect(dune(text),text).toBeUndefined();
  }
  expect(dune("Dune Read by Simon Vance MP3")?.edition).toContainEqual(["narrator","simon vance"]);
  expect(dune("Dune Full Cast MP3")?.edition).toEqual([]);
  expect(read("The Hobbit","J.R.R. Tolkien","The Hobbit Narrated by Andy Serkis (2020) M4B")?.edition)
    .toContainEqual(["narrator","andy serkis"]);
  expect(read("The Final Empire","Brandon Sanderson","Brandon Sanderson - The Final Empire (Mistborn #1) MP3")?.coverage.kind)
    .toBe("whole");
  expect(dune("Part 1 - Dune M4B")?.coverage).toMatchObject({kind:"parts",parts:[{position:1}]});
  expect(dune("Dune GA Vol. II of III M4B")?.coverage).toMatchObject({
    kind:"parts", end:{kind:"stated", total:3}, parts:[{position:2}],
  });
  expect(read("Part II","John Smith","John Smith - Part II MP3")?.coverage.kind).toBe("whole");
  expect(read("The Hobbit","J.R.R. Tolkien","J R R Tolkien - The Hobbit - 64 kbps MP3")?.coverage.kind).toBe("whole");
  for (const label of ["JRR Tolkien - The Hobbit","Tolkien, JRR - The Hobbit","The Hobbit by JRR Tolkien"])
    expect(read("The Hobbit","J. R. R. Tolkien",label)?.edition,label).toContainEqual(["author","J. R. R. Tolkien"]);
  for (const label of ["JRS Tolkien - The Hobbit","The Hobbit by JR Tolkien","Tolkien, JRR - The Hobbit 2"])
    expect(read("The Hobbit","J. R. R. Tolkien",label),label).toBeUndefined();
  expect(read("The Hobbit","John Ronald Reuel Tolkien","JRR Tolkien - The Hobbit")).toBeUndefined();
  for (const text of ["Weir, Andy - Project Hail Mary (Unabridged)","Andy Weir - Project Hail Mary (Audible)",
    "Project Hail Mary [ENG]","Andy Weir - [Series #2] - Project Hail Mary"]) {
    expect(read("Project Hail Mary","Andy Weir",text)?.coverage.kind,text).toBe("whole");
  }
});

test("book filenames can separate a series number from a credited title without dropping sequel words", () => {
  for (const format of ["audiobook","ebook"]) {
    const scope=catalog(format);
    scope.subjects[0].properties=[["author","J Lane"]];
    const {files}=fixture(format,scope);
    const ext=format==="audiobook"?".m4b":".epub";
    for (const stage of ["declared","observed"] as const) {
      for (const label of ["J Lane - [Seasons 02] - Orchard","Seasons 02 - Orchard - J Lane","Orchard: A Novel - J Lane"])
        expect(files(stage,file(label+ext)).bundles,label).toHaveLength(1);
      for (const label of ["J Lane - [Seasons 02] - Orchard Returns","Orchard: Another Story by J Lane",
        "Seasons 02 - Orchard - Other Writer","Orchard 2","OrchardReturns"])
        expect(files(stage,file(label+ext)).bundles,label).toHaveLength(0);
    }
  }
});

test("a pack advertises a range but each declared and observed member supplies only its own part", () => {
  const { listings, files } = fixture("audiobook");
  const pack = "Orchard GraphicAudio Parts 1-3 of 3";
  const found = listings(listing("p", pack + " M4B"), listing("s", "Orchard GraphicAudio Part 1 of 3 M4B"));
  const all = found.results[0].prospects[0]!.coverage;
  expect(all).toMatchObject({ kind: "parts", end: { kind: "stated", total: 3 },
    parts: [{ position: 1 }, { position: 2 }, { position: 3 }] });
  const one = found.results[1]!.prospects[0]!.coverage;
  if (one.kind !== "parts" || all.kind !== "parts") throw Error("Missing claims");
  expect(one.group).toBe(all.group);
  expect(one.parts).toHaveLength(1);
  const member = (i: number) => file(pack + "/Part " + i + " of 3.m4b", i + 5);
  for (const stage of ["declared", "observed"] as const) {
    const read = files(stage, member(1), member(3));
    expect(read.bundles.map(b => b.coverage)).toMatchObject([1, 3].map(position => ({
      kind: "parts", group: all.group, end: { kind: "stated", total: 3 },
      parts: [{ position, content: [{ index: position + 5 }] }],
    })));
    expect(files(stage, member(4)).conflicts[0]?.reason).toBe("inconsistent-parts");
  }
  for (const label of ["Part 0", "Parts 3-1", "Parts 1-900000", "Parts 1-3 of 2"]) {
    expect(listings(listing("bad", "Orchard " + label + " M4B")).results[0].conflicts[0]?.reason)
      .toBe("inconsistent-parts");
  }
});

test("a pack cannot turn a differently named work or ambiguous member into a complete book", () => {
  const { listings, files } = fixture("audiobook");
  const dir = "Orchard GraphicAudio Parts 1-3 of 3/";
  const r = files("observed", file(dir + "Another Book Part 2.m4b", 2), file(dir + "Orchard.m4b", 3));
  expect(r.bundles).toEqual([]);
  expect(r.unresolved.map(f=>f.reason)).toEqual(["unknown-title","missing-evidence"]);
  expect(r.unresolved[0]?.cites[0]).toMatchObject({span:{text:{in:"path",index:2}}});
  for (const label of ["Part 1.5", "Parts 1 & 3", "Parts 1 and 3"]) {
    const row = listings(listing("bad", "Orchard " + label + " M4B")).results[0];
    expect(row.prospects).toEqual([]);
    expect(row.unresolved[0]?.reason).toBe("missing-evidence");
  }
  const named = listings(listing("A", "Orchard Narrated by Alice Part 1 M4B"),
    listing("B", "Orchard Narrated by Bob Part 2 M4B"));
  const groups = named.results.map(row => row.prospects[0]?.coverage)
    .map(c => c?.kind === "parts" ? c.group : undefined);
  expect(groups.every(Boolean)).toBe(true);
  expect(new Set(groups).size).toBe(2);
  const conflict = files("observed", file("Orchard Narrated by Alice Part 1.m4b", 4, [["narrator", "Bob"]]));
  expect(conflict.bundles).toEqual([]);
  expect(conflict.conflicts[0]?.reason).toBe("contradictory-labels");
});

test("season titles suggest only requested episodes and never prove the contents of a file", () => {
  const scope = catalog("tv");
  const { listings, files } = fixture("tv",scope);
  const prospects = (title: string) => listings(listing("p",title)).results[0].prospects.map(p=>p.item);
  for (const title of ["Orchard.S01.1080p","Orchard Season 1 1080p","Orchard.S01E01-E02.1080p"])
    expect(prospects(title)).toEqual(["item-a","item-b"]);
  for (const title of ["Orchard Season 1 Episode 2","Orchard S01 E02","Orchard 1x02"])
    expect(prospects(title)).toEqual(["item-b"]);
  for (const title of ["Orchard.S02.1080p","Orchard.S01-S02",
    "Orchard.S01-02","Other.S01.1080p","Orchard.S01.sample"])
    expect(prospects(title)).toEqual([]);
  for (const stage of ["declared","observed"] as const) {
    expect(files(stage,file("Orchard.S01.1080p.mkv")).bundles).toEqual([]);
    expect(files(stage,file("Orchard.S01.1080p/S01E02.mkv")).bundles.map(b=>b.item)).toEqual(["item-b"]);
  }
  scope.items = [scope.items[1]!];
  expect(prospects("Orchard.S01.1080p")).toEqual(["item-b"]);
  scope.numbers = [...scope.numbers,{...scope.numbers[0]!,id:"other",rows:[{label:"S01E01",subject:"b"}]}];
  expect(prospects("Orchard.S01.1080p")).toEqual([]);
});

test("a shared double episode cannot claim the missing third episode from the pack title", () => {
  const scope = catalog("tv");
  scope.groups = [{ ...scope.groups[0], subjects: ["a", "b", "c"] }];
  scope.subjects = [...scope.subjects, { id: "c", titles: [], properties: [] }];
  scope.items = [...scope.items, { id: "item-c", subject: "c", format: "tv", identity: [] }];
  scope.numbers = [{ ...scope.numbers[0]!, rows: [...scope.numbers[0]!.rows, { label: "S01E03", subject: "c" }] }];
  const { listings, files } = fixture("tv", scope);
  const pack = "Orchard.S01E01-E03.1080p";
  expect(listings(listing("p", pack)).results[0].prospects.map(p => p.item)).toEqual(["item-a", "item-b", "item-c"]);
  for (const stage of ["declared", "observed"] as const) {
    const pair = files(stage, file(pack + "/Orchard.S01E01-E02.1080p.mkv", 6));
    expect(pair.bundles.map(b => [b.item, b.coverage.kind === "whole" && b.coverage.content[0].index]))
      .toEqual([["item-a", 6], ["item-b", 6]]);
    expect(files(stage, file("Orchard.S01E03.1080p.mkv")).bundles.map(b => b.item)).toEqual(["item-c"]);
  }
});

for (const [format, label, quality1, quality2] of [
  ["audiobook", "container", "m4b", "mp3"],
  ["ebook", "container", "epub", "pdf"],
  ["movie", "resolution", "1080p", "720p"],
  ["tv", "resolution", "1080p", "720p"],
] as const) {
  test(format + " keeps both offers, every requested item and their ordering-independent evidence", () => {
    const { listings, files } = fixture(format);
    expect(registrationFor(format).defaults.default.tiers).toEqual([[[label, quality1]], [[label, quality2]]]);
    const title = format === "tv" ? "Orchard.S01E01-E02." : "Orchard.";
    const a = listing("A", title + quality1), b = listing("B", title + quality2);
    const forward = listings(a, b);
    expect([...forward.results]).toEqual([...listings(b, a).results].reverse());
    const ids = format === "tv" ? ["item-a", "item-b"] : ["item-a"];
    expect(forward.results[0].prospects.map(p => p.item)).toEqual(ids);
    const terms = (value: string): Terms => label === "resolution"
      ? [[label, value], ["unlabeled-resolution", value]] : [[label, value]];
    expect(forward.results.map(r => r.prospects[0]?.quality)).toEqual([terms(quality1), terms(quality2)]);
    for (const stage of ["declared", "observed"] as const) {
      const reading = format === "tv" ? files(stage, file("Orchard.S01E01.1080p.mkv", 7),
        file("Orchard.S01E02.1080p.mkv", 3))
        : files(stage, file("Orchard." + quality1 + (format === "movie" ? ".mkv" : ""), 7));
      expect(reading.bundles.map(b => b.item)).toEqual(ids);
      expect(reading.bundles.map(b => b.quality)).toEqual(ids.map(() => terms(quality1)));
      expect(reading.bundles.map(b => b.coverage.kind === "whole" && b.coverage.content[0].index))
        .toEqual(format === "tv" ? [7, 3] : [7]);
      expect(reading.conflicts).toEqual([]);
      expect(reading.bundles[0]?.observed).toEqual([]);
    }
  });
}

test("a shared episode file supplies both subjects, a sample and a traversal supply neither", () => {
  const { files } = fixture("tv");
  const r = files("observed", file("Orchard.S01E01+S01E02.1080p.mkv", 2),
    file("Orchard.S01E02.sample.mkv", 3), file("../Orchard.S01E02.mkv", 4));
  expect(r.bundles.map(b => b.item)).toEqual(["item-a", "item-b"]);
  expect(r.conflicts.map(c => c.indices)).toEqual([[3], [4]]);
});

test("a pack folder does not assign every episode to every member", () => {
  const { files } = fixture("tv");
  const path = "Orchard.S01E01-E02.1080p/S01E02.mkv";
  const r = files("declared", file(path));
  expect(r.bundles.map(b => b.item)).toEqual(["item-b"]);
  const span = r.bundles[0]!.identification!.labels[0].printed;
  expect(path.slice(span.start, span.end)).toBe("S01E02");
});

test("an episode number must resolve against the catalog and cite its original digits outside the series name", () => {
  const scope = catalog("tv");
  scope.groups = [{ ...scope.groups[0], names: ["Orchard", "Orchard 100 Years", "Café Sample", "The Meadow"] }];
  scope.numbers = [...scope.numbers, { id:"absolute", group:"work", source, scheme:"series", rows:[
    {label:"100",subject:"a"}, {label:"2",subject:"b"}, {label:"1",subject:"a"},
  ] }];
  const { files, listings } = fixture("tv",scope);
  for (const title of ["[Group] Orchard - 100 Years - 02v2", "Cafe.Sample.Ep02", "Orchard_#02_[1080p]", "Meadow, The.Ep02"]) {
    expect(listings(listing("p",title)).results[0].prospects.map(p=>p.item)).toEqual(["item-b"]);
    const path = "📺/"+title+".mkv";
    for (const stage of ["declared","observed"] as const) {
      const rows = files(stage,file(path)).bundles;
      expect(rows.map(b=>b.item)).toEqual(["item-b"]);
      const span = rows[0].identification!.labels[0].printed;
      expect(path.slice(span.start,span.end)).toBe("02");
    }
  }
  for (const title of ["Orchard - 100 Years", "Orchard 1080p", "Orchard 1x01 - 02", "Orchard 02 Preview",
    "Orchard - 01.5", "Orchard 02.patch.7z", "Another Orchard 1x01", "Barney & Orchard 1x01",
    "Orchard's Adventures 1x01", "Orchard.S01.mkv", "Orchard.S01E01.proof.jpg", "Orchard Season 1 Episode 3"])
    expect(listings(listing("p",title)).results[0].prospects,title).toEqual([]);
});

test("one season directory can qualify an episode number without claiming other files in the pack", () => {
  const {files} = fixture("tv");
  for (const path of ["Orchard/Season 1/E02 - Finale.mkv", "Orchard S01/Orchard - 02.mkv",
      "Orchard/1st Season/02.mp4"]) {
    const result = files("declared",file(path));
    expect(result.bundles.map(b=>b.item),path).toEqual(["item-b"]);
    const printed = result.bundles[0].identification!.labels[0].printed;
    expect(path.slice(printed.start,printed.end)).toMatch(/(?:1st Season|Season 1|S01)\/.*02$/);
  }
  for (const path of ["Orchard/02.mkv","Orchard S01/Another Title - 02.mkv","Orchard S01/02-04.mkv",
    "Orchard S01/Season 2/E01.mkv","Orchard S01-02/01.mkv", "Orchard S01/1080p.mkv",
    "Orchard S01/Another Title S01E02.mkv", "Orchard S01/Extras/01.mkv","Orchard S01/Season 1 105 E02.mkv"])
    expect(files("observed",file(path)).bundles,path).toEqual([]);
});

test("interpret local numbering in scope and keep competing series numbers unresolved", () => {
  const scope = catalog("tv");
  scope.groups = [scope.groups[0], { id: "part2", scope: "run", names: ["Orchard Part 2"], subjects: ["b"], source, properties: [] }];
  scope.numbers = [...scope.numbers,
    { id: "second", group: "part2", source, scheme: "local", rows: [{ label: "01", subject: "b" }] },
    { id: "series1", group: "work", source, scheme: "series", rows: [{ label: "51", subject: "a" }] },
    { id: "series2", group: "work", source, scheme: "series", rows: [{ label: "51", subject: "b" }] }];
  scope.items = [scope.items[1]!];
  const { files } = fixture("tv", scope);
  expect(files("observed", file("Orchard Part 2 - 01.mkv")).bundles[0]?.item).toEqual("item-b");
  expect(files("observed", file("Orchard - 51.mkv")).unresolved[0]?.reason).toBe("ambiguous-number");
  expect(files("observed", file("Orchard S01E02 - 51.mkv")).bundles[0]?.item).toEqual("item-b");
});

test("title-only labels do not count as probes or override an actual conflicting recording", () => {
  const scope = catalog("audiobook");
  scope.items = [{ ...scope.items[0]!, identity: [["narrator", "N"]] }];
  const { files, listings } = fixture("audiobook", scope);
  const found = listings(listing("A", "Orchard M4B", [["narrator", "N"]]), listing("B", "Another Book MP3"));
  expect(found.results[0].prospects[0]?.observed).toEqual([]);
  expect(found.results[1]?.prospects).toEqual([]);
  const wrong = files("observed", file("Orchard.m4b", 0, [["narrator", "X"]]));
  expect(wrong.bundles).toEqual([]);
  expect(wrong.conflicts[0]?.reason).toBe("wrong-identity");
  const right = files("observed", file("Orchard.m4b", 0, [["narrator", "N"]]));
  expect(right.bundles[0]?.observed).toEqual([["narrator", "N"]]);
});

test("an ebook file list preserves alternatives and an audiobook count does not claim a complete item", () => {
  const pair = fixture("ebook").files("declared", file("Orchard.pdf", 4), file("Orchard.epub", 8));
  expect(pair.bundles.map(b => b.quality)).toEqual([[["container", "pdf"]], [["container", "epub"]]]);
  const part = fixture("audiobook").files("observed", file("Orchard 2 of 5.mp3"));
  expect(part.bundles[0]?.coverage).toMatchObject({ kind: "parts", end: { kind: "stated", total: 5 } });
});

test("year and actual resolution conflicts cannot disappear behind a matching movie title", () => {
  const scope = catalog("movie");
  scope.subjects = [{ id: "a", titles: ["Orchard"], properties: [["year", "2024"]] }];
  const { files } = fixture("movie", scope);
  const r = files("observed", file("Orchard.2023.1080p.mkv"), file("Orchard.2024.1080p.mkv", 1, [["resolution", "720p"]]));
  expect(r.bundles).toEqual([]);
  expect(r.conflicts.map(c => c.reason)).toEqual(["wrong-identity", "contradictory-labels"]);
});

test("a shared movie title needs independent title evidence in listings and files", () => {
  const scope = catalog("movie");
  scope.groups = [{ ...scope.groups[0], names: ["Orchard", "La Forêt", "Hidden Grove"],
    ambiguousNames: ["LA FORET", "Orchard"] }];
  // The same ambiguous title can also appear on the subject itself.
  scope.subjects = [{ id: "a", titles: ["Orchard"], properties: [["year", "2020"]] }];
  const { listings, files } = fixture("movie", scope);
  for (const title of ["La.Forêt.2020", "Orchard", "La-Foret.Orchard.2020"]) {
    const result = listings(listing("a", title)).results[0];
    expect(result.prospects).toEqual([]);
    expect(result.unresolved[0]?.reason).toBe("missing-evidence");
    for (const stage of ["declared", "observed"] as const) {
      const reading = files(stage, file(title + ".mkv"));
      expect(reading.bundles).toEqual([]);
      expect(reading.unresolved[0]?.reason).toBe("missing-evidence");
    }
  }
  for (const title of ["Hidden.Grove.2020", "Orchard.Hidden.Grove.2020"]) {
    expect(listings(listing("b", title)).results[0].prospects).toHaveLength(1);
    expect(files("observed", file(title + ".mkv")).bundles).toHaveLength(1);
  }
});

test("a shorter movie name within a shared title is not independent evidence", () => {
  const scope = catalog("movie");
  scope.groups = [{ ...scope.groups[0], names: ["Orchard", "The Orchard"],
    ambiguousNames: ["The Orchard"] }];
  const { listings } = fixture("movie", scope);
  expect(listings(listing("a", "The.Orchard.2020")).results[0].prospects).toEqual([]);
  expect(listings(listing("b", "The.Orchard.AKA.Orchard.2020")).results[0].prospects).toHaveLength(1);
  scope.groups = [{ ...scope.groups[0], ambiguousNames: ["Orchard"] }];
  expect(listings(listing("c", "The.Orchard.2020")).results[0].prospects).toHaveLength(1);
});

// Exercise the actual reader and the same pre-acquisition decision as RSS.
// Previous evidence comes from a separately read file, never the new title.
function replacement(format: "audiobook" | "ebook" | "movie" | "tv", original: string, candidate: string, labels: Terms = [],
  policy: VideoQualityPolicy = defaultVideoQualityPolicy) {
  const scope = catalog(format);
  const reg = registrationFor(format);
  const {files, listings} = fixture(format, scope);
  const prior = files("observed", file(original)).bundles[0]!;
  const reading = listings(listing("replacement", candidate, labels));
  const at = "2026-04-01T00:00:00.000Z";
  const item = prior.item;
  const input = { ...reading.key.input, stage:"observed" as const, kind:"files" as const, release:"prior" };
  const decision = step({
    ...emptySlice([{scope:"catalog",id:scope.work,revision:scope.revision}]),
    catalog: { work:scope.work, revision:scope.revision, fields:reg.fields, items:scope.items, queries:[] },
    policy: defaultPolicy(scope, reg, format === "movie" || format === "tv" ? videoReadingProfile(policy) : undefined),
    claims: [{item,owners:[]}],
    demands: [{id:"request",actor:"reader",generation:1,source:"direct",item,purpose:"library",state:"wanted"}],
    versions: [{id:"prior",item,status:"active",edition:prior.edition,quality:prior.quality,
      content:{kind:"whole",content:[{file:"old",revision:"1",role:"primary",index:0,inspection:"old",
        bundle:prior.id,reading:{input,assistance:{kind:"off"}}}]}}],
  }, {id:"arrival",at,event:{kind:"batch",reading,input:{key:reading.key.input,listings:[
    {id:"replacement",source:{source:"fixture",externalId:"replacement",revision:"1"}},
  ]}}});
  return decision.changes.filter(c=>c.kind==="assign").map(c=>c.reason);
}

test("a container gain requires the same positively identified recording on both sides", () => {
  const stem = "Orchard English Unabridged Edition 1 Narrated by Alice";
  const current = stem + ".mp3";
  expect(replacement("audiobook",current,stem+" M4B")).toEqual(["upgrade"]);
  for (const proposed of [
    stem.replace("Alice","Bob"), stem.replace("English","Spanish"), stem.replace("Unabridged","Abridged"),
    stem.replace("Edition 1","Edition 2"), stem.replace("Alice","Unknown"), stem.replace("English",""),
    stem.replace("Unabridged",""), stem.replace("Edition 1",""), stem.replace("Narrated by Alice",""),
    stem+" GraphicAudio", stem+" Spanish", stem+" Edition 2", stem+" Part 1", stem+" MP3", "Orchard",
  ]) expect(replacement("audiobook",current,proposed+" M4B"), proposed).toEqual([]);
  expect(replacement("audiobook","Orchard.mp3",stem+" M4B")).toEqual([]);
  expect(replacement("audiobook",current,stem+" M4B",[["narrator","Bob"]])).toEqual([]);
  expect(replacement("audiobook",current,stem+" MP3")).toEqual([]);
});

test("ebook language, edition and translation evidence survive a PDF to EPUB upgrade", () => {
  const stem = "Orchard English Edition 1 Translated by Robin";
  const current = stem + ".pdf";
  expect(replacement("ebook",current,stem+" EPUB")).toEqual(["upgrade"]);
  for (const proposed of [stem.replace("Robin","Rene"),stem.replace("Translated by Robin",""),
    stem.replace("English","Spanish"),stem.replace("Edition 1","Edition 2"),stem+" Illustrated",stem+" Adapted by Jean"])
    expect(replacement("ebook",current,proposed+" EPUB"),proposed).toEqual([]);
  expect(replacement("ebook","Orchard.pdf","Orchard EPUB")).toEqual([]);
});

test("a language in the work name cannot identify the language of the recording",()=>{
  const scope = catalog("audiobook");
  scope.groups[0].names = ["The English Patient"];
  const read = fixture("audiobook",scope).listings(listing("one","The English Patient Edition 1 Narrated by Alice MP3"));
  expect(read.results[0].prospects[0]!.edition).not.toContainEqual(["language","en"]);
});

test("an illustrated or layout-dependent PDF cannot be replaced on container preference alone", () => {
  const stem = "Orchard English Edition 1";
  for (const marker of ["Cookbook","Fixed Layout","Illustrated","Graphic Novel"]) {
    const original = stem+" "+marker+".pdf";
    expect(replacement("ebook",original,stem+" EPUB")).toEqual([]);
    expect(replacement("ebook",original,stem+" "+marker+" EPUB")).toEqual([]);
  }
  const registration = registrationFor("ebook");
  const scope = catalog("ebook");
  const unmarked = registration.reader.readFiles({
    key:{format:"ebook",work:scope.work,catalog:scope.revision,schema:registration.schema,
      reader:registration.readerVersion,kind:"files",release:"prior",revision:"1",stage:"observed"},
    catalog:scope,title:stem+" Cookbook PDF",files:[file(stem+".pdf")],neighbors:[],
  }).bundles[0]!;
  expect(unmarked.edition).toContainEqual(["layoutFormat","pdf"]);
  expect(unmarked.observed).toEqual([]);
});

for (const format of ["movie", "tv"] as const) {
  const stem = format === "movie" ? "Orchard 2024" : "Orchard S01E01";
  test(format + " inherits release labels without inventing measurements or losing contradictions", () => {
    const scope = catalog(format);
    const reg = registrationFor(format);
    const read = (title: string, path: string, labels: Terms = []) => reg.reader.readFiles({
      key: { format, work: scope.work, catalog: scope.revision, schema: reg.schema,
        reader: reg.readerVersion, kind: "files", stage: "observed", release: "A", revision: "1" },
      listing: listing("A", title, labels), title, catalog: scope, neighbors: [],
      files: [file(path, 7, [["resolution", "1080p"], ["probe-resolution", "1080p"]])],
    });
    const title = stem + " 1080p WEB-DL Director's Cut REPACK";
    const bundle = read(title, stem + ".mkv").bundles[0]!;
    expect(bundle.edition).toContainEqual(["cut", "director"]);
    expect(bundle.quality).toContainEqual(["source", "web"]);
    expect(bundle.quality).toContainEqual(["source-resolution", "web/1080p"]);
    expect(bundle.quality).toContainEqual(["proper", "yes"]);
    expect(bundle.quality).not.toContainEqual(["unlabeled-resolution", "1080p"]);
    expect(bundle.observed).toEqual([["resolution", "1080p"], ["probe-resolution", "1080p"]]);
    expect(bundle.cites).toContainEqual({ kind: "text", span: { text: { in: "release" }, start: 0, end: title.length } });
    const structured = read(stem, stem + ".mkv", [["source", "web"]]).bundles[0]!;
    expect(structured.quality).toContainEqual(["source", "web"]);
    expect(structured.observed).not.toContainEqual(["source", "web"]);
    expect(read(stem, stem + ".mkv", [["source", "unrecognized"]]).bundles).toEqual([]);
    expect(structured.cites).toContainEqual({ kind: "label", listing: "A", field: "source" });
    for (const conflict of ["Blu-Ray", "extended", "720p"]) {
      const rejected = read(title, stem + "." + conflict + ".mkv");
      expect(rejected.bundles).toEqual([]);
      expect(rejected.conflicts[0]).toMatchObject({ reason: "contradictory-labels", indices: [7] });
    }
  });
  test(format + " respects the saved tier order and cannot silently change cuts on upgrade", () => {
    const low = stem + " WEB 720p.mkv";
    const normal = stem + " 1080p";
    expect(replacement(format, low, normal)).toEqual(["upgrade"]);
    for (const resolution of [720, 1080] as const) {
      const named = stem + " WEB " + resolution + "p";
      const web = { source: "web", resolution } as const, unknown = { source: "unknown", resolution: 1080 } as const;
      for (const preferWeb of [true, false]) {
        const policy = { ...defaultVideoQualityPolicy, tiers: preferWeb ? [unknown, web] : [web, unknown] };
        expect(replacement(format, normal + ".mkv", named, [], policy)).toEqual(preferWeb ? ["upgrade"] : []);
        expect(replacement(format, named + ".mkv", normal, [], policy)).toEqual(preferWeb ? [] : ["upgrade"]);
      }
    }
    expect(replacement(format, normal + ".mkv", stem + " WEB 1080p")).toEqual(["upgrade"]);
    expect(replacement(format, stem + " WEB 1080p.mkv", normal)).toEqual([]);
    expect(replacement(format, low, normal + " Extended")).toEqual([]);
    expect(replacement(format, stem + " Extended 720p.mkv", normal)).toEqual([]);
    expect(replacement(format, stem + " Extended 720p.mkv", normal + " Extended")).toEqual(["upgrade"]);
  });
}

test("movie title tokens are not release evidence", () => {
  const scope = catalog("movie");
  scope.groups = [{ ...scope.groups[0], names: ["Madame Web"] }];
  const result = fixture("movie", scope).listings(listing("A", "Madame.Web.2024.1080p"));
  expect(result.results[0].prospects[0]!.quality).toEqual([["resolution", "1080p"], ["unlabeled-resolution", "1080p"]]);
});

test("only a single opaque video can inherit one unambiguous parent identity",()=>{
  const tv=fixture("tv");
  const scope=catalog("movie");
  scope.subjects[0].properties=[["year","2020"]];
  const movie=fixture("movie",scope);
  const hash="0123456789abcdef0123456789abcdef.mkv";
  for(const stage of ["declared","observed"] as const) {
    expect(tv.files(stage,file("Orchard.S01E02.1080p/"+hash)).bundles.map(b=>b.item)).toEqual(["item-b"]);
    for(const directory of ["Orchard.S01E01-E02","Orchard.S01","Another.S01E02","Orchard.S01E02.Sample"])
      expect(tv.files(stage,file(directory+"/"+hash)).bundles,directory).toHaveLength(0);
    expect(tv.files(stage,file("Orchard.S01E02/"+hash),file("Orchard.S01E02/video.mp4",1)).bundles).toHaveLength(0);
    expect(movie.files(stage,file("Orchard.2020/feature.mkv")).bundles).toHaveLength(1);
    for(const path of ["Orchard/feature.mkv","Orchard.2021/feature.mkv","Orchard.2020/Extras/video.mkv",
        "Orchard.2020/Another.2020.mkv","Orchard.2020.Collection/"+hash])
      expect(movie.files(stage,file(path)).bundles,path).toHaveLength(0);
  }
});

test("book folders keep tracks inside each part and protect conflicting names",()=>{
  const audio=fixture("audiobook"), text=fixture("ebook");
  const paths=["Part Two/02","Part One/01","Part One/02","Part Two/01"].map((n,i)=>file("Orchard/"+n+".mp3",i));
  for(const stage of ["declared","observed"] as const) {
    const r=audio.files(stage,paths[0],...paths.slice(1));
    expect(r.bundles.map(b=>b.coverage.kind==="parts" && b.coverage.parts.map(p=>
      [p.position,p.content.map(m=>m.index)]))).toEqual([[[1,[1,2]]],[[2,[3,0]]]]);
    expect(audio.files(stage,paths[0],paths[1],paths[2],file("Another/Part Two/01.mp3",3)).bundles).toHaveLength(0);
    expect(text.files(stage,file("Orchard/book.epub")).bundles).toHaveLength(1);
    expect(text.files(stage,file("Orchard/Another.epub")).bundles).toHaveLength(0);
    expect(text.files(stage,file("Orchard/book.epub"),file("Orchard/text.pdf",1)).bundles).toHaveLength(0);
  }
  const scope=catalog("audiobook");
  scope.subjects=[scope.subjects[0]];
  scope.groups[0].names=["White Company","WhiteCompany"];
  expect(fixture("audiobook",scope).files("declared",file("WhiteCompanyPart1.m4b")).bundles).toHaveLength(1);
});
