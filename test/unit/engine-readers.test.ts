import { expect, test } from "bun:test";
import type { Basis, Catalog, FileEntry, FileInput, Listing, ListingInput, Terms } from "../../packages/engine/values/evidence";
import { registrationFor, registrations } from "../../src/worker/lifecycle/readers";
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
  expect(r.conflicts[0]?.indices).toEqual([2]);
  expect(r.unresolved[0]?.reason).toBe("missing-evidence");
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
    expect(forward.results.map(r => r.prospects[0]?.quality)).toEqual([[[label, quality1]], [[label, quality2]]]);
    for (const stage of ["declared", "observed"] as const) {
      const reading = format === "tv" ? files(stage, file("Orchard.S01E01.1080p.mkv", 7),
        file("Orchard.S01E02.1080p.mkv", 3))
        : files(stage, file("Orchard." + quality1 + (format === "movie" ? ".mkv" : ""), 7));
      expect(reading.bundles.map(b => b.item)).toEqual(ids);
      expect(reading.bundles.map(b => b.quality)).toEqual(ids.map(() => [[label, quality1]]));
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
