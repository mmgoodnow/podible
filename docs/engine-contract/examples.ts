// Review examples only. Data literals, no runner, no imports of application code.
import type { Catalog, Identification, ListingInput, ListingReading, FileInput, FileReading,
              BatchKey, Hints, Span } from "./evidence"
import type { Acquisition, Decision, ObservedKey, SequenceExtent, Version } from "./engine"

// 1. Both releases stay visible. The second title alone says very little.
const catalog = {
  work: "salt-road", revision: "c1",
  groups: [
    { id: "ga", scope: "edition", source: { provider: "catalog", revision: "c1" },
      names: ["Salt Road", "GraphicAudio"], subjects: ["book"],
      properties: [["author", "Nora Keene"], ["performance", "dramatized"]] }
  ],
  numbers: [],
  subjects: [{ id: "book", titles: ["Salt Road"], properties: [["author", "Nora Keene"]] }],
  items: [{ id: "audio-ga", format: "audio", subject: "book", identity: [["performance", "dramatized"]] }],
  searches: [{ id: "q1", group: "ga", subjects: ["book"], text: "Salt Road GraphicAudio" }]
} as const satisfies Catalog

const batch = {
  kind: "listings", batch: "salt-audio", revision: "b7", catalog: "c1",
  work: "salt-road", format: "audio", schema: "2", reader: "books-2"
} as const satisfies BatchKey

const origin = { via: "search", endpoint: "A", query: "q1", text: "Salt Road GraphicAudio" } as const
export const searchPage = {
  key: batch, catalog,
  listings: [
    { id: "A/41", revision: "r1", title: "GraphicAudio - Nora Keene - Salt Road 1 of 2", labels: [], foundBy: [origin] },
    { id: "A/42", revision: "r1", title: "SR II [NK][GA]", labels: [], foundBy: [origin] }
  ]
} as const satisfies ListingInput

const first = { text: { in: "listing", id: "A/41" }, start: 0, end: 44 } as const satisfies Span
const second = { text: { in: "listing", id: "A/42" }, start: 0, end: 14 } as const satisfies Span
const model = { model: "example", prompt: "1", schema: "1" } as const
export const bookHints = {
  input: batch, model, reply: "h7",
  proposals: [
    { id: "h1", hint: { kind: "same-edition", left: first, right: second } },
    { id: "h2", hint: { kind: "part", position: { ...second, start: 3, end: 5 } } }
  ]
} as const satisfies Hints<BatchKey>

const description = {
  item: "audio-ga", edition: [["performance", "dramatized"]], quality: [], observed: []
} as const
export const interpreted = {
  key: { input: batch, assistance: { kind: "used", model, reply: "h7" } },
  results: [
    { listing: "A/41", leads: [], unresolved: [], conflicts: [], prospects: [{
      ...description, id: "p1", cites: [{ kind: "text", span: first }],
      coverage: { kind: "parts", group: "salt-ga-run",
        end: { kind: "stated", total: 2, basis: "count",
          cites: [{ kind: "text", span: { ...first, start: 38 } }] },
        parts: [{ position: 1, content: "advertised" }] }
    }] },
    { listing: "A/42", leads: [], unresolved: [], conflicts: [], prospects: [{
      ...description, id: "p2",
      cites: [{ kind: "text", span: second }, { kind: "text", span: first },
              { kind: "hint", id: "h1" }, { kind: "hint", id: "h2" }],
      coverage: { kind: "parts", group: "salt-ga-run", end: { kind: "open" },
        parts: [{ position: 2, content: "advertised" }] }
    }] }
  ]
} as const satisfies ListingReading

// After saving both listings' alternatives, inspect the abbreviated release first.
// The acquisition, current demand, admission and budget are already persisted.
const guards = [
  { scope: "acquisition", id: "acq", revision: "3" },
  { scope: "demand", id: "d", revision: "1" },
  { scope: "policy", id: "library", revision: "2" },
  { scope: "catalog", id: "salt-road", revision: "c1" },
  { scope: "batch", id: "salt-audio", revision: "b7" }
] as const
export const inspectSecond = {
  guards,
  changes: [{
    kind: "set-attempt", attempt: {
      id: "try42", acquisition: "acq", item: "audio-ga", release: "A/42", phase: "inspecting",
      candidate: { kind: "prospect", key: interpreted.key, listing: "A/42", prospect: "p2" }
    }
  }, {
    kind: "set-acquisition", acquisition: { id: "acq", items: ["audio-ga"], revision: "4",
      reason: "obtain", phase: "open", remaining: { inspections: 2, alternatives: 1, assistance: 0 } }
  }],
  effects: [{ id: "file-list-acq-42-r1", guards: [{ scope: "acquisition", id: "acq", revision: "4" },
    guards[1], guards[2], guards[3], guards[4]],
    action: { kind: "get-file-list", release: "A/42", revision: "r1" } }],
  wakes: [],
  reasons: [{ subject: "acq", reason: "complete-cover", evidence: ["p1", "p2"] }]
} as const satisfies Decision

// 2. An episode is identified by the catalog subject. These IDs are illustrative.
// Both conventions are preserved even though the request is for episode 13.
const source = { provider: "public-map", revision: "map-5" } as const
const key = {
  kind: "files", stage: "observed", release: "local/7", revision: "f5",
  work: "spy", format: "tv", catalog: "c5", schema: "2", reader: "tv-2"
} as const satisfies ObservedKey
export const localFile = {
  key, title: "SPY x FAMILY", neighbors: [],
  catalog: {
    work: "spy", revision: "c5",
    groups: [
      { id: "series", source, scope: "work", names: ["SPY x FAMILY"], subjects: ["ep1", "ep13"], properties: [] },
      { id: "part2", source, scope: "run", names: ["SPY x FAMILY Part 2"], subjects: ["ep13"], properties: [] }
    ],
    numbers: [
      { id: "all", source, group: "series", scheme: "series", rows: [{ label: "01", subject: "ep1" }] },
      { id: "run2", source, group: "part2", scheme: "local", rows: [{ label: "01", subject: "ep13" }] },
      { id: "aired", source, group: "series", scheme: "aired", rows: [
        { label: "S01E01", subject: "ep1" }, { label: "S01E13", subject: "ep13" }
      ] }
    ],
    subjects: [{ id: "ep1", titles: [], properties: [] }, { id: "ep13", titles: [], properties: [] }],
    items: [{ id: "i13", subject: "ep13", format: "tv", identity: [] }],
    searches: [{ id: "q13", group: "part2", subjects: ["ep13"], text: "SPY x FAMILY Part 2 01" }]
  },
  files: [{ index: 0, path: "SPY x FAMILY Part 2 - 01.mkv", bytes: 100000000,
    tracks: [{ kind: "audio", language: "ja" }], properties: [] }]
} as const satisfies FileInput
const words = { text: { in: "path", index: 0 }, start: 0, end: 19 } as const
export const mapped = {
  key: { input: key, assistance: { kind: "off" } }, unresolved: [], conflicts: [],
  bundles: [{
    id: "b13", item: "i13", edition: [["spoken", "ja"]], quality: [], observed: [["spoken", "ja"]],
    identification: {
      labels: [{ printed: { ...words, start: 22, end: 24 },
        possibilities: [{ table: "run2", label: "01", subject: "ep13" }] }],
      matches: ["ep13"]
    },
    cites: [{ kind: "text", span: words }, { kind: "text", span: { ...words, start: 22, end: 24 } },
            { kind: "row", table: "run2", label: "01" }, { kind: "probe", index: 0, field: "spoken" }],
    coverage: { kind: "whole", content: [{ index: 0, role: "primary" }] }
  }]
} as const satisfies FileReading<ObservedKey>

// The inspection and binding are additional facts. A file reading alone cannot activate this.
export const staged = {
  id: "v13", item: "i13", status: "private", edition: [["spoken", "ja"]], quality: [],
  content: { kind: "whole", content: [{
    index: 0, role: "primary", file: "file-7", revision: "disk-1", inspection: "check-7", reading: mapped.key, bundle: "b13"
  }] }
} as const satisfies Version

// 3. Compare "51" alone with "S03E01 - 51". Each label carries all of its
// plausible table rows. Only the second example narrows them to one subject.
const absolute = [
  { table: "skyhook-series", label: "51", subject: "season2-24" },
  { table: "xem-series", label: "51", subject: "season3-01" }
] as const
const text = { in: "path", index: 0 } as const
export const bareNumber = {
  labels: [{ printed: { text, start: 0, end: 2 }, possibilities: absolute }],
  matches: ["season2-24", "season3-01"]
} as const satisfies Identification
export const pairedLabels = {
  labels: [
    { printed: { text, start: 0, end: 6 },
      possibilities: [{ table: "aired", label: "S03E01", subject: "season3-01" }] },
    { printed: { text, start: 9, end: 11 }, possibilities: absolute }
  ],
  matches: ["season3-01"]
} as const satisfies Identification

// 4. A recording with no advertised total. The verified member references
// point into one inspected source for 1–3 and a separate source for 4.
const initialReading = {
  input: { kind: "files", stage: "observed", work: "orchard", format: "audio",
    catalog: "c2", schema: "2", reader: "books-2", release: "B/77", revision: "disk-a" },
  assistance: { kind: "off" }
} as const
const firstMember = {
  index: 0, role: "primary", file: "o1", revision: "1",
  inspection: "check-a", reading: initialReading, bundle: "orchard-a"
} as const
export const firstThree = {
  id: "v3", item: "orchard-audio", status: "active",
  edition: [["performance", "dramatized"]], quality: [["container", "m4b"]],
  content: { kind: "parts", group: "orchard-run", end: { kind: "open" },
    availability: "best-effort", parts: [
      { position: 1, content: [firstMember] },
      { position: 2, content: [{ ...firstMember, index: 1, file: "o2" }] },
      { position: 3, content: [{ ...firstMember, index: 2, file: "o3" }] }
    ] }
} as const satisfies Version
export const extentBefore = {
  id: "orchard-extent", revision: "1", item: firstThree.item, group: firstThree.content.group,
  knownThrough: 3, end: { kind: "open" }, evidence: ["orchard-a"]
} as const satisfies SequenceExtent

// A credible part 4 is new evidence, even if the first acquisition is satisfied.
// The acquisition reuses existing data and still goes through ordinary admission.
export const extentAfter = {
  ...extentBefore, revision: "2", knownThrough: 4, evidence: ["orchard-a", "part-four-reading"]
} as const satisfies SequenceExtent
export const extend = {
  id: "get-rest", revision: "1", items: [firstThree.item], reason: "extend",
  baseVersion: firstThree.id, extent: extentAfter.id, missing: [4],
  phase: "open", remaining: { inspections: 2, alternatives: 1, assistance: 0 }
} as const satisfies Acquisition

// After part 4 passes inspection, stage a new version and prove all four
// bindings at the destination. Only then may activation replace v3.
export const firstFour = {
  ...firstThree, id: "v4", status: "private",
  content: { ...firstThree.content, parts: [
    ...firstThree.content.parts,
    { position: 4, content: [{
      index: 0, role: "primary", file: "o4", revision: "1", inspection: "check-b",
      reading: { ...initialReading, input: { ...initialReading.input, release: "C/91", revision: "disk-b" } },
      bundle: "orchard-b"
    }] }
  ] }
} as const satisfies Version
