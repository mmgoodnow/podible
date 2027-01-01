// Shared values only. All arrays are ordered unless marked as sets.
export type Id = string
export type Revision = string
export type Instant = string  // UTC
export type Some<T> = readonly [T, ...T[]]
export type Term = readonly [field: string, value: string]
export type Terms = readonly Term[]
export type Item = {
  id: Id
  format: Id
  identity: Terms               // separate requested copies have separate IDs
  eligibleAt?: Instant
  unknownEligibility?: true // a required release date is still unknown
}
export type Profile = {
  tiers: readonly Terms[]       // best first, each tier is a conjunction
  prefer: Terms               // ordered flags, strongest first within each tier
  exclude: Terms
  require?: readonly Terms[]  // at least one matching alternative in every group
}
export type Field = {
  key: string
  values: "name" | Some<Some<string>> // canonical name followed by synonyms
  evidence: "label" | "observed" | "either"
  use: Some<"identity" | "quality" | "join" | "context">
}

// Searchable names and local numbering belong to a scope. Multiple tables may
// disagree on the same label. A table row references stable catalog subjects.
export type Source = { provider: Id, revision: Revision }
export type TitleGroup = {
  id: Id
  source: Source
  names: Some<string>
  // Shared with another plausible catalog work. A match alone is insufficient.
  ambiguousNames?: readonly string[]
  scope: "work" | "run" | "edition"
  subjects: Some<Id>
  properties: Terms
}
export type NumberTable = {
  id: Id
  source: Source
  group: Id
  scheme: Id // The reader interprets the numbering scheme. A change invalidates prior evidence.
  rows: readonly { label: string, subject: Id }[] // sparse, preserve exceptions and decimals
}
// Complete catalog membership, independent of the requested subset or a release's claims.
export type ItemSet = { id: Id, items: Some<Id> }
export type Catalog = {
  work: Id
  revision: Revision
  groups: Some<TitleGroup>
  numbers: readonly NumberTable[]
  subjects: Some<{ id: Id, titles: readonly string[], properties: Terms }>
  items: readonly (Item & { subject: Id })[]
  itemSets?: readonly ItemSet[]
  searches: readonly { id: Id, group: Id, subjects: readonly Id[], text: string }[]
}

export type Discovery =
  | { via: "search", endpoint: Id, query: Id, text: string }
  | { via: "feed", endpoint: Id, entry: Id, transport: "push" | "rss", firstSeenAt: Instant, announcedAt?: Instant }
  | { via: "local" | "rescan" | "manual", source: Id }
export type Listing = {
  id: Id                       // stable source + source release ID, never a URL
  revision: Revision
  title: string
  bytes?: number
  labels: Terms
  foundBy: Some<Discovery>
}
export type ReleaseRef = { source: Id, externalId: Id, revision: Revision }
export type Basis = {
  work: Id
  format: Id
  catalog: Revision
  schema: Revision
  reader: Revision
}
export type BatchKey = Basis & { kind: "listings", batch: Id, revision: Revision }
export type FileKey = Basis & {
  kind: "files"
  release: Id                  // a source offer or an independently discovered local holding
  revision: Revision           // file list, probes and any supplied listing context
  stage: "declared" | "observed"
}
export type InputKey = BatchKey | FileKey
export type FileEntry = {
  index: number                // stable within this file list
  path: string
  bytes: number
  tracks: readonly { kind: "audio" | "subtitle" | "video", language?: string, codec?: string }[]
  properties: Terms
}
export type ListingInput = { key: BatchKey, catalog: Catalog, listings: Some<Listing> }
export type FileInput = {
  key: FileKey
  catalog: Catalog
  title: string
  listing?: Listing
  neighbors: readonly Listing[] // optional context from the same batch, never another file list
  files: Some<FileEntry>
}

// A citation refers to supplied input. Offsets are half-open UTF-16 code units.
export type TextRef =
  | { in: "listing", id: Id }
  | { in: "release" }
  | { in: "path", index: number }
export type Span = { text: TextRef, start: number, end: number }
export type Citation =
  | { kind: "text", span: Span }
  | { kind: "label", listing: Id, field: string }
  | { kind: "query", listing: Id, query: Id }
  | { kind: "row", table: Id, label: string }
  | { kind: "probe", index: number, field: string }
  | { kind: "hint", id: Id }
export type Hint =
  // An omitted role means a spelling. Other roles are identifiers owned by
  // the reader, just like a property key. The engine only relays them.
  | { kind: "alias", words: Some<Span>, group: Id, role?: Id }
  | { kind: "number", digits: Span, table: Id, label: string }
  | { kind: "part", position: Span, total?: Span }
  | { kind: "same-edition", left: Span, right: Span }
  | { kind: "property", words: Some<Span>, term: Term }
export type Alias = Extract<Hint, {kind:"alias"}>
export type ModelRevision = { model: Id, prompt: Revision, schema: Revision }
export type Hints<K extends InputKey> = {
  input: K
  model: ModelRevision
  reply: Revision
  proposals: readonly { id: Id, hint: Hint }[]
}
export type ReadingKey<K extends InputKey> = {
  input: K
  assistance: { kind: "off" } | { kind: "used", model: ModelRevision, reply: Revision }
}

// One alternative supplies one item. A pack can supply many items, and one
// ordered contribution can supply many positions. An open end is explicit.
export type End =
  | { kind: "open" }
  | { kind: "stated", total: number, basis: "count" | "final-marker" | "catalog", cites: Some<Citation> }
export type Coverage<T> =
  | { kind: "whole", content: T }
  | { kind: "parts", group: Id, groupFacts?: Terms, end: End, parts: Some<{ position: number, content: T }> }
// One printed label can have several valid readings, even when only one
// corresponding subject has a requested item. Preserve the other readings too.
export type LabelEvidence = {
  printed: Span
  possibilities: readonly { table: Id, label: string, subject: Id }[]
}
export type Identification = {
  labels: Some<LabelEvidence>    // independent labels describing the same subject
  matches: readonly Id[]         // intersection, before filtering by demand
}
export type Description = {
  id: Id                       // scoped to the reading
  item: Id
  edition: Terms
  quality: Terms
  observed: Terms              // subset backed by probes, empty on title-only readings
  identification?: Identification
  cites: Some<Citation>
}
export type Prospect = Description & { coverage: Coverage<"advertised"> | { kind: "unknown" } }
export type Member = { index: number, role: "primary" | "companion" }
export type Bundle = Description & { coverage: Coverage<Some<Member>> }
export type Issue =
  | "unknown-title" | "ambiguous-number" | "contradictory-labels"
  | "extra-or-archive" | "wrong-identity" | "different-edition"
  | "missing-evidence" | "inconsistent-parts" | "unsafe-member"
export type Finding = {
  reason: Issue, cites: Some<Citation>, identification?: Identification
}
export type Unresolved<T> = Finding & { alternatives: readonly T[] }
// A reason to inspect an otherwise opaque listing. It supplies zero positions.
export type Lead = {
  item: Id
  basis: "related-title" | "collection" | "scoped-query"
  cites: Some<Citation>
}
export type ListingReading = {
  key: ReadingKey<BatchKey>
  results: Some<{
    listing: Id
    review?: { alias: Alias, item: Id }
    prospects: readonly Prospect[]
    leads: readonly Lead[]
    unresolved: readonly Unresolved<Prospect>[]
    conflicts: readonly (Finding & { item?: Id })[]
  }>
}
export type FileReading<K extends FileKey = FileKey> = {
  key: ReadingKey<K>
  // A single, evidence-bound question. It supplies no coverage.
  alias?: Alias
  bundles: readonly Bundle[]
  unresolved: readonly Unresolved<Bundle>[]
  conflicts: readonly (Finding & { item?: Id, indices: Some<number> })[]
}
