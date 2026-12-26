// Proposed decision boundary. A slice is a bounded relational projection, never a stored blob.
import type { BatchKey, Coverage, End, Field, FileKey, FileReading,
              Id, InputKey, Instant, Item, ListingReading, Member,
              ModelRevision, Profile, ReadingKey, ReleaseRef, Revision, Some, Terms } from "./evidence"

// Adapters retain the exact texts and hint bodies by immutable revision.
// The engine sees which inputs exist and which claims they support.
export type CatalogIndex = {
  work: Id, revision: Revision, fields: readonly Field[], items: readonly Item[]
  queries: readonly { id: Id, items: readonly Id[] }[]
}
export type BatchIndex = {
  key: BatchKey
  listings: Some<{ id: Id, source: ReleaseRef, bytes?: number }>
}
export type FileIndex = {
  key: FileKey, members: Some<{ index: number, bytes: number }>
}
// This describes the decision when a version was staged. Later discoveries
// change the known extent of a recording without rewriting the playable files.
export type Playable = Coverage<Some<VerifiedMember>> & (
  | { kind: "whole" }
  | { kind: "parts", end: Extract<End, { kind: "stated" }>, availability: "complete" }
  | { kind: "parts", end: Extract<End, { kind: "open" }>, availability: "best-effort" }
)
// Current evidence for one compatible recording, independent of any attempt.
// knownThrough is a lower bound, including any supported total. The end may stay open.
export type SequenceExtent = {
  id: Id, revision: Revision, item: Id, group: Id
  knownThrough: number, end: End, evidence: Some<Id>
}
export type Demand = {
  id: Id, actor: Id, source: Id, generation: number, item: Id
  purpose: "library" | "test", state: "wanted" | "withdrawn" | "evicted"
  pin?: { kind: "release" | "edition", id: Id }
}
export type Policy = {
  revision: Revision
  profiles: readonly { item: Id, profile: Profile }[]
  // The audiobook default is "gap-free". Other formats require a supported end.
  sequenceRules: readonly { format: Id, playback: "gap-free" | "require-end" }[]
  assistance: { mode: "off" } | { mode: "batch" | "unresolved", model: ModelRevision, limit: number }
  maxAttempts: number
  maxInspections: number
  maxPlans: number
  maxBatch: number
  maxWaitMs: number
  retryIntervalMs?: number // search for a known gap independently of transfer polling
}
export type Search = {
  endpoint: Id, query: Id, items: Some<Id>
  status: "due" | "waiting" | "empty" | "answered" | "unavailable" | "disallowed"
  retryAt?: Instant
}
// This projection can exist before the first acquisition. It contains
// only items with live demand that the reading may describe. The acquisition
// step checks demand, exact versions, ownership and capacity again before I/O.
export type FeedState = {
  catalog: CatalogIndex
  policy: Policy
  items: readonly {
    item: Id
    active: Version | null | "unverified"
    owners: readonly { job: number, delivered: boolean, busy: boolean, pendingAfterDelivery: number }[]
  }[]
}
export type FeedInput = {
  id: Id, at: Instant, event: { kind: "consider", reading: ListingReading }
}
export type FeedChange = { item: Id } & (
  | { kind: "open", reason: "initial" | "upgrade" }
  | { kind: "deliver", job: number, reason: "initial" | "upgrade" }
  | { kind: "ignore" | "remember" | "retry", reason: "stale" | "ineligible" | "not-better"
      | "unverified" | "unresolved" | "busy" | "duplicate" | "capacity" }
)
export type FeedDecision = { changes: readonly FeedChange[] }

export type Acquisition = {
  id: Id, revision: Revision, items: Some<Id>
  remaining: { inspections: number, alternatives: number, assistance: number }
} & (
  | { phase: "open" | "waiting" | "exhausted" | "withdrawn", remainingItems?: never }
  // The sealed version covers the active subset. A successor can reserve
  // these independent items after the current acquisition releases its grant.
  | { phase: "satisfied", remainingItems?: readonly Id[] }
) & (
  | { reason: "obtain" | "upgrade" | "repair" }
  | { reason: "extend", items: readonly [Id], baseVersion: Id, extent: Id, missing: Some<number> }
)
export type Candidate =
  | { kind: "prospect", key: ReadingKey<BatchKey>, listing: Id, prospect?: Id }
  | { kind: "bundle", key: ReadingKey<FileKey>, bundle: Id }
export type Attempt = {
  id: Id, acquisition: Id, item: Id, release: Id, candidate: Candidate
  phase: "selected" | "inspecting" | "adding" | "unknown" | "receiving" | "checked" | "rejected"
  transfer?: Id, reason?: Reason
}
export type Placement = {
  client: Id, target: Id, device: Id, root: Id // exact root is resolved by the host
}
export type Binding = { index: number, file: Id, revision: Revision }
export type Transfer = {
  id: Id, release: Id, placement: Placement, authority: "managed" | "external" | "unknown"
  bindings: readonly Binding[]
  protection: "isolated-writes" | "read-only" | "unverified"
  state: "receiving" | "checking" | "moving" | "seeding" | "stopped" | "absent" | "error"
  members: readonly { index: number, complete: boolean, lastProgress?: Instant }[]
  obligation: "met" | "open" | "unknown"
  seededSeconds: number
}
export type File = { id: Id, revision: Revision, device: Id, pathRef: Id, bytes: number }
export type ObservedKey = FileKey & { stage: "observed" }
export type Inspection = {
  id: Id, input: ObservedKey, expected?: FileKey, transfer?: Id
  bindings: Some<Binding>, checkedAt: Instant
}
export type VerifiedMember = Binding & Member & {
  inspection: Id, reading: ReadingKey<ObservedKey>, bundle: Id
}
export type Version = {
  id: Id, item: Id, edition: Terms, quality: Terms
  content: Playable
  status: "private" | "active" | "superseded" | "lost" | "retired"
}
export type Publication = {
  id: Id, destination: Id, version: Id, bindings: Some<Binding>
  result: { kind: "pending" | "failed" | "missing" } | { kind: "ready", proof: Id, at: Instant }
}
export type Defect = {
  id: Id, item: Id, version: Id, position?: number, file?: Id
  problem: "wrong-content" | "missing-part" | "unplayable" | "wrong-language" | "other"
  evidence: { kind: "report", actor: Id, demand: Id, generation: number }
          | { kind: "check", inspection: Id }
}
export type Notice = {
  actor: Id, item: Id, generation: number, version: Id
  state: "eligible" | "queued" | "cancelled" | "delivered"
}
export type Guard = {
  scope: "catalog" | "batch" | "demand" | "policy" | "acquisition" | "attempt" | "item"
       | "extent" | "owners" | "device" | "file" | "transfer" | "publication" | "intent" | "lease"
  id: Id, revision: Revision
}
export type Resource = {
  device: Id, availableBytes?: number, reservedBytes: number, online: boolean
}
export type Ownership = {
  file: Id, versions: readonly Id[], transfers: readonly Id[], writers: readonly Id[]
  unresolved: boolean, protectedUntil?: Instant
}
export type Admission = {
  release: Id, revision: Revision, placement: Placement
  approval: "granted" | "required" | "denied", reserveBytes?: number
}

// Each intent requests one action. Dispatchers return observations and never pick a fallback.
export type Action =
  | { kind: "search", endpoint: Id, query: Id, items: Some<Id> }
  | { kind: "read-listings", key: BatchKey, reply?: Revision }
  | { kind: "read-files", key: FileKey, reply?: Revision }
  | { kind: "assist", key: InputKey, model: ModelRevision }
  | { kind: "get-file-list", release: Id, revision: Revision }
  | { kind: "add", release: Id, expected: FileKey, placement: Placement,
      access: { kind: "isolated-writes" } | { kind: "read-only", existing: Some<Binding> } }
  | { kind: "reconcile", original: Id, placement: Placement }
  | { kind: "observe-transfer" | "stop-transfer" | "remove-registration", transfer: Id }
  | { kind: "inspect", release: Id, expected?: FileKey, transfer?: Id }
  | { kind: "publish" | "check-publication" | "hide", version: Id, destination: Id, bindings: Some<Binding> }
  | { kind: "notify", notice: Notice }
  | { kind: "measure", device: Id }
  | { kind: "unlink", file: File }
export type Intent = { id: Id, guards: Some<Guard>, action: Action }
export type Receipt = {
  intent: Id, at: Instant
  result:
    | { kind: "discovery", search: Search, batches: readonly BatchIndex[] }
    | { kind: "hints", input: InputKey, model: ModelRevision, reply: Revision }
    | { kind: "listings-read", value: ListingReading }
    | { kind: "files-read", value: FileReading }
    | { kind: "file-list", input: FileIndex }
    | { kind: "transfer", value: Transfer }
    | { kind: "inspected", input: FileIndex & { key: ObservedKey }, inspection: Inspection, files: Some<File> }
    | { kind: "publication", value: Publication }
    | { kind: "delivered", notice: Notice }
    | { kind: "measured", resource: Resource }
    | { kind: "unlinked", file: File }
    | { kind: "unknown" | "transient" | "refused" | "invalid", reason: Reason, retryAt?: Instant }
}
export type Wake = {
  id: Id, at: Instant, subject: Id
  why: "air-date" | "retry" | "assist-deadline" | "reconcile" | "transfer-poll"
     | "no-progress" | "publication-poll" | "seed-commitment" | "retention"
}
export type Event =
  | { kind: "requested" | "withdrawn", demand: Demand }
  | { kind: "catalog", catalog: CatalogIndex }
  | { kind: "policy", policy: Policy }
  | { kind: "batch", input: BatchIndex }
  | { kind: "files", input: FileIndex }
  | { kind: "admission", admission: Admission }
  | { kind: "capacity", resource: Resource }
  | { kind: "transfer-changed", transfer: Transfer }
  | { kind: "defect", defect: Defect }
  | { kind: "receipt", receipt: Receipt }
  | { kind: "due", wake: Wake }
export type Reason =
  | "awaiting-evidence" | "ambiguous" | "conflict" | "excluded" | "gap" | "open-end"
  | "best-effort" | "new-parts" | "complete-cover" | "preferred" | "reuse" | "pin" | "capacity" | "unapproved"
  | "stale" | "unavailable" | "uncertain-effect" | "deadline" | "no-progress"
  | "unverified" | "not-better" | "defect" | "protected" | "exhausted" | "cancelled"

export interface Slice {
  guards: Some<Guard>
  catalog: CatalogIndex
  policy: Policy
  demands: readonly Demand[]
  searches: readonly Search[]
  batches: readonly BatchIndex[]
  fileLists: readonly FileIndex[]
  readings: readonly (ListingReading | FileReading)[]
  extents: readonly SequenceExtent[]
  acquisitions: readonly Acquisition[]
  attempts: readonly Attempt[]
  admissions: readonly Admission[]
  transfers: readonly Transfer[]
  files: readonly File[]
  inspections: readonly Inspection[]
  versions: readonly Version[]
  publications: readonly Publication[]
  defects: readonly Defect[]
  notices: readonly Notice[]
  ownership: readonly Ownership[]
  devices: readonly Resource[]
  intents: readonly Intent[]
  receipts: readonly Receipt[]
  wakes: readonly Wake[]
}
export type Change =
  | { kind: "set-demand", demand: Demand }
  | { kind: "set-catalog", catalog: CatalogIndex }
  | { kind: "set-policy", policy: Policy }
  | { kind: "set-search", search: Search }
  | { kind: "save-batch", input: BatchIndex }
  | { kind: "save-files", input: FileIndex }
  | { kind: "set-admission", admission: Admission }
  | { kind: "set-capacity", resource: Resource }
  | { kind: "save-reading", reading: ListingReading | FileReading }
  | { kind: "set-extent", extent: SequenceExtent }
  | { kind: "set-acquisition", acquisition: Acquisition }
  | { kind: "set-attempt", attempt: Attempt }
  | { kind: "record-transfer", transfer: Transfer }
  | { kind: "record-inspection", inspection: Inspection, files: Some<File> }
  | { kind: "record-publication", publication: Publication }
  | { kind: "stage-version", version: Version & { status: "private" } }
  | { kind: "activate", item: Id, version: Id, previous: Id | null, proofs: Some<Id> }
  | { kind: "mark-lost" | "retire", version: Id }
  | { kind: "record-defect", defect: Defect }
  | { kind: "set-notice", notice: Notice }
  | { kind: "record-receipt", receipt: Receipt }
  | { kind: "cancel-intent", id: Id }
  | { kind: "cancel-wake", id: Id }
export interface Decision {
  guards: Some<Guard>
  changes: readonly Change[]
  effects: readonly Intent[]
  wakes: readonly Wake[]
  reasons: readonly { subject: Id, reason: Reason, evidence: readonly Id[] }[]
}

// A separate, authorized read model. Never a step input.
export interface LiveProgress {
  transfer: Id
  sampledAt: Instant
  bytesDone?: number
  bytesTotal?: number
  bytesPerSecond?: number
  etaSeconds?: number
}
