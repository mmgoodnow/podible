// Proposed decision boundary. A slice is a bounded relational projection, never a stored blob.
import type { Alias, Hints, BatchKey, Coverage, End, Field, FileKey, FileReading,
              Id, InputKey, Instant, Item, ItemSet, ListingReading, Member,
              ModelRevision, Profile, ReadingKey, ReleaseRef, Revision, Some, Terms } from "./evidence"

// Adapters retain the exact texts and hint bodies by immutable revision.
// The engine sees which inputs exist and which claims they support.
export type CatalogIndex = {
  work: Id, revision: Revision, fields: readonly Field[], items: readonly (Item & {subject?: Id})[]
  itemSets?: readonly ItemSet[]
  queries: readonly { id: Id, items: readonly Id[] }[]
}
export type BatchIndex = {
  key: BatchKey
  hints?: Hints<BatchKey>
  listings: Some<{ id: Id, source: ReleaseRef, bytes?: number }>
}
export type FileIndex = {
  key: FileKey, hints?: Hints<FileKey>, members: Some<{ index: number, bytes: number }>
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
  pin?: { kind: "release" | "edition" | "hold", id: Id, revision?: Revision }
    | { kind: "ordered", id: Id, releases: Some<Id> }
}
// An explicit import authorizes one immutable selection, independently
// of who currently wants or may be notified about its publication.
export type ImportGrant = {
  owner: Id, item: Id, selection: Revision, releases: Some<Id>
}
export type Policy = {
  revision: Revision
  profiles: readonly { item: Id, profile: Profile }[]
  // The audiobook default is "gap-free". Other formats require a supported end.
  sequenceRules: readonly { format: Id, playback: "gap-free" | "require-end" }[]
  assistance: { mode: "off" } | { mode: "batch" | "unresolved", model: ModelRevision, limit: number }
  maxAttempts: number
  maxRejected?: number // failed alternatives, independent of successful contributions
  maximumBytes?: number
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
// A source page can arrive before there is a known work or request.
export type Page = { id: Id, revision: Revision, listings: BatchIndex["listings"] }
export type Claim = {
  item: Id
  active?: "unverified"
  owners: readonly { owner: Id, delivered: boolean, busy: boolean, pendingAfterDelivery: number }[]
}
export type Assignment = {
  item: Id, owner?: Id, reason: "initial" | "upgrade" | "recovery", key: BatchKey
}
export type PublicationCoverage = {
  missing: readonly Id[]
  members: readonly {
    item: Id, version: Id | null, files: readonly Id[], wanted: boolean, eligible: boolean
  }[]
}
export type Recovery = {
  kind: "recover-items", target: Id, revision: Revision
  missing: readonly Id[], items: readonly Id[], selections: readonly { item: Id, version: Id }[]
}
export type ViewObservation = {
  coverage?: PublicationCoverage
  target: Id, revision: Revision, mount: "verified" | "unavailable"
  content: "present" | "missing" | "unknown" | "not-selected"
  view: "present" | "missing" | "conflict" | "unknown" | "not-selected"
  wanted: boolean, blocked: boolean
}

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
  returning?: true
  completedAt?: Instant
  identity?: Id
  registration?: Id
  progress?: { lastBytes: number, startedAt: number, progressedAt: number, now: number, offline: boolean }
  seal?: boolean
  missingLayout?: Revision
  prefilled?: boolean
  id: Id, release: Id, placement: Placement, authority: "managed" | "external" | "unknown"
  bindings: readonly Binding[]
  protection: "isolated-writes" | "read-only" | "unverified"
  state: "receiving" | "checking" | "moving" | "seeding" | "stopped" | "absent" | "error"
  members: readonly { index: number, complete: boolean, lastProgress?: Instant, path?:string }[]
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
  held?: true
  reusedFrom?: { item: Id, publication: Id, revision: Revision }
  status: "private" | "active" | "superseded" | "lost" | "retired"
}
// A committed reading under a different request. The input revision
// binds that request's publication, source identities and current audience.
export type LocalVersion = {
  subject: Id, publication: Id, revision: Revision, version: Version, blocked: boolean,
  extents?: readonly SequenceExtent[]
  files: readonly File[], inspections: readonly Inspection[]
}
export type Publication = {
  id: Id, destination: Id, version: Id, bindings: Some<Binding>
  result: { kind: "pending" | "failed" | "missing" } | { kind: "ready", proof: Id, at: Instant }
}
export type Defect = {
  id: Id, item: Id, version: Id, position?: number, file?: Id
  source?: { release: Id, identity: Id }
  problem: "withdrawn-release" | "wrong-content" | "missing-part" | "unplayable" | "wrong-language" | "other"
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
// A bounded dependency closure. An edge says its source needs its target
// now. Provenance and completed operations do not keep their inputs alive.
export type ResourceRef = {
  kind: "acquisition" | "item" | "version" | "publication" | "transfer" | "file" | "location"
  id: Id
}
export type OwnershipGraph = {
  revision: Revision
  complete: boolean
  nodes: readonly (ResourceRef & { managed?: boolean
    location?: { role:"object"|"projection", presence:"present"|"missing"|"unknown", revision:Revision }
  })[]
  edges: readonly { from: ResourceRef, to: ResourceRef }[]
  roots: readonly {
    resource: ResourceRef
    reason: "demand" | "retained" | "writer" | "publication" | "playback" | "seeding" |
      "grace" | "unresolved" | "foreign" | "independent"
    until?: Instant
  }[]
}
export type Sweep = {
  kind: "sweep" | "preview-sweep"
  revision: Revision
  resources: readonly ResourceRef[]
}
export type Ownership = {
  file: Id, versions: readonly Id[], transfers: readonly Id[], writers: readonly Id[]
  unresolved: boolean, protectedUntil?: Instant
}
export type Admission = {
  release: Id, revision: Revision, placement: Placement, identity?: Id
  approval: "granted" | "required" | "denied", reserveBytes?: number
}

// A saved prospect is a reason to inspect a release, never authority to add it.
export type ReuseCandidate = {
  release: Id, revision: Revision, key: BatchKey, items: Some<Id>, versions: Some<Id>, origins: Some<Id>
}
export type ReuseFile = {
  file: Id, revision: Revision, bytes: number, name: Id, items: readonly Id[], blocked?: boolean
}
export type ReusePolicy = { minReuseRatio: number, maxExtraDownloadBytes: number }
export type ReuseRequest = {
  release: Id, revision: Revision, identity?: Id, items: readonly Id[], sources: readonly ReuseFile[]
  placement: Placement, blocked: boolean, registered: boolean, wanted: boolean
  bytes?: number, origin?: "saved" | "rss" | "backfill" | "manual", inspected?: number
  policy: ReusePolicy & { isolatedWrites?: boolean, maxInspections?: number }
}
export type ReuseManifest = {
  kind: "reuse-manifest", identity: Id, blocked: boolean, registered: boolean
  members: readonly { index: number, bytes: number, name: Id, role: "content" | "sidecar", items?: readonly Id[] }[]
  pieceLength?: number
}

// Observed under one registration and one immutable set of file bindings.
// The client can prove seeding safety independently of the transfer's origin.
export type LayoutObservation = {
  kind: "layout-observed", target: Id, revision: Revision, missing: boolean,
  state: "inactive" | "checking" | "seeding" | "downloading" | "absent",
  verified: boolean, protected: boolean, blocked: boolean,
  mismatch: boolean, removable: boolean, removing: boolean, repairable:boolean
}

// Each intent requests one action. Dispatchers return observations and never pick a fallback.
export type Action =
  | { kind: "reuse-metadata", release: Id, revision: Revision }
  | { kind: "reuse-add", release: Id, identity: Id, placement: Placement, bindings: Some<Binding>,
      access: "read-only" | "isolated-writes", extraBytes: number }
  | { kind: "reuse-reconcile", original: Id, identity: Id, placement: Placement, release: Id }
  | { kind: "lookup", page: Id }
  | { kind: "repair-view", target: Id, revision: Revision }
  | { kind: "search", endpoint: Id, query: Id, items: Some<Id> }
  | { kind: "read-listings", key: BatchKey, hints?: Hints<BatchKey> }
  | { kind: "read-files", key: FileKey, hints?: Hints<FileKey> }
  | { kind: "assist", key: InputKey, model: ModelRevision,
      request?: { owner: Id, entries: Some<{key: InputKey, alias: Alias}> } }
  | { kind: "get-file-list", release: Id, revision: Revision }
  | { kind: "add", release: Id, expected: FileKey, placement: Placement,
      access: { kind: "isolated-writes", peer?: Id } | { kind: "read-only", existing: Some<Binding> } }
  | { kind: "reconcile", original: Id, placement: Placement }
  | { kind: "resume-transfer", transfer: Id }
  | { kind: "recheck-transfer", transfer: Id, revision: Revision }
  | { kind: "seal-transfer", transfer: Id }
  | { kind: "restore-transfer", transfer: Id, source: Id, bindings: Some<Binding> }
  | { kind: "observe-transfer" | "stop-transfer" | "remove-registration", transfer: Id }
  | { kind: "inspect", release: Id, expected?: FileKey, transfer?: Id }
  | { kind: "publish" | "check-publication", version: Id, destination: Id, bindings: Some<Binding>,
      handoff?: { items: Some<Id>, sharedItems?: Some<Id>, remainingItems: readonly Id[], releasedItems?: Some<Id> } }
  | { kind: "hide", version: Id, destination: Id, bindings: Some<Binding> }
  | { kind: "notify", notice: Notice }
  | { kind: "measure", device: Id }
  | { kind: "unlink", file: File }
export type Intent = { id: Id, guards: Some<Guard>, action: Action }
export type Receipt = {
  intent: Id, at: Instant
  result:
    | LayoutObservation
    | ReuseManifest
    | { kind: "references", page: Id, matches: readonly { work: Id, listings: readonly Id[] }[] }
    | { kind: "view-repaired", target: Id, revision: Revision }
    | { kind: "discovery", search: Search, batches: readonly BatchIndex[], reading?: ListingReading }
    | { kind: "hints", input: InputKey, model: ModelRevision, reply: Revision, accepted?: readonly number[] }
    | { kind: "listings-read", value: ListingReading }
    | { kind: "files-read", value: FileReading }
    | { kind: "file-list", input: FileIndex }
    | { kind: "transfer", value: Transfer, sample?: {
        bytesDone: number | null, downloadBytesPerSecond: number | null, observedAt: Instant, offline: boolean } }
    | { kind: "layout-missing", transfer: Id, revision: Revision }
    | { kind: "inspected", input: FileIndex & { key: ObservedKey }, inspection: Inspection, files: Some<File> }
    | { kind: "publication", value: Publication }
    | { kind: "delivered" | "notice-cancelled", notice: Notice }
    | { kind: "measured", resource: Resource }
    | { kind: "unlinked", file: File }
    | { kind: "unknown" | "transient" | "refused" | "invalid", reason: Reason, retryAt?: Instant }
}
export type Wake = {
  id: Id, at: Instant, subject: Id
  why: "air-date" | "retry" | "capacity" | "assist-deadline" | "reconcile" | "transfer-poll"
     | "no-progress" | "publication-poll" | "seed-commitment" | "retention"
}
export type Input = { id: Id, at: Instant, event: Event }
// A reservation spans items and survives changes of executor. The worker
// reporting a request supplies a bounded ownership snapshot, including other
// items held by a shared pack. It cannot select the items to start or resume.
export type ReservationRequest = {
  work: Id
  explicitChoice?: true
  signal?: true | "retry"
  reason: "initial" | "recovery" | "upgrade"
  intent: "ensure" | "attempt"
  members: readonly {
    id: Id, active: Id | null, eligibleAt?: Instant | null, group?: Id
    // Omitted when there are no further requirements. Null means unproven.
    playback?: { profile: Profile, terms: Terms } | null
  }[]
  owners: readonly {
    id: Id, items: readonly Id[], footprint: readonly Id[]
    state: "live" | "failed" | "complete" | "cancelled" | "archived"
    outstanding: boolean
    waitingForRelease?: true
    retained?: boolean
  }[]
  search?: Id
  prior?: Id
  limit?: number
}
export type Allocation = {
  work: Id, reason: ReservationRequest["reason"]
  satisfied: readonly Id[], deferred: readonly Id[], joined: readonly Id[]
  resume: readonly { id: Id, action: "wake" | "retry" | "restart" | "retry-search" }[]
  release: readonly { id: Id, items: readonly Id[], finish: boolean, cancelWait?: true }[]
  start: readonly (readonly Id[])[]
}
export type Restoration = { item: Id; version: Id; eviction: Id; publisher: Id | null }

export type Event =
  | LayoutObservation
  | { kind: "collect", graph: OwnershipGraph, candidates: readonly ResourceRef[], release?: readonly ResourceRef[] }
  | { kind: "reuse", request: ReuseRequest }
  | { kind: "reuse-candidates", keys: readonly BatchKey[], policy: ReusePolicy, limit?: number,
      known?: readonly { release: Id, provider?: Id, identity?: Id, registered?: boolean, blocked?: boolean, selected?: boolean }[] }
  | { kind: "reserve-items", request: ReservationRequest }
  | { kind: "arrived", page: Page }
  | ({ kind: "view-observed" } & ViewObservation)
  | { kind: "requested", demand: Demand, restored?: readonly Restoration[] }
  | { kind: "withdrawn", demand: Demand }
  | { kind: "catalog", catalog: CatalogIndex }
  | { kind: "policy", policy: Policy }
  | { kind: "batch", input: BatchIndex, reading?: ListingReading }
  | { kind: "files", input: FileIndex }
  | { kind: "admission", admission: Admission }
  | { kind: "capacity", resource: Resource }
  | { kind: "transfer-changed", transfer: Transfer }
  | { kind: "defect", defect: Defect }
  | { kind: "receipt", receipt: Receipt, withdrawn?: readonly Demand[]
      registration?: { demands: readonly Demand[], catalog: Revision, maximumBytes?: number, importGrant?: ImportGrant } }
  | { kind: "due", wake: Wake, signal?: "transfer" | "publication" | "retry", returning?: true }
export type Reason =
  | "satisfied" | "joined" | "reserved"
  | "unmatched" | "matched" | "initial" | "upgrade" | "ineligible" | "unresolved" | "busy" | "duplicate"
  | "repair" | "repaired" | "recovery"
  | "awaiting-evidence" | "ambiguous" | "conflict" | "excluded" | "gap" | "open-end"
  | "best-effort" | "new-parts" | "complete-cover" | "reuse-mismatch" | "oversize" | "preferred" | "reuse" | "pin" | "capacity" | "unapproved"
  | "stale" | "unavailable" | "uncertain-effect" | "deadline" | "no-progress"
  | "unverified" | "not-better" | "defect" | "protected" | "exhausted" | "cancelled"

export interface Facts {
  allocation?: Allocation
  sweep?: Sweep
  recovery?: Recovery
  guards: Some<Guard>
  reuse?: readonly ReuseRequest[]
  reuseCandidates?: readonly ReuseCandidate[]
  catalog: CatalogIndex | null
  policy: Policy | null
  pages?: readonly Page[]
  views?: readonly ViewObservation[]
  claims?: readonly Claim[]
  assignments?: readonly Assignment[]
  demands: readonly Demand[]
  importGrant?: ImportGrant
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
  local?: readonly LocalVersion[]
  publications: readonly Publication[]
  defects: readonly Defect[]
  notices: readonly Notice[]
  ownership: readonly Ownership[]
  devices: readonly Resource[]
  // Retain the exact registration grant, even across a lost acknowledgement.
  registrations?: readonly { id: Id, action: Extract<Action, { kind: "add" }> }[]
  failedPreflights?: readonly FileKey[]
  repairs?: readonly { transfer: Id, missing?: Revision, rechecked?: Revision, restorations: number }[]
  intents: readonly Intent[]
  receipts: readonly Receipt[]
  wakes: readonly Wake[]
}
// Existing work has a catalog and policy. Ordinary intake and local
// observations require neither. Both use the same transition and history.
export interface Slice extends Facts {
  catalog: CatalogIndex
  policy: Policy
}
export type Change =
  | Sweep
  | ({ kind: "queue-reuse" } & ReuseCandidate)
  | { kind: "set-reuse", request: ReuseRequest }
  | { kind: "admit", allocation: Allocation }
  | { kind: "save-page", page: Page }
  | Recovery
  | { kind: "record-view", view: ViewObservation }
  | ({ kind: "assign" } & Assignment)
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
