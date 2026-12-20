import { ReuseStore } from "@podible/lifecycle/reuse";
import { videoMembership } from "../db/lifecycle/video-members";
import { publicationSql } from "../db/lifecycle/publication-reads";
import { bookEdges, sharedVideoTransfers, hasOtherOwner } from "../db/lifecycle/transfer-links";
import { videoHistory } from "../db/lifecycle/video-attempts";
import { versionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { FileInventory, inventoryScopeSchema, isBookFormat } from "./file-inventory";
import { formatJobs, managedRoots } from "./formats";
import { createHash } from "node:crypto";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import type { TorrentRef } from "./torrent-client";
import type { TorrentRecord } from "./torrent-records-schema";
import type { DownloadLocation } from "./torrent-client";
import { immediateTransaction } from "../db-transaction";
import { AttemptStore, LifecycleStore, InventoryStore, unprovenSources } from "@podible/lifecycle/store";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { torrentRecords } from "../db/lifecycle/transfers";
import { TorrentRecordsRepo } from "./torrent-records";
import { reuseDigest, type ReusePlan } from "./reuse-plan";

const id = z.number().int().positive().safe();
export const crossSeedScopeSchema = inventoryScopeSchema;
export type CrossSeedScope = z.infer<typeof crossSeedScopeSchema>;
export const isBookCrossSeedScope = (scope: CrossSeedScope): scope is CrossSeedScope & { media: "audio" | "ebook" } =>
  isBookFormat(scope.media);
const reuseBudgets = {
  minimumReuseRatio: z.number().min(0.01).max(1).default(0.8),
  maximumExtraBytes: z.number().int().nonnegative().safe().max(10 * 1024 ** 3).default(512 * 1024 ** 2),
};
export const crossSeedPolicySchema = z.union([
  z.object({ version: z.literal(2).default(2), ...reuseBudgets }).strict(),
  // Preserve immutable historical command hashes; execution no longer applies
  // this retired total-size field. New commands default to the uncapped policy.
  z.object({ version: z.literal(1), ...reuseBudgets,
    maximumCandidateBytes: id.max(1024 ** 4).default(100 * 1024 ** 3),
  }).strict(),
]);
export type CrossSeedPolicy = z.infer<typeof crossSeedPolicySchema>;
const policy = crossSeedPolicySchema.default(() => crossSeedPolicySchema.parse({}));
export const crossSeedCommandSchema = z.object({
  operationId: z.string().uuid(), scope: crossSeedScopeSchema, releaseId: id.optional(),
  selectionCopyId: z.string().uuid().optional(),
  policy,
}).strict().refine(command => Number(command.releaseId !== undefined) + Number(command.selectionCopyId !== undefined) === 1,
  "Provide exactly one retained release or server-owned selected copy");
export type CrossSeedCommand = z.infer<typeof crossSeedCommandSchema>;
const hashSchema = z.string().regex(/^[a-f0-9]{40}$/), planIdSchema = z.string().regex(/^[a-f0-9]{64}$/);
export const selectedSeedCommandSchema = z.strictObject({
  operationId: z.string().uuid(), acquisitionId: z.string().uuid(), transferId: z.string().min(1).max(512),
  offerKey: z.string().min(1).max(512), advertisedHash: hashSchema,
  source:z.union([z.strictObject({releaseId:id}),z.strictObject({selectionCopyId:z.string().uuid()})]).optional(),
  policy:z.strictObject({version:z.literal(2),minimumReuseRatio:z.literal(1),maximumExtraBytes:z.literal(0)}),
});
export type SelectedSeedCommand = z.infer<typeof selectedSeedCommandSchema>;
export const seedCommandSchema = z.union([crossSeedCommandSchema, selectedSeedCommandSchema]);
export type SeedCommand = z.infer<typeof seedCommandSchema>;
const outcomeSchema = z.object({
  kind: z.enum(["seeding","skipped","unsupported","stalled","incompatible"]), reason: z.string(), at: z.string(),
  torrentId: id.optional(), infoHash: z.string().optional(), planId: z.string().optional(),
  verification: z.enum(["assumed","verified"]).optional(), accountingVersion: z.literal(1).optional(),
  reusedBytes: z.number().optional(), downloadedBytes: z.number().optional(), totalBytes: z.number().optional(),
  sidecarDownloadBytes: z.number().optional(), contentRepairBytes: z.number().optional(), contentFileCount: z.number().optional(),
});
export type CrossSeedOutcome = z.infer<typeof outcomeSchema>;
export const crossSeedOrigins = ["acquisition-search", "rss", "autobrr", "backfill-history", "backfill-search", "manual"] as const;
export const crossSeedOriginSchema = z.enum(crossSeedOrigins);
export type CrossSeedOrigin = z.infer<typeof crossSeedOriginSchema>;
export type SeedReceipt<C extends SeedCommand = SeedCommand> = {
  command: C; commandHash: string; jobId: number; createdAt: string;
  offerKey?: string; inventoryRevision?: string;
  advertisedHash?: string; origins?: CrossSeedOrigin[];
  origin?: CrossSeedOrigin; feedReleaseId?: number; outcome?: CrossSeedOutcome };
export type CrossSeedReceipt = SeedReceipt<CrossSeedCommand>;
export type SelectedSeedReceipt = SeedReceipt<SelectedSeedCommand> & { offerKey: string; advertisedHash: string };
export function crossSeedOrigin(receipt: CrossSeedReceipt): CrossSeedOrigin | "unknown" {
  const origin = crossSeedOriginSchema.safeParse(receipt.origin);
  return origin.success ? origin.data : receipt.command.selectionCopyId ? "acquisition-search" : "unknown";
}
export type OptimisticRegistration = {
  removalDigest?: string;
  removedBeforeConfirmation?: boolean;
  operationId: string; planId: string; ref: TorrentRef; location: DownloadLocation; plan: ReusePlan;
  torrentId: number; status: "monitoring" | "removing" | "removed"; recordedAt: string;
};
export const optimisticRegistrationFits = (input: { planId: string; ref: TorrentRef; location: DownloadLocation; plan: ReusePlan }) =>
  Buffer.byteLength(JSON.stringify(input)) <= 32 * 1024 * 1024;
const digest = (ref: TorrentRef) => createHash("sha256").update(JSON.stringify([ref.clientId, ref.nativeId])).digest("hex");
export const seedCommandHash = (command: SeedCommand) => createHash("sha256").update(JSON.stringify(seedCommandSchema.parse(command))).digest("hex");
export const crossSeedCommandHash = seedCommandHash;

const receiptSchema = z.looseObject({
  command: seedCommandSchema, commandHash: z.string().min(1), jobId: id, createdAt: z.string().min(1),
  offerKey: z.string().optional(), advertisedHash: z.string().optional(), inventoryRevision: z.string().optional(),
  origin: crossSeedOriginSchema.optional(), origins: crossSeedOriginSchema.array().optional(), feedReleaseId: id.optional(),
  outcome: outcomeSchema.optional(),
}).refine(({command,commandHash,offerKey,advertisedHash,origin,feedReleaseId}) => commandHash === seedCommandHash(command) &&
  ("scope" in command || (command.offerKey === offerKey && command.advertisedHash === advertisedHash &&
    (!command.source || ("releaseId" in command.source
      ? origin==="rss" && feedReleaseId===command.source.releaseId
      : origin==="acquisition-search" && feedReleaseId===undefined)))),
  "Seed selection changed");

function scopedReceipt(receipt: SeedReceipt): receipt is CrossSeedReceipt {
  return "scope" in receipt.command;
}
function readScoped(row: {value_json:string}): CrossSeedReceipt {
  const receipt = receiptSchema.parse(JSON.parse(row.value_json));
  if (!scopedReceipt(receipt)) throw Error("Expected scoped seed receipt");
  return receipt;
}

export type TvLayoutCoverageCandidate = { operationId: string; torrentId: number; clientId: string; nativeId: string; locationJson: string };

const seedRef = (ref: TorrentRef) => ({clientId:ref.clientId,infoHash:ref.nativeId});
const sourceFiles = (plan: ReusePlan) =>
  new Set(plan.files.flatMap(file => file.role === "content" && file.source ? [file.source.id] : []));
const seedFiles = (ids: Iterable<string>) => Array.from(ids,key => key.startsWith("book-file:")
  ? {key,id:"asset:" + key.slice("book-file:".length),mayArriveLater:false}
  : {key,id:"managed:" + key,mayArriveLater:true});

/** Domain intent/results only. Attempts, sleeps and leases belong to operations. */
export class CrossSeedRepo {
  constructor(private db: Database, private beforeWrite: () => void = () => {}) {}
  private get writes() { return new ReuseStore(this.db,this.beforeWrite); }
  // Match a live, complete request. A work ID alone grants no access to files.
  reuseOwner(work:string, version?:string, release?:string) {
    return this.db.query<{requestId:string;userId:number;version:string},[string,string|null,string|null]>(`
      SELECT d.id requestId,d.user_id userId,min(p.version_id) version
      FROM lifecycle_demands d JOIN lifecycle_items i ON i.id=d.item_id
      LEFT JOIN lifecycle_publications p ON p.item_id=i.id AND p.status='active'
      WHERE i.work_id=?1 AND d.withdrawn_at IS NULL AND d.user_id IS NOT NULL GROUP BY d.id
      HAVING count(*)=(SELECT count(*) FROM lifecycle_request_items r WHERE r.id=d.id)
        AND count(*)=count(p.version_id)
        AND count(DISTINCT p.version_id)=1 AND (?2 IS NULL OR min(p.version_id)=?2)
        AND (?3 IS NULL OR EXISTS (SELECT 1 FROM lifecycle_version_origins o
          WHERE o.version_id=?2 AND o.release_id=?3))
      ORDER BY d.id LIMIT 1`).get(work,version ?? null,release ?? null);
  }
  reuseDecision(id:string) {
    const row = this.db.query<{decision_json:string|null},[string]>(
      "SELECT decision_json FROM lifecycle_acquisitions WHERE id=? AND reason='reuse'").get(id);
    if (!row) throw Error("Unknown reuse acquisition");
    // A supplied source cannot silently become a fresh provider search.
    const receipts = this.db.query<{event:string},[string]>(`SELECT e.event FROM lifecycle_acquisition_items a
      JOIN lifecycle_events e ON e.item_id=a.item_id AND e.event GLOB 'admission:seed:*'
      WHERE a.acquisition_id=?1 AND CASE WHEN e.event GLOB 'admission:seed:*'
        THEN e.reference->>'$.receipt.primary.acquisition.id' END=?1 LIMIT 2`).all(id);
    if (row.decision_json===null ? receipts.length : receipts.length!==1 ||
        receipts[0]!.event!=="admission:seed:"+reuseDigest(row.decision_json)) throw Error("Changed seed admission");
    return row.decision_json;
  }
  bindDecision(id:string, json:string) {
    if (!this.db.query("SELECT 1 FROM lifecycle_acquisitions WHERE id=? AND decision_json IS NOT NULL").get(id))
      new AttemptStore(this.db).saveDecision(id,json);
    if (this.reuseDecision(id)!==json) throw Error("Reuse acquisition already has a source");
  }
  assertSelectedReservation(jobId:number, acquisitionId:string, ranking:string, transfer:string, hash:string) {
    if (!this.db.query(`SELECT 1 FROM jobs j JOIN job_executions e ON e.job_id=j.id
      JOIN operations o ON o.id=e.run_id AND o.kind=j.type
      JOIN lifecycle_acquisitions a ON a.id=j.acquisition_id
      JOIN lifecycle_transfers t ON t.id=? AND t.native_id=?
      WHERE j.id=? AND a.id=? AND j.type='torrent_reuse' AND a.reason='reuse' AND a.status='open'
        AND o.stage='register' AND o.state_json->>'$.rankingId'=?`)
      .get(transfer,hash,jobId,acquisitionId,ranking)) throw Error("Missing seed reservation");
  }
  selectedReceipt(jobId:number, transferId:string): SelectedSeedReceipt | null {
    const rows = this.db.query<{value_json:string},[number,string]>(`SELECT value_json FROM lifecycle_reuse_operations
      WHERE media IS NULL AND job_id=? AND value_json->>'$.command.transferId'=? LIMIT 2`).all(jobId,transferId);
    if (!rows.length) return null;
    const receipt = receiptSchema.parse(JSON.parse(rows[0]!.value_json));
    if (rows.length !== 1 || !("transferId" in receipt.command)) throw Error("Seed selection changed");
    return {...receipt, command:receipt.command, offerKey:receipt.command.offerKey, advertisedHash:receipt.command.advertisedHash};
  }
  saveReceipt(receipt:SeedReceipt) {
    this.writes.receipt(receiptSchema.parse(receipt));
  }
  bind(ref:TorrentRef,operationId:string) { this.writes.bind(digest(ref),operationId); }
  recordOutcome(receipt: SeedReceipt, outcome: CrossSeedOutcome, sourceIds: string[]) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      if (outcome.kind === "seeding") {
        const operation = receipt.command.operationId;
        const registration = this.optimisticRegistration(operation);
        if (outcome.torrentId === undefined || !this.hasRegistration({ ...receipt, outcome }) ||
            (registration && (registration.status !== "monitoring" || registration.torrentId !== outcome.torrentId ||
              (outcome.planId !== undefined && registration.planId !== outcome.planId) ||
              (outcome.infoHash !== undefined && registration.ref.nativeId !== outcome.infoHash))))
          throw new Error("Seed registration no longer belongs to this operation");
        if (registration) {
          const planned = sourceFiles(registration.plan);
          if (planned.size!==new Set(sourceIds).size || sourceIds.some(key => !planned.has(key)))
            throw new Error("Seed operation changed its registration or files");
        }
        const transfer = new TorrentRecordsRepo(this.db).byId(outcome.torrentId)!;
        if ("transferId" in receipt.command) {
          if (transfer.transfer_id !== receipt.command.transferId || !registration) throw Error("Seed registration changed");
          new LifecycleStore(this.db).reuse(receipt.command.acquisitionId,transfer.transfer_id,sourceIds,outcome.torrentId,operation);
        } else new InventoryStore(this.db).recordSeed(transfer.transfer_id,outcome.torrentId,operation,outcome.at,seedFiles(sourceIds));
      }
      // A feed may have identified a saved search copy while the worker was busy.
      const current = this.seedReceipt(receipt.command.operationId);
      this.saveReceipt({ ...(current ?? receipt), outcome });
    });
  }
  isIncompatible(candidateHash: string, planId: string): boolean {
    hashSchema.parse(candidateHash); planIdSchema.parse(planId);
    return !!this.db.query("SELECT 1 FROM lifecycle_reuse_defects WHERE candidate_hash=? AND plan_id=?").get(candidateHash,planId);
  }
  markIncompatible(candidateHash: string, planId: string, reason: string, operationId: string, removalDigest?:string): void {
    hashSchema.parse(candidateHash); planIdSchema.parse(planId); z.string().trim().min(1).max(500).parse(reason);
    immediateTransaction(this.db, this.beforeWrite, () => {
      const registration = this.optimisticRegistration(operationId);
      if (!registration || registration.ref.nativeId!==candidateHash || registration.planId!==planId ||
          !this.ownsOptimisticRegistration(operationId)) throw new Error("Optimistic removal ownership changed");
      new RegistrationJournal(this.db).beginSeedRemoval(seedRef(registration.ref),operationId);
      if (registration.status==="removing" && this.isIncompatible(candidateHash,planId)) return;
      const at = new Date().toISOString();
      this.writes.reject(candidateHash,planId,reason,at);
      const receipt = this.seedReceipt(operationId)!;
      this.writes.plan(operationId, { ...registration, status: "removing", ...(removalDigest && {removalDigest}),
        ...(!receipt.outcome && {removedBeforeConfirmation:true}) });
      this.saveReceipt({ ...receipt, outcome: {
        ...receipt.outcome, kind: "incompatible", reason, at, planId, verification: "assumed",
        torrentId: registration.torrentId, infoHash: candidateHash
      } });
    });
  }
  pendingAdd(operationId: string) {
    const row = this.db.query("SELECT value_json FROM lifecycle_reuse_pending WHERE operation_id=?").get(operationId) as { value_json: string } | null;
    return row ? JSON.parse(row.value_json) as Pick<OptimisticRegistration, "planId" | "ref" | "location" | "plan"> : null;
  }
  prepareAdd(operationId: string, input: NonNullable<ReturnType<CrossSeedRepo["pendingAdd"]>>) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      const pending = this.pendingAdd(operationId);
      if (pending) {
        if (reuseDigest(pending) !== reuseDigest(input)) throw new Error("Unresolved seed add");
        return;
      }
      this.writes.pending(operationId, input);
    });
  }
  clearAdd(operationId: string) {
    this.writes.clear(operationId);
  }
  recordOptimistic(operationId: string, input: { planId: string; ref: TorrentRef; location: DownloadLocation; plan: ReusePlan }): void {
    z.string().uuid().parse(operationId); planIdSchema.parse(input.planId); hashSchema.parse(input.ref.nativeId);
    if (input.planId !== input.plan.id || input.plan.candidate.identity.v1 !== input.ref.nativeId ||
      input.plan.files.length !== input.plan.candidate.files.length || !input.plan.files.length ||
      input.plan.files.some((file, index) => !file.source || file.source.size !== file.size ||
        file.candidatePath !== input.plan.candidate.files[index]!.path || file.size !== input.plan.candidate.files[index]!.size) ||
      !optimisticRegistrationFits(input)) throw new Error("Optimistic registration needs a bounded fully mapped plan");
    immediateTransaction(this.db, this.beforeWrite, () => {
      const receipt = this.seedReceipt(operationId);
      if (receipt && "transferId" in receipt.command) {
        const owner = this.registrationOwner(input.ref);
        if ((owner && owner !== operationId) || receipt.advertisedHash !== input.ref.nativeId || !receipt.offerKey)
          throw Error("Seed selection changed");
        new InventoryStore(this.db).registerReservedTransfer(receipt.command.transferId,input.ref.clientId,
          input.ref.nativeId,JSON.stringify(input.location),receipt.offerKey);
        this.bind(input.ref,operationId);
      }
      const record = new TorrentRecordsRepo(this.db).get(input.ref.clientId, input.ref.nativeId);
      if (!receipt || !record || this.registrationOwner(input.ref) !== operationId || ("scope" in receipt.command && this.owns(receipt.command.scope, input.ref.clientId, input.ref.nativeId)) ||
        reuseDigest(JSON.parse(record.location_json)) !== reuseDigest(input.location)) throw new Error("Optimistic registration is not exclusively owned");
      const previous = this.optimisticRegistration(operationId);
      this.clearAdd(operationId);
      if (previous) {
        if (reuseDigest({ ...previous, status: "monitoring", recordedAt: "" }) !== reuseDigest({ ...input,
          operationId, torrentId: record.id, status: "monitoring", recordedAt: "" })) throw new Error("Optimistic registration intent changed");
        return;
      }
      // Protect adopted bytes during the wait for the first client observation.
      const inventory = new InventoryStore(this.db);
      const sources = sourceFiles(input.plan);
      if ("scope" in receipt.command) inventory.recordSeed(record.transfer_id,record.id,operationId,null,seedFiles(sources));
      else inventory.recordSelectedSeed(record.transfer_id,record.id,operationId,null,sources,receipt.command.acquisitionId);
      this.writes.plan(operationId, { ...input, operationId, torrentId: record.id,
        status: this.isIncompatible(input.ref.nativeId, input.planId) ? "removing" : "monitoring", recordedAt: new Date().toISOString() });
    });
  }
  optimisticRegistration(operationId: string): OptimisticRegistration | null {
    z.string().uuid().parse(operationId);
    const row = this.db.query("SELECT value_json FROM lifecycle_reuse_plans WHERE operation_id=?").get(operationId) as { value_json: string } | null;
    return row ? JSON.parse(row.value_json) : null;
  }
  optimisticRegistrations(limit = 25, afterOperationId = ""): OptimisticRegistration[] {
    z.number().int().min(1).max(25).parse(limit);
    if (afterOperationId) z.string().uuid().parse(afterOperationId);
    return (this.db.query(`SELECT value_json FROM lifecycle_reuse_plans WHERE operation_id>?
      AND json_extract(value_json,'$.status')!='removed' ORDER BY operation_id LIMIT ?`)
      .all(afterOperationId, limit) as { value_json: string }[]).map(row => JSON.parse(row.value_json));
  }
  ownsOptimisticRegistration(operationId: string): boolean {
    const registration = this.optimisticRegistration(operationId);
    if (!registration || registration.status === "removed" || this.registrationOwner(registration.ref) !== operationId) return false;
    const row = new TorrentRecordsRepo(this.db).byId(registration.torrentId);
    if (!row || row.client_id !== registration.ref.clientId || row.native_id !== registration.ref.nativeId ||
      reuseDigest(JSON.parse(row.location_json)) !== reuseDigest(registration.location)) return false;
    const receipt = this.seedReceipt(operationId);
    return !!receipt && this.exclusiveSeed(registration,row,receipt);
  }
  private exclusiveSeed(registration:OptimisticRegistration, row:TorrentRecord, receipt:SeedReceipt) {
    const { operationId, location, planId, plan, status } = registration;
    if (!new RegistrationJournal(this.db).canRemoveSeed(seedRef(registration.ref),operationId)) return false;
    const { command, outcome } = receipt;
    if (command.operationId !== operationId || plan.id !== planId || plan.candidate.identity.v1 !== row.native_id ||
        (receipt.advertisedHash && receipt.advertisedHash !== row.native_id)) return false;
    if (outcome && (outcome.torrentId !== row.id || outcome.infoHash !== row.native_id || outcome.planId !== planId)) return false;
    if (status === "monitoring" ? outcome && outcome.kind !== "seeding" && outcome.kind !== "stalled"
        : outcome?.kind !== "incompatible") return false;
    if ("scope" in command) {
      const { rootId } = formatJobs[command.scope.media];
      return location.rootId === rootId && row.backend === "transmission" && row.ownership_tag === managedRoots[rootId].label &&
        !hasOtherOwner(this.db,row.id,operationId);
    }
    return !!command.acquisitionId && command.transferId === row.transfer_id && location.rootId === "items" &&
      row.backend === null && row.ownership_tag === null && row.offer_key === receipt.offerKey &&
      receipt.advertisedHash === row.native_id &&
      !hasOtherOwner(this.db,row.id,operationId,{
        acquisitionId:command.acquisitionId, jobId:receipt.jobId, files:sourceFiles(plan),
        confirmed:outcome?.kind !== "stalled" && !!outcome && !registration.removedBeforeConfirmation,
      });
  }
  completeOptimisticRemoval(operationId: string): void {
    immediateTransaction(this.db, this.beforeWrite, () => {
      const registration = this.optimisticRegistration(operationId);
      if (!registration || registration.status === "removed") return;
      if (registration.status !== "removing" || !this.isIncompatible(registration.ref.nativeId, registration.planId) ||
        this.registrationOwner(registration.ref) !== operationId) throw new Error("Optimistic removal ownership changed");
      const row = new TorrentRecordsRepo(this.db).byId(registration.torrentId);
      if (!row || row.client_id !== registration.ref.clientId || row.native_id !== registration.ref.nativeId ||
        reuseDigest(JSON.parse(row.location_json)) !== reuseDigest(registration.location)) throw new Error("Optimistic removal registry changed");
      const receipt = this.seedReceipt(operationId);
      if (!receipt || !this.exclusiveSeed(registration,row,receipt))
        throw new Error("Primary torrent cannot be removed by optimistic monitoring");
      new RegistrationJournal(this.db).finishSeedRemoval(seedRef(registration.ref),operationId);
      new InventoryStore(this.db).retractRegistration(row.transfer_id,row.id,operationId,
        "acquisitionId" in receipt.command ? receipt.command.acquisitionId : null);
      this.writes.release(digest(registration.ref),operationId);
      this.writes.plan(operationId, { ...registration, status: "removed" });
    });
  }
  registrationOwner(ref: TorrentRef): string | null {
    return this.db.query<{operation_id:string},[string]>("SELECT operation_id FROM lifecycle_reuse_owners WHERE registration_digest=?").get(digest(ref))?.operation_id ?? null;
  }
  receipt(operationId: string): CrossSeedReceipt | null {
    const receipt = this.seedReceipt(operationId);
    return receipt && scopedReceipt(receipt) ? receipt : null;
  }
  seedReceipt(operationId:string):SeedReceipt|null {
    const row = this.db.query("SELECT value_json FROM lifecycle_reuse_operations WHERE operation_id=?").get(z.string().uuid().parse(operationId)) as { value_json: string } | null;
    return row ? receiptSchema.parse(JSON.parse(row.value_json)) : null;
  }
  attemptsForOffer(scope: CrossSeedScope, offerKey: string, hash?: string): CrossSeedReceipt[] {
    return this.db.query<{ value_json:string },[string,string|null,string,number]>(`SELECT value_json FROM lifecycle_reuse_operations
      WHERE (offer_key=? OR advertised_hash=?) AND media=? AND scope_id=? ORDER BY job_id DESC`).all(offerKey, hash ?? null, scope.media, scope.targetId)
      .map(readScoped);
  }
  hasRegistration(receipt: SeedReceipt): boolean {
    if (receipt.outcome?.torrentId === undefined) return false;
    const ref = new TorrentRecordsRepo(this.db).byId(receipt.outcome.torrentId);
    return !!ref && this.registrationOwner({ clientId: ref.client_id, nativeId: ref.native_id }) === receipt.command.operationId;
  }
  receipts(limit = 25): CrossSeedReceipt[] {
    z.number().int().min(1).max(100).parse(limit);
    return (this.db.query("SELECT value_json FROM lifecycle_reuse_operations WHERE media IS NOT NULL ORDER BY updated_at DESC,operation_id LIMIT ?")
      .all(limit) as { value_json: string }[]).map(readScoped);
  }
  tvLayoutCoverageCandidates(after: string, limit: number) {
    return this.db.query<TvLayoutCoverageCandidate, [string, number]>(`
      SELECT json_extract(op.value_json,'$.command.operationId') AS operationId,t.registration_id AS torrentId,
        t.client_id AS clientId,t.native_id AS nativeId,t.location_json AS locationJson
      FROM lifecycle_reuse_operations op
      JOIN lifecycle_transfers t ON t.registration_id=json_extract(op.value_json,'$.outcome.torrentId') AND t.ownership_tag='Podible TV'
      LEFT JOIN lifecycle_reuse_plans p ON p.operation_id=op.operation_id
      LEFT JOIN lifecycle_reuse_layouts c ON c.operation_id=op.operation_id
        AND json_extract(c.value_json,'$.torrentId')=t.registration_id AND json_extract(c.value_json,'$.locationJson')=t.location_json
      WHERE op.operation_id>?
        AND op.media='tv'
        AND op.outcome_kind='seeding' AND p.operation_id IS NULL AND c.operation_id IS NULL
      ORDER BY op.operation_id LIMIT ?`).all(after, limit);
  }
  recordTvLayoutCoverage(candidate: TvLayoutCoverageCandidate, relativePaths: string[]) {
    const { operationId, torrentId, clientId, nativeId, locationJson } = candidate;
    immediateTransaction(this.db, this.beforeWrite, () => {
      const receipt = this.receipt(operationId);
      const record = new TorrentRecordsRepo(this.db).byId(torrentId);
      if (receipt?.command.scope.media !== "tv" || receipt.outcome?.kind !== "seeding" ||
        receipt.outcome.torrentId !== torrentId || record?.ownership_tag !== "Podible TV" ||
        record.client_id !== clientId || record.native_id !== nativeId || record.location_json !== locationJson ||
        this.registrationOwner({ clientId, nativeId }) !== operationId) return;
      this.writes.layout(operationId, { torrentId, locationJson, relativePaths });
    });
  }
  showRegistrations(entryId: number) {
    const members = videoMembership(this.db);
    const { tvPolicies } = publicationSql();
    const rows = this.db.query<{
      title: string | null; provider: string | null; jobId: number; registered: 0 | 1;
      reusedBytes: number | null; episodeIds: string | null;
    }, { $entryId: number }>(`
      WITH operations AS MATERIALIZED (
        SELECT op.*,t.registration_id AS torrent_id,t.location_json,
          row_number() OVER (PARTITION BY t.registration_id IS NOT NULL ORDER BY op.updated_at DESC,op.operation_id) AS position
        FROM lifecycle_reuse_operations op
        LEFT JOIN lifecycle_transfers t ON t.registration_id=json_extract(op.value_json,'$.outcome.torrentId')
          AND t.ownership_tag='Podible TV'
        WHERE op.media='tv'
          AND op.scope_id IN (SELECT id FROM ${tvPolicies} WHERE entry_id=$entryId)
          AND (op.outcome_kind IS NULL
            OR (op.outcome_kind='seeding' AND t.registration_id IS NOT NULL))
      ), show_files AS MATERIALIZED (
        SELECT DISTINCT m.file_id,m.episode_id,m.relative_path
        FROM ${members.files("tv")} m WHERE m.entry_id=$entryId
      ), members AS (
        SELECT op.operation_id,m.episode_id
        FROM operations op
        JOIN lifecycle_reuse_plans plan ON plan.operation_id=op.operation_id
          AND json_extract(plan.value_json,'$.torrentId')=op.torrent_id
          AND json_extract(plan.value_json,'$.status')='monitoring'
        CROSS JOIN json_each(plan.value_json,'$.plan.files') file
        CROSS JOIN show_files m ON m.file_id=json_extract(file.value,'$.source.id')
        WHERE op.torrent_id IS NOT NULL AND json_extract(file.value,'$.role')='content'
        UNION ALL
        SELECT op.operation_id,m.episode_id
        FROM operations op
        JOIN lifecycle_reuse_layouts c ON c.operation_id=op.operation_id
          AND json_extract(c.value_json,'$.torrentId')=op.torrent_id
          AND json_extract(c.value_json,'$.locationJson')=op.location_json
        CROSS JOIN json_each(c.value_json,'$.relativePaths') member
        CROSS JOIN show_files m ON m.relative_path=member.value
      ), coverage AS (
        SELECT operation_id,json_group_array(DISTINCT episode_id ORDER BY episode_id) AS episode_ids FROM members GROUP BY operation_id
      )
      SELECT COALESCE(json_extract(copy.copy_json,'$.offer.title'),json_extract(release.payload_json,'$.title')) AS title,
        COALESCE(json_extract(copy.copy_json,'$.offer.provider'),json_extract(release.payload_json,'$.provider')) AS provider,
        json_extract(op.value_json,'$.jobId') AS jobId,op.torrent_id IS NOT NULL AS registered,
        json_extract(op.value_json,'$.outcome.reusedBytes') AS reusedBytes,coverage.episode_ids AS episodeIds
      FROM operations op
      LEFT JOIN coverage ON coverage.operation_id=op.operation_id
      LEFT JOIN release_inbox release ON release.id=json_extract(op.value_json,'$.command.releaseId')
      LEFT JOIN lifecycle_selected_copies copy ON copy.id=json_extract(op.value_json,'$.command.selectionCopyId')
      WHERE op.torrent_id IS NOT NULL OR op.position <= 50
      ORDER BY op.updated_at DESC,op.operation_id`).all({ $entryId: entryId });
    return rows.map(row => ({ ...row, episodeIds: row.episodeIds ? JSON.parse(row.episodeIds) as number[] : [] }));
  }
  owns(scope: CrossSeedScope, clientId: string, nativeId: string): boolean {
    crossSeedScopeSchema.parse(scope);
    if (isBookFormat(scope.media)) return !!this.db.query(`SELECT 1 FROM lifecycle_transfers t
      JOIN ${bookEdges} b ON b.torrent_id=t.registration_id JOIN book_offers r ON r.id=b.release_id
      WHERE b.book_id=? AND r.book_id=b.book_id AND r.media_type=? AND t.client_id=? AND t.native_id=? LIMIT 1`)
      .get(scope.targetId, scope.media, clientId, nativeId);
    return !!this.db.query(`SELECT 1 FROM lifecycle_transfers t
      JOIN lifecycle_acquisition_transfers x ON x.transfer_id=t.id
      JOIN ${scope.media}_attempt_keys d ON x.acquisition_id='${scope.media}:' || d.id
      WHERE d.target_id=? AND t.client_id=? AND t.native_id=? LIMIT 1`)
      .get(scope.targetId, clientId, nativeId);
  }
  hasFiles(scope: CrossSeedScope) {
    return new FileInventory(this.db).hasFiles(scope);
  }
  contentRevision(scope: CrossSeedScope) {
    return new FileInventory(this.db).contentRevision(scope);
  }
  files(scope: CrossSeedScope, sizes: number[]) {
    return new FileInventory(this.db).files(scope, sizes);
  }
  filePages(scope: CrossSeedScope, sizes: number[]) {
    return new FileInventory(this.db).filePages(scope, sizes);
  }
  sourceDownloads(scope: CrossSeedScope): TorrentRecord[] {
    return [...this.sourceDownloadPages(scope)].flat();
  }
  *sourceDownloadPages(scope: CrossSeedScope) {
    crossSeedScopeSchema.parse(scope);
    const media = scope.media;
    const book = isBookFormat(media);
    const owners = book ? `JOIN ${bookEdges} b ON b.torrent_id=t.id JOIN book_offers r ON r.id=b.release_id
      WHERE b.book_id=? AND r.book_id=b.book_id AND r.media_type=?`
      : `JOIN ${sharedVideoTransfers(media)} d ON d.torrent_id=t.id WHERE d.target_id=?`;
    const query = this.db.query<TorrentRecord, (number | string)[]>(`SELECT DISTINCT t.* FROM ${torrentRecords} t
      JOIN lifecycle_transfers tr ON tr.registration_id=t.id ${owners}
      AND t.id>? AND NOT EXISTS (SELECT 1 FROM (${unprovenSources}) u WHERE u.transfer_id=tr.id)
      ORDER BY t.id LIMIT 128`);
    let cursor = 0;
    for (;;) {
      const rows = book ? query.all(scope.targetId, scope.media, cursor) : query.all(scope.targetId, cursor);
      if (!rows.length) return;
      yield rows;
      if (rows.length < 128) return;
      cursor = rows.at(-1)!.id;
    }
  }
  saveTvProof(acquisitionId: number, jobId: number, attempt: string, source: {
    ref: TorrentRef; location: DownloadLocation; manifest: { infoHash: string };
  }) {
    if (!/^tv:(attempt|reuse):\d+$/.test(attempt) || source.ref.nativeId !== source.manifest.infoHash)
      throw new Error("Invalid TV source identity");
    immediateTransaction(this.db, this.beforeWrite, () => {
      const owner = this.db.query<{ id: number; generation: number }, [number, number, string, string, string]>(`
        SELECT t.registration_id AS id,j.execution_generation generation FROM jobs j
        JOIN ${videoHistory(this.db,"tv").attempts} a ON a.job_id=j.id JOIN ${sharedVideoTransfers("tv")} d ON d.acquisition_id=a.id
        JOIN lifecycle_transfers t ON d.torrent_id=t.registration_id WHERE j.id=? AND j.type='tv_acquire' AND a.id=?
        AND t.client_id=? AND t.native_id=? AND t.ownership_tag='Podible TV'
        AND json_extract(t.location_json,'$.rootId')='tv' AND json_extract(t.location_json,'$.relativePath')=?`)
        .get(jobId, acquisitionId, source.ref.clientId, source.ref.nativeId, source.location.relativePath);
      if (!owner || source.location.rootId !== "tv") throw new Error("TV evidence is not bound to this acquisition");
      const key = `tv:download-proof:v1:${jobId}:${owner.generation}:${owner.id}:${attempt}`;
      const encoded = JSON.stringify(source);
      this.db.query("INSERT OR IGNORE INTO app_state (key,value_json,updated_at) VALUES(?,?,?)")
        .run(key, encoded, new Date().toISOString());
      if (!this.db.query("SELECT 1 FROM app_state WHERE key=? AND value_json=?").get(key, encoded))
        throw new Error("Conflicting TV source evidence");
    });
  }
  *sourceProofs(scope: CrossSeedScope, torrentId: number) {
    crossSeedScopeSchema.parse(scope);
    // Only TV records pre-publication file evidence. Movie facts use "source" for WEB/Blu-ray/etc.
    if (scope.media !== "tv") return;
    const query = this.db.query<{ job_id: number | null; source_json: string | null }, [number, number, number]>(`SELECT DISTINCT a.job_id,
      CASE WHEN json_type(v.facts_json,'$.source')='object' THEN json_extract(v.facts_json,'$.source') ELSE p.value_json END AS source_json
      FROM ${sharedVideoTransfers("tv")} d JOIN ${videoHistory(this.db,"tv").attempts} a ON a.id=d.acquisition_id
      LEFT JOIN ${versionHistory("tv")} h ON h.acquisition_id=a.id
      LEFT JOIN ${videoVersionKeys(this.db,"tv")} v ON v.id=h.version_id
      LEFT JOIN jobs j ON j.id=a.job_id
      LEFT JOIN app_state p ON p.key >= 'tv:download-proof:v1:'||j.id||':'||j.execution_generation||':'||d.torrent_id||':'
        AND p.key < 'tv:download-proof:v1:'||j.id||':'||j.execution_generation||':'||d.torrent_id||';'
      WHERE a.target_id=? AND d.torrent_id=? ORDER BY a.job_id,source_json LIMIT 32 OFFSET ?`);
    for (let offset = 0; ; offset += 32) {
      let count = 0;
      for (const row of query.iterate(scope.targetId, torrentId, offset)) { count++; yield row; }
      if (count < 32) return;
    }
  }
}
