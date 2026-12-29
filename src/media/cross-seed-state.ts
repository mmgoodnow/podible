import { dbSql, sql, typedAll, typedGet, typedRun } from "@podible/database";
import { ReuseStore } from "@podible/lifecycle/reuse";
import { fileBindings } from "../db/lifecycle/file-locations";
import { videoMembership } from "../db/lifecycle/video-members";
import { publicationSql } from "../db/lifecycle/publication-reads";
import { bookEdges, sharedVideoTransfers, hasOtherOwner } from "../db/lifecycle/transfer-links";
import { videoHistory } from "../db/lifecycle/video-attempts";
import { versionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { FileInventory, isBookFormat } from "./file-inventory";
import { inventoryScopeSchema } from "@podible/application/reuse-command";
import { releaseOfferSchema } from "./release-offer";
import { formatJobs, libraryFormats } from "@podible/application/formats";
import { managedRoots } from "./managed-roots";
import { createHash } from "node:crypto";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import type { TorrentRef } from "./torrent-client";
import type { TorrentRecord } from "@podible/lifecycle/registration";
import type { DownloadLocation } from "./torrent-client";
import { immediateTransaction } from "../db-transaction";
import { itemOffer } from "@podible/application/item-command";
import { InventoryStore, unprovenSources } from "@podible/lifecycle/store";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { torrentRecords } from "../db/lifecycle/transfers";
import { TorrentRecordsRepo } from "../db/torrent-records";
import { reuseDigest } from "@podible/application/reuse-digest";
import { type ReusePlan } from "./reuse-plan";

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
const grant=z.strictObject({requestId:z.string().uuid(),userId:id,workId:z.string(),family:z.string(),version:z.string(),revision:planIdSchema});
const exact=z.strictObject({version:z.literal(2),minimumReuseRatio:z.literal(1),maximumExtraBytes:z.literal(0)});
export const seedCommandSchema = z.union([crossSeedCommandSchema,z.strictObject({
  operationId:z.string().uuid(), grant, listing:releaseOfferSchema, sourceFormat:z.enum(libraryFormats), policy:exact,
}),z.strictObject({
  operationId:z.string().uuid(), offer:itemOffer,
  grant,
  source:z.union([z.strictObject({releaseId:id}),z.strictObject({selectionCopyId:z.string().uuid()})]).optional(),
  policy:exact,
})]);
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
  command: C; commandHash: string; jobId?: number; createdAt: string;
  items?: string[]; versions?: string[];
  offerKey?: string; inventoryRevision?: string;
  advertisedHash?: string; origins?: CrossSeedOrigin[];
  origin?: CrossSeedOrigin; feedReleaseId?: number; outcome?: CrossSeedOutcome };
export type CrossSeedReceipt = SeedReceipt<CrossSeedCommand>;
export function crossSeedOrigin(receipt: CrossSeedReceipt): CrossSeedOrigin | "unknown" {
  const origin = crossSeedOriginSchema.safeParse(receipt.origin);
  return origin.success ? origin.data : receipt.command.selectionCopyId ? "acquisition-search" : "unknown";
}
export type OptimisticRegistration = {
  registrationDigest?: string;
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
  command: seedCommandSchema, commandHash: z.string().min(1), jobId: id.optional(), items:z.string().array().optional(), versions:z.string().array().optional(), createdAt: z.string().min(1),
  offerKey: z.string().optional(), advertisedHash: z.string().optional(), inventoryRevision: z.string().optional(),
  origin: crossSeedOriginSchema.optional(), origins: crossSeedOriginSchema.array().optional(), feedReleaseId: id.optional(),
  outcome: outcomeSchema.optional(),
}).refine(({command,commandHash,offerKey,advertisedHash,origin,feedReleaseId}) => commandHash === seedCommandHash(command) &&
  ("scope" in command || ("listing" in command ? (command.listing.key===offerKey &&
    (command.listing.infoHash ?? undefined)===advertisedHash) : (command.offer.release.id === offerKey && command.offer.transfer.nativeId === advertisedHash &&
    (!command.source || ("releaseId" in command.source
      ? origin==="rss" && feedReleaseId===command.source.releaseId
      : origin==="acquisition-search"))))),
  "Seed selection changed");

function scopedReceipt(receipt: SeedReceipt): receipt is CrossSeedReceipt {
  return "scope" in receipt.command;
}
function readScoped(row: {value_json:string}): CrossSeedReceipt {
  const receipt = receiptSchema.parse(JSON.parse(row.value_json));
  if (!scopedReceipt(receipt)) throw Error("Expected scoped seed receipt");
  return receipt;
}

const seedRef = (ref: TorrentRef) => ({clientId:ref.clientId,infoHash:ref.nativeId});
const sourceFiles = (plan: ReusePlan) =>
  new Set(plan.files.flatMap(file => file.role === "content" && file.source ? [file.source.id] : []));
const seedFiles = (ids: Iterable<string>,command:SeedCommand) => Array.from(ids,key => "grant" in command
  ? {key:"file:"+key,id:key,mayArriveLater:false} : key.startsWith("book-file:")
  ? {key,id:"asset:" + key.slice("book-file:".length),mayArriveLater:false}
  : {key,id:"managed:" + key,mayArriveLater:true});

/** Domain intent/results only. Attempts, sleeps and leases belong to operations. */
export class CrossSeedRepo {
  constructor(private db: Database, private beforeWrite: () => void = () => {}) {}
  private get writes() { return new ReuseStore(this.db,this.beforeWrite); }
  // Match a live, complete request. A work ID alone grants no access to files.
  reuseOwner(work:string, version?:string, release?:string) {
    return typedGet(this.db, sql<{requestId:string;userId:number;version:string}>`
      SELECT d.id requestId,d.user_id userId,min(p.version_id) version
      FROM lifecycle_demands d JOIN lifecycle_items i ON i.id=d.item_id
      LEFT JOIN lifecycle_publications p ON p.item_id=i.id AND p.status='active'
      WHERE i.work_id=${work} AND d.withdrawn_at IS NULL AND d.user_id IS NOT NULL GROUP BY d.id
      HAVING count(*)=(SELECT count(*) FROM lifecycle_request_items r WHERE r.id=d.id)
        AND count(*)=count(p.version_id)
        AND count(DISTINCT p.version_id)=1 AND (${version ?? null} IS NULL OR min(p.version_id)=${version ?? null})
        AND (${release ?? null} IS NULL OR EXISTS (SELECT 1 FROM lifecycle_version_origins o
          WHERE o.version_id=${version ?? null} AND o.release_id=${release ?? null}))
      ORDER BY d.id LIMIT 1`);
  }
  saveReceipt(receipt:SeedReceipt) {
    const value = receiptSchema.parse(receipt);
    immediateTransaction(this.db, this.beforeWrite, () => this.writes.receipt(value));
  }
  bind(ref:TorrentRef,operationId:string) {
    immediateTransaction(this.db, this.beforeWrite, () => this.writes.bind(digest(ref),operationId));
  }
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
        new InventoryStore(this.db).recordSeed(transfer.transfer_id,outcome.torrentId,operation,outcome.at,seedFiles(sourceIds,receipt.command));
      }
      // A feed may have identified a saved search copy while the worker was busy.
      const current = this.seedReceipt(receipt.command.operationId);
      this.saveReceipt({ ...(current ?? receipt), outcome });
    });
  }
  isIncompatible(candidateHash: string, planId: string): boolean {
    hashSchema.parse(candidateHash); planIdSchema.parse(planId);
    return !!typedGet(this.db, dbSql.selectFrom("lifecycle_reuse_defects").select("plan_id").where("candidate_hash", "=", candidateHash).where("plan_id", "=", planId));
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
    const row = typedGet(this.db, dbSql.selectFrom("lifecycle_reuse_pending").select("value_json").where("operation_id", "=", operationId));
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
    immediateTransaction(this.db, this.beforeWrite, () => this.writes.clear(operationId));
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
      inventory.recordSeed(record.transfer_id,record.id,operationId,null,seedFiles(sources,receipt.command));
      this.writes.plan(operationId, { ...input, operationId, torrentId: record.id,
        status: this.isIncompatible(input.ref.nativeId, input.planId) ? "removing" : "monitoring", recordedAt: new Date().toISOString() });
    });
  }
  bindRegistrationDigest(operationId:string, registrationDigest:string) {
    return immediateTransaction(this.db,this.beforeWrite,()=>{
      const previous=this.optimisticRegistration(operationId);
      if (!registrationDigest || !previous || previous.status!=="monitoring" ||
          (previous.registrationDigest && previous.registrationDigest!==registrationDigest))
        throw Error("Changed optimistic registration");
      if (!previous.registrationDigest) this.writes.plan(operationId,{...previous,registrationDigest});
    });
  }
  optimisticRegistration(operationId: string): OptimisticRegistration | null {
    z.string().uuid().parse(operationId);
    const row = typedGet(this.db, dbSql.selectFrom("lifecycle_reuse_plans").select("value_json").where("operation_id", "=", operationId));
    return row ? JSON.parse(row.value_json) : null;
  }
  // A layout receipt describes how to project files. The same edges used
  // by collection must still pin every one of those files before a repair.
  assertSeedBindings(registration:OptimisticRegistration) {
    const receipt=this.seedReceipt(registration.operationId);
    const record=new TorrentRecordsRepo(this.db).byId(registration.torrentId);
    if (!receipt || !record || reuseDigest(this.optimisticRegistration(registration.operationId))!==reuseDigest(registration))
      throw Error("Missing or changed transfer ownership");
    const expected=new Set(seedFiles(sourceFiles(registration.plan),receipt.command).map(f=>f.id));
    const bindings=fileBindings(this.db,[],[record.transfer_id]);
    if (!expected.size || bindings.length>5000 || bindings.length!==expected.size ||
        bindings.some(b=>!b.consumer || b.registration!==registration.torrentId || !expected.has(b.file)))
      throw Error("Changed seed bindings");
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
    if ("scope" in command || "listing" in command) {
      const { rootId } = formatJobs["scope" in command ? command.scope.media : command.sourceFormat];
      return location.rootId === rootId && row.backend === "transmission" && row.ownership_tag === managedRoots[rootId].label &&
        !hasOtherOwner(this.db,row.id,operationId);
    }
    return command.offer.transfer.id === row.transfer_id && location.rootId === "items" &&
      row.backend === null && row.ownership_tag === null && row.offer_key === receipt.offerKey &&
      receipt.advertisedHash === row.native_id &&
      !hasOtherOwner(this.db,row.id,operationId,{
        jobId:receipt.jobId, files:sourceFiles(plan),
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
      new InventoryStore(this.db).retractRegistration(row.transfer_id,row.id,operationId);
      this.writes.release(digest(registration.ref),operationId);
      this.writes.plan(operationId, { ...registration, status: "removed" });
    });
  }
  registrationOwner(ref: TorrentRef): string | null {
    return typedGet(this.db, dbSql.selectFrom("lifecycle_reuse_owners").select("operation_id").where("registration_digest", "=", digest(ref)))?.operation_id ?? null;
  }
  receipt(operationId: string): CrossSeedReceipt | null {
    const receipt = this.seedReceipt(operationId);
    return receipt && scopedReceipt(receipt) ? receipt : null;
  }
  seedReceipt(operationId:string):SeedReceipt|null {
    const row = typedGet(this.db, dbSql.selectFrom("lifecycle_reuse_operations").select("value_json").where("operation_id", "=", z.string().uuid().parse(operationId)));
    return row ? receiptSchema.parse(JSON.parse(row.value_json)) : null;
  }
  attemptsForOffer(scope: CrossSeedScope, offerKey: string, hash?: string): CrossSeedReceipt[];
  attemptsForOffer(scope: {workId:string}, offerKey: string, hash?: string): SeedReceipt[];
  attemptsForOffer(scope: CrossSeedScope | {workId:string}, offerKey: string, hash?: string): SeedReceipt[] {
    return typedAll(this.db, dbSql.selectFrom("lifecycle_reuse_operations").select("value_json").where(eb => eb.or([eb("offer_key", "=", offerKey), eb("advertised_hash", "=", hash ?? null)]))
      .where(eb => "media" in scope
        ? eb.and([eb("media", "=", scope.media), eb("scope_id", "=", scope.targetId)])
        : eb.and([eb("media", "is", null), eb(sql<string>`value_json->>'$.command.grant.workId'`, "=", scope.workId)]))
      .orderBy("updated_at desc").orderBy("operation_id"))
      .map(row=>receiptSchema.parse(JSON.parse(row.value_json)));
  }
  hasRegistration(receipt: SeedReceipt): boolean {
    if (receipt.outcome?.torrentId === undefined) return false;
    const ref = new TorrentRecordsRepo(this.db).byId(receipt.outcome.torrentId);
    return !!ref && this.registrationOwner({ clientId: ref.client_id, nativeId: ref.native_id }) === receipt.command.operationId;
  }
  receipts(limit = 25): CrossSeedReceipt[] {
    z.number().int().min(1).max(100).parse(limit);
    return typedAll(this.db, dbSql.selectFrom("lifecycle_reuse_operations").select("value_json")
      .where("media", "is not", null).orderBy("updated_at desc").orderBy("operation_id").limit(limit)).map(readScoped);
  }
  showRegistrations(entryId: number) {
    const members = videoMembership(this.db);
    const { tvPolicies } = publicationSql();
    // A plan can veto a stale registration, but only confirmed inventory links
    // establish episode coverage, including for registrations predating plans.
    const rows = typedAll(this.db, sql<{
      title: string | null; provider: string | null; jobId: number | null; operationStatus: "queued"|"running"|"failed"|"cancelled"|"succeeded"|null; registered: 0 | 1;
      reusedBytes: number | null; episodeIds: string | null;
      clientId: string | null; nativeId: string | null; owner: string | null;
    }>`
      WITH operations AS MATERIALIZED (
        SELECT op.*,t.registration_id AS torrent_id,t.id AS transfer_id,t.client_id,t.native_id,
          row_number() OVER (PARTITION BY t.registration_id IS NOT NULL ORDER BY op.updated_at DESC,op.operation_id) AS position
        FROM lifecycle_reuse_operations op
        LEFT JOIN lifecycle_reuse_plans p ON p.operation_id=op.operation_id
        LEFT JOIN lifecycle_transfers t ON op.outcome_kind='seeding' AND t.registration_id=op.value_json->>'$.outcome.torrentId'
          AND t.ownership_tag='Podible TV' AND t.backend='transmission'
          AND t.location_json->>'$.rootId'='tv'
          AND (op.value_json->>'$.outcome.infoHash' IS NULL OR op.value_json->>'$.outcome.infoHash'=t.native_id)
          AND (p.operation_id IS NULL OR (
            p.value_json->>'$.status'='monitoring' AND p.value_json->>'$.torrentId'=t.registration_id
            AND p.value_json->>'$.ref.clientId'=t.client_id AND p.value_json->>'$.ref.nativeId'=t.native_id
            AND p.value_json->>'$.location.rootId'='tv'
            AND p.value_json->>'$.location.relativePath'=t.location_json->>'$.relativePath'
            AND (op.value_json->>'$.outcome.planId' IS NULL OR p.value_json->>'$.planId'=op.value_json->>'$.outcome.planId')
          ))
        WHERE op.media='tv'
          AND op.scope_id IN (SELECT id FROM ${sql.raw(tvPolicies)} WHERE entry_id=${entryId})
          AND (op.outcome_kind IS NULL OR t.registration_id IS NOT NULL)
      ), coverage AS (
        SELECT op.operation_id,json_group_array(DISTINCT m.episode_id ORDER BY m.episode_id) AS episode_ids
        FROM operations op
        JOIN lifecycle_seed_files s ON s.operation_id=op.operation_id AND s.transfer_id=op.transfer_id
          AND s.registration_no=op.torrent_id AND s.seeded_at IS NOT NULL AND s.pending_file IS NULL
          AND s.acquisition_id IS NULL
        JOIN ${sql.raw(members.files("tv"))} m ON m.inventory_id=s.file_id AND m.file_id=s.source_key
          AND m.target_id=op.scope_id AND m.entry_id=${entryId}
        GROUP BY op.operation_id
      )
      SELECT COALESCE(json_extract(copy.copy_json,'$.offer.title'),json_extract(release.payload_json,'$.title')) AS title,
        COALESCE(json_extract(copy.copy_json,'$.offer.provider'),json_extract(release.payload_json,'$.provider')) AS provider,
        json_extract(op.value_json,'$.jobId') AS jobId,op.torrent_id IS NOT NULL AS registered,
        CASE w.status WHEN 'waiting' THEN 'queued' WHEN 'ready' THEN 'queued' WHEN 'done' THEN 'succeeded'
          ELSE w.status END AS operationStatus,
        op.client_id AS clientId,op.native_id AS nativeId,owner.registration_digest AS owner,
        json_extract(op.value_json,'$.outcome.reusedBytes') AS reusedBytes,coverage.episode_ids AS episodeIds
      FROM operations op
      LEFT JOIN main.operations w ON w.id='reuse:' || op.operation_id AND w.kind='reuse'
      LEFT JOIN lifecycle_reuse_owners owner ON op.torrent_id IS NOT NULL AND owner.operation_id=op.operation_id
      LEFT JOIN coverage ON coverage.operation_id=op.operation_id
      LEFT JOIN release_inbox release ON release.id=json_extract(op.value_json,'$.command.releaseId')
      LEFT JOIN lifecycle_selected_copies copy ON copy.id=json_extract(op.value_json,'$.command.selectionCopyId')
      WHERE op.torrent_id IS NOT NULL OR op.position <= 50
      ORDER BY op.updated_at DESC,op.operation_id`);
    return rows.flatMap(({ clientId, nativeId, owner, ...row }) => {
      if (row.registered && (!clientId || !nativeId || owner !== digest({ clientId, nativeId }))) return [];
      return [{ ...row, episodeIds: row.episodeIds ? JSON.parse(row.episodeIds) as number[] : [] }];
    });
  }
  owns(scope: CrossSeedScope, clientId: string, nativeId: string): boolean {
    crossSeedScopeSchema.parse(scope);
    if (isBookFormat(scope.media)) return !!typedGet(this.db, sql`SELECT 1 FROM lifecycle_transfers t
      JOIN ${sql.raw(bookEdges)} b ON b.torrent_id=t.registration_id JOIN book_offers r ON r.id=b.release_id
      WHERE b.book_id=${scope.targetId} AND r.book_id=b.book_id AND r.media_type=${scope.media} AND t.client_id=${clientId} AND t.native_id=${nativeId} LIMIT 1`);
    return !!typedGet(this.db, sql`SELECT 1 FROM lifecycle_transfers t
      JOIN lifecycle_acquisition_transfers x ON x.transfer_id=t.id
      JOIN ${sql.table(scope.media + "_attempt_keys")} d ON x.acquisition_id=${scope.media + ":"} || d.id
      WHERE d.target_id=${scope.targetId} AND t.client_id=${clientId} AND t.native_id=${nativeId} LIMIT 1`);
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
    const owners = book ? sql`JOIN ${sql.raw(bookEdges)} b ON b.torrent_id=t.id JOIN book_offers r ON r.id=b.release_id
      WHERE b.book_id=${scope.targetId} AND r.book_id=b.book_id AND r.media_type=${media}`
      : sql`JOIN ${sql.raw(sharedVideoTransfers(media))} d ON d.torrent_id=t.id WHERE d.target_id=${scope.targetId}`;
    const query = (cursor: number) => typedAll(this.db, sql<TorrentRecord>`SELECT DISTINCT t.* FROM ${sql.raw(torrentRecords)} t
      JOIN lifecycle_transfers tr ON tr.registration_id=t.id ${owners}
      AND t.id>${cursor} AND NOT EXISTS (SELECT 1 FROM (${sql.raw(unprovenSources)}) u WHERE u.transfer_id=tr.id)
      ORDER BY t.id LIMIT 128`);
    let cursor = 0;
    for (;;) {
      const rows = query(cursor);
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
      const owner = typedGet(this.db, sql<{ id: number; generation: number }>`
        SELECT t.registration_id AS id,j.execution_generation generation FROM operation_receipts j
        JOIN ${sql.raw(videoHistory(this.db,"tv").attempts)} a ON a.job_id=j.id JOIN ${sql.raw(sharedVideoTransfers("tv"))} d ON d.acquisition_id=a.id
        JOIN lifecycle_transfers t ON d.torrent_id=t.registration_id WHERE j.id=${jobId} AND j.type='tv_acquire' AND a.id=${acquisitionId}
        AND t.client_id=${source.ref.clientId} AND t.native_id=${source.ref.nativeId} AND t.ownership_tag='Podible TV'
        AND json_extract(t.location_json,'$.rootId')='tv' AND json_extract(t.location_json,'$.relativePath')=${source.location.relativePath}`);
      if (!owner || source.location.rootId !== "tv") throw new Error("TV evidence is not bound to this acquisition");
      const key = `tv:download-proof:v1:${jobId}:${owner.generation}:${owner.id}:${attempt}`;
      const encoded = JSON.stringify(source);
      typedRun(this.db, dbSql.insertInto("app_state").orIgnore().values({ key, value_json: encoded, updated_at: new Date().toISOString() }));
      if (!typedGet(this.db, dbSql.selectFrom("app_state").select("key").where("key", "=", key).where("value_json", "=", encoded)))
        throw new Error("Conflicting TV source evidence");
    });
  }
  *sourceProofs(scope: CrossSeedScope, torrentId: number) {
    crossSeedScopeSchema.parse(scope);
    // Only TV records pre-publication file evidence. Movie facts use "source" for WEB/Blu-ray/etc.
    if (scope.media !== "tv") return;
    const query = (offset: number) => typedAll(this.db, sql<{ job_id: number | null; source_json: string | null }>`SELECT DISTINCT a.job_id,
      CASE WHEN json_type(v.facts_json,'$.source')='object' THEN json_extract(v.facts_json,'$.source') ELSE p.value_json END AS source_json
      FROM ${sql.raw(sharedVideoTransfers("tv"))} d JOIN ${sql.raw(videoHistory(this.db,"tv").attempts)} a ON a.id=d.acquisition_id
      LEFT JOIN ${sql.raw(versionHistory("tv"))} h ON h.acquisition_id=a.id
      LEFT JOIN ${sql.raw(videoVersionKeys(this.db,"tv"))} v ON v.id=h.version_id
      LEFT JOIN operation_receipts j ON j.id=a.job_id
      LEFT JOIN app_state p ON p.key >= 'tv:download-proof:v1:'||j.id||':'||j.execution_generation||':'||d.torrent_id||':'
        AND p.key < 'tv:download-proof:v1:'||j.id||':'||j.execution_generation||':'||d.torrent_id||';'
      WHERE a.target_id=${scope.targetId} AND d.torrent_id=${torrentId} ORDER BY a.job_id,source_json LIMIT 32 OFFSET ${offset}`);
    for (let offset = 0; ; offset += 32) {
      let count = 0;
      for (const row of query(offset)) { count++; yield row; }
      if (count < 32) return;
    }
  }
}
