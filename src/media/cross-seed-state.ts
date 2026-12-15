import { videoMembership } from "../db/lifecycle/video-members";
import { publicationSql } from "../db/lifecycle/publication-reads";
import { bookEdges, videoTransfers, videoTransferSource, hasOtherOwner } from "../db/lifecycle/transfer-links";
import { videoHistory } from "../db/lifecycle/video-attempts";
import { videoVersionHistory, videoVersionKeys } from "../db/lifecycle/video-versions";
import { FileInventory, inventoryScopeSchema, isBookFormat } from "./file-inventory";
import { formatJobs, managedRoots } from "./formats";
import { createHash } from "node:crypto";
import type { Database } from "bun:sqlite";
import { z } from "zod";
import type { TorrentRef } from "./torrent-client";
import type { TorrentRecord } from "./torrent-records-schema";
import type { DownloadLocation } from "./torrent-client";
import { immediateTransaction } from "../db-transaction";
import { usesLifecycle } from "../db/lifecycle/installation";
import { InventoryStore } from "@podible/lifecycle/store";
import { RegistrationJournal } from "@podible/lifecycle/registration";
import { torrentReads, torrentSql } from "../db/lifecycle/transfers";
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
export const crossSeedCommandSchema = z.object({
  operationId: z.string().uuid(), scope: crossSeedScopeSchema, releaseId: id.optional(),
  selectionCopyId: z.string().uuid().optional(),
  policy: crossSeedPolicySchema.default(() => crossSeedPolicySchema.parse({})),
}).strict().refine(command => Number(command.releaseId !== undefined) + Number(command.selectionCopyId !== undefined) === 1,
  "Provide exactly one retained release or server-owned selected copy");
export type CrossSeedCommand = z.infer<typeof crossSeedCommandSchema>;
export type CrossSeedOutcome = {
  kind: "seeding" | "skipped" | "unsupported" | "stalled" | "incompatible";
  reason: string; at: string; torrentId?: number; infoHash?: string;
  reusedBytes?: number; downloadedBytes?: number; totalBytes?: number;
  /** Verified payload accounting, not network counters (which include retries/overhead). */
  accountingVersion?: 1; sidecarDownloadBytes?: number; contentRepairBytes?: number;
  contentFileCount?: number;
  planId?: string; verification?: "assumed" | "verified";
};
export const crossSeedOrigins = ["acquisition-search", "rss", "autobrr", "backfill-history", "backfill-search", "manual"] as const;
export const crossSeedOriginSchema = z.enum(crossSeedOrigins);
export type CrossSeedOrigin = z.infer<typeof crossSeedOriginSchema>;
export type CrossSeedReceipt = { command: CrossSeedCommand; commandHash: string; jobId: number; createdAt: string;
  offerKey?: string; inventoryRevision?: string;
  origin?: CrossSeedOrigin; feedReleaseId?: number; outcome?: CrossSeedOutcome };
export function crossSeedOrigin(receipt: CrossSeedReceipt): CrossSeedOrigin | "unknown" {
  const origin = crossSeedOriginSchema.safeParse(receipt.origin);
  return origin.success ? origin.data : receipt.command.selectionCopyId ? "acquisition-search" : "unknown";
}
const prefix = "cross-seed:operation:";
const optimisticPrefix = "cross-seed:optimistic:";
const layoutCoveragePrefix = "cross-seed:layout-coverage:";
const hashSchema = z.string().regex(/^[a-f0-9]{40}$/), planIdSchema = z.string().regex(/^[a-f0-9]{64}$/);
export type OptimisticRegistration = {
  operationId: string; planId: string; ref: TorrentRef; location: DownloadLocation; plan: ReusePlan;
  torrentId: number; status: "monitoring" | "removing" | "removed"; recordedAt: string;
};
export const optimisticRegistrationFits = (input: { planId: string; ref: TorrentRef; location: DownloadLocation; plan: ReusePlan }) =>
  Buffer.byteLength(JSON.stringify(input)) <= 32 * 1024 * 1024;
export const crossSeedStateKey = (id: string) => prefix + z.string().uuid().parse(id);
export const crossSeedRegistrationKey = (ref: TorrentRef) => "cross-seed:registration:" + createHash("sha256").update(JSON.stringify([ref.clientId, ref.nativeId])).digest("hex");
export const crossSeedCommandHash = (command: CrossSeedCommand) => createHash("sha256").update(JSON.stringify(crossSeedCommandSchema.parse(command))).digest("hex");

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
  private save(key: string, value: unknown) {
    this.db.query(`INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,?)
      ON CONFLICT(key) DO UPDATE SET value_json=excluded.value_json,updated_at=excluded.updated_at`)
      .run(key, JSON.stringify(value), new Date().toISOString());
  }
  recordOutcome(receipt: CrossSeedReceipt, outcome: CrossSeedOutcome, sourceIds: string[]) {
    immediateTransaction(this.db, this.beforeWrite, () => {
      if (outcome.kind === "seeding" && usesLifecycle(this.db)) {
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
        new InventoryStore(this.db).recordSeed("torrent:" + outcome.torrentId,outcome.torrentId,operation,outcome.at,seedFiles(sourceIds));
      } else if (outcome.kind === "seeding" && outcome.torrentId !== undefined && sourceIds.length) {
        this.db.query(`INSERT OR IGNORE INTO cross_seed_file_history(source_id,torrent_id,operation_id,seeded_at)
          SELECT value,?,?,? FROM json_each(?)`)
          .run(outcome.torrentId, receipt.command.operationId, outcome.at, JSON.stringify(sourceIds));
      }
      // A feed may have identified a saved search copy while the worker was busy.
      const current = this.receipt(receipt.command.operationId);
      this.save(crossSeedStateKey(receipt.command.operationId), { ...(current ?? receipt), outcome });
    });
  }
  isIncompatible(candidateHash: string, planId: string): boolean {
    hashSchema.parse(candidateHash); planIdSchema.parse(planId);
    return !!this.db.query("SELECT 1 FROM app_state WHERE key=?")
      .get("cross-seed:incompatible:" + reuseDigest([candidateHash, planId]));
  }
  markIncompatible(candidateHash: string, planId: string, reason: string, operationId: string): void {
    hashSchema.parse(candidateHash); planIdSchema.parse(planId); z.string().trim().min(1).max(500).parse(reason);
    immediateTransaction(this.db, this.beforeWrite, () => {
      const registration = this.optimisticRegistration(operationId);
      if (!registration || registration.ref.nativeId!==candidateHash || registration.planId!==planId ||
          !this.ownsOptimisticRegistration(operationId)) throw new Error("Optimistic removal ownership changed");
      new RegistrationJournal(this.db).beginSeedRemoval(seedRef(registration.ref),operationId);
      if (registration.status==="removing" && this.isIncompatible(candidateHash,planId)) return;
      const at = new Date().toISOString();
      this.save("cross-seed:incompatible:" + reuseDigest([candidateHash, planId]), { candidateHash, planId, reason, at });
      this.save(optimisticPrefix + operationId, { ...registration, status: "removing" });
      const receipt = this.receipt(operationId)!;
      this.save(crossSeedStateKey(operationId), { ...receipt, outcome: {
        ...receipt.outcome, kind: "incompatible", reason, at, planId, verification: "assumed",
        torrentId: registration.torrentId, infoHash: candidateHash
      } });
    });
  }
  recordOptimistic(operationId: string, input: { planId: string; ref: TorrentRef; location: DownloadLocation; plan: ReusePlan }): void {
    z.string().uuid().parse(operationId); planIdSchema.parse(input.planId); hashSchema.parse(input.ref.nativeId);
    if (input.planId !== input.plan.id || input.plan.candidate.identity.v1 !== input.ref.nativeId ||
      input.plan.files.length !== input.plan.candidate.files.length || !input.plan.files.length ||
      input.plan.files.some((file, index) => !file.source || file.source.size !== file.size ||
        file.candidatePath !== input.plan.candidate.files[index]!.path || file.size !== input.plan.candidate.files[index]!.size) ||
      !optimisticRegistrationFits(input)) throw new Error("Optimistic registration needs a bounded fully mapped plan");
    immediateTransaction(this.db, this.beforeWrite, () => {
      const receipt = this.receipt(operationId);
      const record = new TorrentRecordsRepo(this.db).get(input.ref.clientId, input.ref.nativeId);
      if (!receipt || !record || this.registrationOwner(input.ref) !== operationId || this.owns(receipt.command.scope, input.ref.clientId, input.ref.nativeId) ||
        reuseDigest(JSON.parse(record.location_json)) !== reuseDigest(input.location)) throw new Error("Optimistic registration is not exclusively owned");
      const previous = this.optimisticRegistration(operationId);
      if (previous) {
        if (reuseDigest({ ...previous, status: "monitoring", recordedAt: "" }) !== reuseDigest({ ...input,
          operationId, torrentId: record.id, status: "monitoring", recordedAt: "" })) throw new Error("Optimistic registration intent changed");
        return;
      }
      // Protect adopted bytes during the wait for the first client observation.
      if (usesLifecycle(this.db)) new InventoryStore(this.db).recordSeed("torrent:" + record.id,record.id,
        operationId,null,seedFiles(sourceFiles(input.plan)));
      this.save(optimisticPrefix + operationId, { ...input, operationId, torrentId: record.id,
        status: this.isIncompatible(input.ref.nativeId, input.planId) ? "removing" : "monitoring", recordedAt: new Date().toISOString() });
    });
  }
  optimisticRegistration(operationId: string): OptimisticRegistration | null {
    z.string().uuid().parse(operationId);
    const row = this.db.query("SELECT value_json FROM app_state WHERE key=?").get(optimisticPrefix + operationId) as { value_json: string } | null;
    return row ? JSON.parse(row.value_json) : null;
  }
  optimisticRegistrations(limit = 25, afterOperationId = ""): OptimisticRegistration[] {
    z.number().int().min(1).max(25).parse(limit);
    if (afterOperationId) z.string().uuid().parse(afterOperationId);
    return (this.db.query(`SELECT value_json FROM app_state WHERE key>? AND key<?
      AND json_extract(value_json,'$.status')!='removed' ORDER BY key LIMIT ?`)
      .all(optimisticPrefix + afterOperationId, optimisticPrefix + "~", limit) as { value_json: string }[]).map(row => JSON.parse(row.value_json));
  }
  ownsOptimisticRegistration(operationId: string): boolean {
    const registration = this.optimisticRegistration(operationId);
    if (!registration || registration.status === "removed" || this.registrationOwner(registration.ref) !== operationId) return false;
    const row = new TorrentRecordsRepo(this.db).byId(registration.torrentId);
    const receipt = this.receipt(operationId);
    if (!row || !receipt) return false;
    const { rootId } = formatJobs[receipt.command.scope.media];
    if (registration.location.rootId !== rootId || row.backend !== "transmission" || row.ownership_tag !== managedRoots[rootId].label ||
      row.client_id !== registration.ref.clientId || row.native_id !== registration.ref.nativeId ||
      reuseDigest(JSON.parse(row.location_json)) !== reuseDigest(registration.location)) return false;
    return new RegistrationJournal(this.db).canRemoveSeed(seedRef(registration.ref),operationId) &&
      !hasOtherOwner(this.db,registration.torrentId,operationId);
  }
  completeOptimisticRemoval(operationId: string): void {
    immediateTransaction(this.db, this.beforeWrite, () => {
      const registration = this.optimisticRegistration(operationId);
      if (!registration || registration.status === "removed") return;
      if (registration.status !== "removing" || !this.isIncompatible(registration.ref.nativeId, registration.planId) ||
        this.registrationOwner(registration.ref) !== operationId) throw new Error("Optimistic removal ownership changed");
      const { shared, records, keys } = torrentReads(this.db);
      const row = this.db.query<TorrentRecord,[number]>(`SELECT * FROM ${records} WHERE id=?`).get(registration.torrentId);
      if (!row || row.client_id !== registration.ref.clientId || row.native_id !== registration.ref.nativeId ||
        reuseDigest(JSON.parse(row.location_json)) !== reuseDigest(registration.location)) throw new Error("Optimistic removal registry changed");
      if (hasOtherOwner(this.db,registration.torrentId,operationId))
        throw new Error("Primary torrent cannot be removed by optimistic monitoring");
      new RegistrationJournal(this.db).finishSeedRemoval(seedRef(registration.ref),operationId);
      if (shared)
        new InventoryStore(this.db).retractSeed("torrent:" + registration.torrentId,operationId);
      else this.db.query("DELETE FROM cross_seed_file_history WHERE operation_id=? AND torrent_id=?")
        .run(operationId,registration.torrentId);
      this.db.query(`DELETE FROM ${keys} WHERE id=?`).run(registration.torrentId);
      this.db.query("DELETE FROM app_state WHERE key=?").run(crossSeedRegistrationKey(registration.ref));
      this.save(optimisticPrefix + operationId, { ...registration, status: "removed" });
    });
  }
  registrationOwner(ref: TorrentRef): string | null {
    const row = this.db.query("SELECT value_json FROM app_state WHERE key=?").get(crossSeedRegistrationKey(ref)) as { value_json: string } | null;
    return row ? z.object({ operationId: z.string().uuid() }).parse(JSON.parse(row.value_json)).operationId : null;
  }
  receipt(operationId: string): CrossSeedReceipt | null {
    const row = this.db.query("SELECT value_json FROM app_state WHERE key=?").get(crossSeedStateKey(operationId)) as { value_json: string } | null;
    return row ? JSON.parse(row.value_json) : null;
  }
  attemptsForOffer(scope: CrossSeedScope, offerKey: string): CrossSeedReceipt[] {
    return this.db.query<{ value_json:string },[string,string,number]>(`SELECT value_json FROM app_state
      WHERE key>='cross-seed:operation:' AND key<'cross-seed:operation:~'
      AND json_extract(value_json,'$.offerKey')=?
      AND json_extract(value_json,'$.command.scope.media')=?
      AND json_extract(value_json,'$.command.scope.targetId')=?
      ORDER BY json_extract(value_json,'$.jobId') DESC`).all(offerKey, scope.media, scope.targetId)
      .map(row => JSON.parse(row.value_json));
  }
  hasRegistration(receipt: CrossSeedReceipt): boolean {
    if (receipt.outcome?.torrentId === undefined) return false;
    const ref = new TorrentRecordsRepo(this.db).byId(receipt.outcome.torrentId);
    return !!ref && this.registrationOwner({ clientId: ref.client_id, nativeId: ref.native_id }) === receipt.command.operationId;
  }
  receipts(limit = 25): CrossSeedReceipt[] {
    z.number().int().min(1).max(100).parse(limit);
    return (this.db.query("SELECT value_json FROM app_state WHERE key>=? AND key<? ORDER BY updated_at DESC,key LIMIT ?")
      .all(prefix, prefix + "~", limit) as { value_json: string }[]).map(row => JSON.parse(row.value_json));
  }
  tvLayoutCoverageCandidates(after: string, limit: number) {
    return this.db.query<TvLayoutCoverageCandidate, [string, number]>(`
      SELECT json_extract(op.value_json,'$.command.operationId') AS operationId,t.id AS torrentId,
        t.client_id AS clientId,t.native_id AS nativeId,t.location_json AS locationJson
      FROM app_state op
      JOIN ${torrentReads(this.db).records} t ON t.id=json_extract(op.value_json,'$.outcome.torrentId') AND t.ownership_tag='Podible TV'
      LEFT JOIN app_state p ON p.key='cross-seed:optimistic:' || json_extract(op.value_json,'$.command.operationId')
      LEFT JOIN app_state c ON c.key='cross-seed:layout-coverage:' || json_extract(op.value_json,'$.command.operationId')
        AND json_extract(c.value_json,'$.torrentId')=t.id AND json_extract(c.value_json,'$.locationJson')=t.location_json
      WHERE op.key>? AND op.key<'cross-seed:operation:~'
        AND json_extract(op.value_json,'$.command.scope.media')='tv'
        AND json_extract(op.value_json,'$.outcome.kind')='seeding' AND p.key IS NULL AND c.key IS NULL
      ORDER BY op.key LIMIT ?`).all(prefix + after, limit);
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
      this.save(layoutCoveragePrefix + operationId, { torrentId, locationJson, relativePaths });
    });
  }
  showRegistrations(entryId: number) {
    const members = videoMembership(this.db);
    const { tvPolicies } = publicationSql(members.shared);
    const rows = this.db.query<{
      title: string | null; provider: string | null; jobId: number; registered: 0 | 1;
      reusedBytes: number | null; episodeIds: string | null;
    }, { $entryId: number }>(`
      WITH operations AS MATERIALIZED (
        SELECT op.*,t.id AS torrent_id,t.location_json,
          row_number() OVER (PARTITION BY t.id IS NOT NULL ORDER BY op.updated_at DESC,op.key) AS position
        FROM app_state op
        LEFT JOIN ${torrentSql(members.shared).records} t ON t.id=json_extract(op.value_json,'$.outcome.torrentId')
          AND t.ownership_tag='Podible TV'
        WHERE op.key>='cross-seed:operation:' AND op.key<'cross-seed:operation:~'
          AND json_extract(op.value_json,'$.command.scope.media')='tv'
          AND json_extract(op.value_json,'$.command.scope.targetId') IN (SELECT id FROM ${tvPolicies} WHERE entry_id=$entryId)
          AND (json_extract(op.value_json,'$.outcome.kind') IS NULL
            OR (json_extract(op.value_json,'$.outcome.kind')='seeding' AND t.id IS NOT NULL))
      ), show_files AS MATERIALIZED (
        SELECT DISTINCT m.file_id,m.episode_id,m.relative_path
        FROM ${members.files("tv")} m WHERE m.entry_id=$entryId
      ), members AS (
        SELECT op.key,m.episode_id
        FROM operations op
        JOIN app_state plan ON plan.key='cross-seed:optimistic:' || json_extract(op.value_json,'$.command.operationId')
          AND json_extract(plan.value_json,'$.torrentId')=op.torrent_id
          AND json_extract(plan.value_json,'$.status')='monitoring'
        CROSS JOIN json_each(plan.value_json,'$.plan.files') file
        CROSS JOIN show_files m ON m.file_id=json_extract(file.value,'$.source.id')
        WHERE op.torrent_id IS NOT NULL AND json_extract(file.value,'$.role')='content'
        UNION ALL
        SELECT op.key,m.episode_id
        FROM operations op
        JOIN app_state c ON c.key='cross-seed:layout-coverage:' || json_extract(op.value_json,'$.command.operationId')
          AND json_extract(c.value_json,'$.torrentId')=op.torrent_id
          AND json_extract(c.value_json,'$.locationJson')=op.location_json
        CROSS JOIN json_each(c.value_json,'$.relativePaths') member
        CROSS JOIN show_files m ON m.relative_path=member.value
      ), coverage AS (
        SELECT key,json_group_array(DISTINCT episode_id ORDER BY episode_id) AS episode_ids FROM members GROUP BY key
      )
      SELECT COALESCE(json_extract(copy.value_json,'$.offer.title'),json_extract(release.payload_json,'$.title')) AS title,
        COALESCE(json_extract(copy.value_json,'$.offer.provider'),json_extract(release.payload_json,'$.provider')) AS provider,
        json_extract(op.value_json,'$.jobId') AS jobId,op.torrent_id IS NOT NULL AS registered,
        json_extract(op.value_json,'$.outcome.reusedBytes') AS reusedBytes,coverage.episode_ids AS episodeIds
      FROM operations op
      LEFT JOIN coverage ON coverage.key=op.key
      LEFT JOIN release_inbox release ON release.id=json_extract(op.value_json,'$.command.releaseId')
      LEFT JOIN app_state copy ON copy.key='cross-seed:selected-copy:' || json_extract(op.value_json,'$.command.selectionCopyId')
      WHERE op.torrent_id IS NOT NULL OR op.position <= 50
      ORDER BY op.updated_at DESC,op.key`).all({ $entryId: entryId });
    return rows.map(row => ({ ...row, episodeIds: row.episodeIds ? JSON.parse(row.episodeIds) as number[] : [] }));
  }
  owns(scope: CrossSeedScope, clientId: string, nativeId: string): boolean {
    crossSeedScopeSchema.parse(scope);
    const { shared, records } = torrentReads(this.db);
    if (isBookFormat(scope.media)) return !!this.db.query(`SELECT 1 FROM ${records} t
      JOIN ${shared ? bookEdges : "book_torrent_bindings"} b ON b.torrent_id=t.id JOIN ${shared ? "book_offers" : "releases"} r ON r.id=b.release_id
      WHERE b.book_id=? AND r.book_id=b.book_id AND r.media_type=? AND t.client_id=? AND t.native_id=? LIMIT 1`)
      .get(scope.targetId, scope.media, clientId, nativeId);
    if (shared) return !!this.db.query(`SELECT 1 FROM lifecycle_transfers t
      JOIN lifecycle_acquisition_transfers x ON x.transfer_id=t.id
      JOIN ${scope.media}_attempt_keys d ON x.acquisition_id='${scope.media}:' || d.id
      WHERE d.target_id=? AND t.client_id=? AND t.native_id=? LIMIT 1`)
      .get(scope.targetId, clientId, nativeId);
    return !!this.db.query(`SELECT 1 FROM ${records} t
      JOIN ${videoTransferSource(shared)(scope.media)} d ON d.torrent_id=t.id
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
    const { shared, records } = torrentReads(this.db);
    const query = this.db.query<TorrentRecord, (number | string)[]>(book ? `SELECT DISTINCT t.* FROM ${records} t
      JOIN ${shared ? bookEdges : "book_torrent_bindings"} b ON b.torrent_id=t.id JOIN ${shared ? "book_offers" : "releases"} r ON r.id=b.release_id
      WHERE b.book_id=? AND r.book_id=b.book_id AND r.media_type=? AND t.id>? ORDER BY t.id LIMIT 128`
      : `SELECT DISTINCT t.* FROM ${records} t
      JOIN ${videoTransferSource(shared)(media)} d ON d.torrent_id=t.id
      WHERE d.target_id=? AND t.id>? ORDER BY t.id LIMIT 128`);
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
      const { shared, records } = torrentReads(this.db);
      const owner = this.db.query<{ id: number; generation: number }, [number, number, string, string, string]>(`
        SELECT t.id,j.execution_generation generation FROM jobs j
        JOIN ${videoHistory(this.db,"tv").attempts} a ON a.job_id=j.id JOIN ${videoTransferSource(shared)("tv")} d ON d.acquisition_id=a.id
        JOIN ${records} t ON d.torrent_id=t.id WHERE j.id=? AND j.type='tv_acquire' AND a.id=?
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
      FROM ${videoTransfers(this.db,"tv")} d JOIN ${videoHistory(this.db,"tv").attempts} a ON a.id=d.acquisition_id
      LEFT JOIN ${videoVersionHistory(this.db,"tv")} h ON h.acquisition_id=a.id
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
