import { auditProposal, type DeletionAuditInput } from "@podible/engine/retention";
import { isVideoExtension } from "@podible/video/containers";
import { promises as fs } from "node:fs";
import path from "node:path";
import { z } from "zod";
import type { BooksRepo } from "../repo";
import { assertVideoStorage } from "../media/video-storage";
import { defaultMovieSettings } from "../movies/settings";
import { observeIndependentSeeds, movieSeeds, type SeedReader } from "./retention-seeds";
import { inspectRetentionFile } from "./retention-filesystem";
import {
  auditDeletion, recoveryDecision, validateResourceKey,
  type ActualPresence, type DeletionFileEvidence, type ResourceKey,
  type RetentionResource,
} from "./retention";

type IntentRepo = Pick<BooksRepo, "retention" | "transaction">;

/** Call only for explicit user request/re-request, inside the request/outbox transaction. */
export function ensurePresentIntent(repo: IntentRepo, key: ResourceKey, reason: string): RetentionResource {
  return repo.transaction(() => repo.retention.request(key, {
    expectedRevision: repo.retention.get(key)?.revision ?? 0, reason,
  }));
}

/** Intent gate only: absence, demand, acquisition deduplication and fencing remain caller duties. */
export function allowRecovery(repo: Pick<BooksRepo, "retention">, key: ResourceKey): boolean {
  return repo.retention.get(key)?.desiredPresence === "present";
}

const count = z.number().int().nonnegative().safe();
const presence = z.enum(["present", "missing", "unknown"]);
const recovery = z.object({ action: z.enum(["recover", "none", "inspect"]), reason: z.string() });
const keySchema = z.object({ namespace: z.literal("movie-target"), id: z.string().regex(/^[1-9]\d*$/)
  .refine((id) => Number.isSafeInteger(Number(id)), "Invalid movie target ID") }).strict();
export const retentionAuditParamsSchema = keySchema;
export const retentionStatusParamsSchema = z.object({
  afterTargetId: count.default(0), limit: z.number().int().min(1).max(100).default(20),
}).strict();
const fileSchema = z.object({
  id: z.string(), relativePath: z.string(), presence,
  ownership: z.enum(["verified-owned", "unknown"]),
  physicalId: z.string().nullable(), linkCount: count.nullable(),
  databaseReferences: count, references: z.enum(["verified-unshared", "shared", "unknown"]),
  allocatedBytes: count.nullable(), verifiedReclaimableBytes: count.nullable(),
  mtimeNs: z.string().nullable(), ctimeNs: z.string().nullable(),
  reasons: z.array(z.string()),
});
export const retentionResourceDetailSchema = z.object({
  key: keySchema, title: z.string(), targetId: count,
  mode: z.literal("audit-only"), scope: z.literal("canonical-movie-objects-only"),
  deletionSupported: z.literal(false), observedAt: z.string(),
  storedIntent: z.object({
    desiredPresence: z.enum(["present", "evicted"]), actualPresence: presence,
    revision: count, updatedAt: z.string(),
  }).nullable(),
  observation: z.object({ presence, reasons: z.array(z.string()) }),
  displayState: z.enum(["present", "missing", "intentional-absence", "eviction-intent-only", "unknown"]),
  desiredRecovery: recovery, recoveryAllowedByIntent: z.boolean(),
  files: z.array(fileSchema), activeAcquisitions: count.nullable(),
  watch: z.object({ state: z.enum(["watched", "unwatched", "unknown"]), coverage: z.enum(["global-all-users", "unknown"]), reason: z.string(),
    playCount: count.nullable(), lastViewedAt: z.string().nullable(), activePlayback: z.enum(["active", "none", "unknown"]) }),
  seeding: z.object({
    state: z.enum(["verified-independent-seed-store", "last-copy-or-unknown"]), reason: z.string(),
    obligations: z.array(z.object({
      id: z.string(), remainingSeedableCopies: count.nullable(), verifiedSecondsSeeded: count.nullable(),
      requiredSecondsSeeded: count.nullable(), otherRequirements: z.literal("unknown"),
    })),
  }),
  verifiedReclaimableBytes: count.nullable(),
  audit: z.object({
    eligible: z.boolean(), summary: z.string(), reclaimableBytes: count,
    blockers: z.array(z.object({ code: z.string(), message: z.string() })), desiredRecovery: recovery,
  }),
});
export const retentionStatusSchema = z.object({
  mode: z.literal("audit-only"), deletionSupported: z.literal(false),
  supportedNamespaces: z.array(z.literal("movie-target")), unsupportedNamespaces: z.array(z.string()),
  resources: z.array(retentionResourceDetailSchema), nextAfterTargetId: count.nullable(),
});
export type RetentionResourceDetail = z.infer<typeof retentionResourceDetailSchema>;
type FileDetail = RetentionResourceDetail["files"][number];
export type PhysicalFile = {
  id?: string;
  canonicalPath: string; device: string; inode: string; sizeBytes: number;
  allocatedBytes: number; linkCount: number; ctimeNs: string; mtimeNs: string; sha256?: string;
};
export type RetentionServiceAdapters = {
  /** Trusted server-side adapter; GET Plex global history using the supplied shared movie credentials. */
  watchHistory?: (input: {
    tmdbId: number; imdbId: string | null; plexUrl: string; plexToken: string; plexSectionId: string;
  }) => Promise<{ state: "watched" | "unwatched" | "unknown"; coverage: "global-all-users" | "owner-only" | "unknown";
    playCount?: number | null; lastViewedAt?: string | null; activePlayback?: "active" | "none" | "unknown" }>;
  /** Must account for clone/snapshot/allocation sharing. stat.blocks alone is NOT this evidence. */
  reclaimableAllocation?: (file: PhysicalFile) => Promise<number | null>;
  /** undefined uses the existing private identity; null explicitly leaves seed telemetry unknown. */
  transmission?: SeedReader | null;
};

const objectRowSchema = z.object({ id: z.string(), relative_path: z.string(), size_bytes: count });
type Inventory = ReturnType<BooksRepo["retentionInventory"]>;
const fingerprint = (snapshot: Inventory) => JSON.stringify([
  snapshot.target, snapshot.publicationConflict,
  snapshot.claims, snapshot.ownedVersionIds, snapshot.associations, snapshot.files, snapshot.bookReferences, ...snapshot.tables,
]);

function movieSettings(repo: BooksRepo) {
  // getSettings() creates a defaults row; audit reads must never initialize configuration.
  return repo.readSettings()?.movies ?? defaultMovieSettings();
}

async function viewReferences(root: string, contentId: string): Promise<Set<string>> {
  const references = new Set<string>();
  let existing;
  try { existing = await fs.lstat(root); }
  catch (error) { if ((error as NodeJS.ErrnoException).code === "ENOENT") return references; throw error; }
  if (!existing.isDirectory() || (await fs.realpath(root)) !== root) throw new Error("View root is not canonical");
  let manifests = 0;
  for (const name of [".podible-view.json", ".podible-view-pending.json"]) {
    const file = await inspectRetentionFile(root, { relativePath: name });
    if (!file) continue;
    if (file.stat.size > 1024n * 1024n) throw new Error("View inventory exceeds read budget");
    const manifest = z.object({ contentId: z.string().uuid(), files: z.record(z.string(), z.array(z.string())) })
      .parse(JSON.parse(await fs.readFile(file.path, "utf8")));
    if (manifest.contentId !== contentId) throw new Error("View mount identity does not match");
    for (const paths of Object.values(manifest.files)) for (const relative of paths) references.add(relative);
    manifests++;
  }
  if (!manifests && (await fs.readdir(root)).length) throw new Error("View has no authoritative ownership inventory");
  return references;
}

export class RetentionResourceNotFoundError extends Error {}

export class RetentionService {
  constructor(private readonly repo: BooksRepo, private readonly adapters: RetentionServiceAdapters = {}) {}

  async status(input: { afterTargetId?: number; limit?: number } = {}): Promise<z.infer<typeof retentionStatusSchema>> {
    const params = retentionStatusParamsSchema.parse(input);
    const targets = this.repo.movies.targets().filter((target) => target.id > params.afterTargetId);
    const page = targets.slice(0, params.limit);
    const resources: RetentionResourceDetail[] = [];
    for (const target of page) resources.push(await this.audit({ namespace: "movie-target", id: String(target.id) }));
    return {
      mode: "audit-only", deletionSupported: false, supportedNamespaces: ["movie-target"],
      unsupportedNamespaces: ["tv-request", "book-manifestation"], resources,
      nextAfterTargetId: targets.length > page.length ? page.at(-1)!.id : null,
    };
  }

  async audit(rawKey: ResourceKey, options: { wholeResource?: boolean; now?: number } = {}): Promise<RetentionResourceDetail> {
    return this.inspect(rawKey, options, false);
  }

  // Execution proves the frozen seed set (including staged members) separately.
  async assertInventory(targetId: number) {
    const detail = await this.inspect({ namespace: "movie-target", id: String(targetId) }, { wholeResource: true }, true);
    if (detail.activeAcquisitions !== 0 || detail.files.some(file => file.presence === "unknown" ||
        (file.presence === "present" && file.references !== "verified-unshared")))
      throw new Error("Retention file or acquisition evidence changed");
  }

  private async inspect(rawKey: ResourceKey, options: { wholeResource?: boolean; now?: number }, inventoryOnly: boolean): Promise<RetentionResourceDetail> {
    validateResourceKey(rawKey);
    const key = retentionAuditParamsSchema.parse(rawKey);
    const targetId = Number(key.id);
    if (!Number.isSafeInteger(targetId)) throw new TypeError("Invalid movie target ID");
    const target = this.repo.movies.target(targetId);
    const movie = target && this.repo.movies.movie(target.movie_id);
    if (!target || !movie) throw new RetentionResourceNotFoundError("Movie target not found");
    const stored = this.repo.retention.get(key);
    const settings = movieSettings(this.repo);
    const reasons: string[] = [];
    const contentRoot = path.join(settings.managedRoot, "objects");
    const inventory = () => this.repo.retentionInventory(targetId, contentRoot);
    let snapshot: Inventory | null = null;
    try { snapshot = inventory(); } catch { reasons.push("Database reference inventory is incomplete or exceeds the bounded read budget."); }
    const tables = snapshot?.tables;
    const versionIds = new Set(snapshot?.ownedVersionIds);
    const ownsSelected = target.active_version_id === null || versionIds.has(target.active_version_id);
    if (target.active_version_id !== null) versionIds.add(target.active_version_id);
    const associations = snapshot?.associations ?? [];
    const fileIds = new Set(associations.filter((a) => versionIds.has(a.version_id)).map((a) => a.file_id));
    const objectRows = snapshot?.files ?? [];
    if (fileIds.size !== objectRows.length) reasons.push("Canonical object records are missing from the database inventory.");
    let mountVerified = false;
    let contentId: string | null = null;
    let views: Set<string> | null = null;
    try {
      if (!path.isAbsolute(settings.managedRoot) || (await fs.realpath(settings.managedRoot)) !== settings.managedRoot)
        throw new Error("Managed root is not canonical");
      await assertVideoStorage(this.repo, contentRoot);
      mountVerified = true;
      const marker = z.object({ id: z.string().uuid() }).parse(JSON.parse(await fs.readFile(path.join(contentRoot, ".podible-content.json"), "utf8")));
      contentId = marker.id;
      try { views = await viewReferences(path.join(settings.managedRoot, "views", "plex", "movies"), marker.id); }
      catch { reasons.push("Published view references could not be verified."); }
    } catch { reasons.push("Owned movie mount is unavailable, replaced, uninitialized, or noncanonical; this is an inspection error, not verified absence."); }
    const files: FileDetail[] = [];
    const physical = new Map<string, PhysicalFile>();
    for (const raw of objectRows) {
      const parsed = objectRowSchema.safeParse(raw);
      const detail: FileDetail = {
        id: String(raw.id), relativePath: typeof raw.relative_path === "string" ? raw.relative_path : "",
        presence: "unknown", ownership: "unknown", physicalId: null, linkCount: null,
        databaseReferences: tables ? [...tables.values()].reduce((total, rows) => total +
          rows.filter((row) => row.file_id === raw.id).length,
          associations.filter(row => row.file_id === raw.id).length) : 0,
        references: "unknown", allocatedBytes: null, verifiedReclaimableBytes: null, mtimeNs: null, ctimeNs: null, reasons: [],
      };
      files.push(detail);
      if (!mountVerified || !parsed.success) { detail.reasons.push("Owned mount or canonical database object is unverified."); continue; }
      const file = parsed.data;
      const extension = path.extname(file.relative_path);
      if (!z.string().uuid().safeParse(file.id).success ||
          !isVideoExtension(extension) ||
          file.relative_path !== `files/${file.id.slice(0, 2)}/${file.id}${extension}`) {
        detail.reasons.push("Database path does not match the owned canonical object layout; no filesystem lookup was attempted."); continue;
      }
      try {
        const found = await inspectRetentionFile(contentRoot, { relativePath: file.relative_path });
        detail.ownership = "verified-owned";
        if (!found) { detail.presence = "missing"; detail.reasons.push("Pinned mount is present but the expected canonical object is missing."); continue; }
        if (found.stat.size !== BigInt(file.size_bytes)) throw new Error("Canonical size changed");
        const actual: PhysicalFile = {
          id: file.id, canonicalPath: found.path, device: String(found.stat.dev), inode: String(found.stat.ino),
          sizeBytes: file.size_bytes, allocatedBytes: Number(found.stat.blocks * 512n), linkCount: Number(found.stat.nlink),
          ctimeNs: String(found.stat.ctimeNs), mtimeNs: String(found.stat.mtimeNs),
        };
        if (!count.safeParse(actual.allocatedBytes).success || !count.safeParse(actual.linkCount).success) throw new Error("Unsafe allocation counters");
        physical.set(file.id, actual);
        detail.presence = "present"; detail.physicalId = `${actual.device}:${actual.inode}`;
        detail.allocatedBytes = actual.allocatedBytes; detail.linkCount = actual.linkCount;
        detail.mtimeNs = actual.mtimeNs; detail.ctimeNs = actual.ctimeNs;
        let shared = actual.linkCount !== 1 || (options.wholeResource
          ? associations.some((association) => association.file_id === file.id && !versionIds.has(association.version_id))
          : detail.databaseReferences !== 1 || Boolean(views?.has(file.relative_path)));
        for (const rows of tables!.values()) {
          if (rows.some((row) => row.file_id === file.id)) shared = true;
        }
        if (snapshot!.publicationConflict) shared = true;
        if (snapshot!.bookReferences.some((row) => row.path === actual.canonicalPath ||
            row.identity_path === actual.canonicalPath || row.source_path === actual.canonicalPath)) shared = true;
        detail.references = shared ? "shared" : views === null ? "unknown" : "verified-unshared";
        if (shared) {
          detail.reasons.push("Database or published view references, or multiple inode links, prevent a verified-unshared removal set.");
          // At most one name per candidate can be removed. More links prove a surviving inode;
          // logical references and symlinks alone say nothing about allocation freed.
          if (actual.linkCount > fileIds.size) {
            detail.verifiedReclaimableBytes = 0;
            detail.reasons.push("An inode link must survive even if every canonical candidate is unlinked; no allocation would be freed.");
          }
        }
        else if (detail.references === "verified-unshared" && this.adapters.reclaimableAllocation) {
          const verified = await this.adapters.reclaimableAllocation({ ...actual });
          if (verified !== null && count.safeParse(verified).success && verified <= actual.allocatedBytes)
            detail.verifiedReclaimableBytes = verified;
        }
        if (detail.verifiedReclaimableBytes === null)
          detail.reasons.push("Allocated blocks are not verified reclaimable bytes; filesystem clone/snapshot sharing is unknown.");
      } catch {
        detail.presence = "unknown"; detail.ownership = "unknown"; detail.references = "unknown";
        detail.verifiedReclaimableBytes = null;
        detail.reasons.push("Canonical object inspection failed or identity/size changed; not verified missing.");
      }
    }
    const requiredIds = new Set(associations.filter(a => a.version_id === target.active_version_id).map(a => a.file_id));
    if (options.wholeResource) {
      const retired = new Set([...this.repo.retention.retiredFileIds(targetId),
        ...this.repo.contentLoss.fileIds({ namespace: "movie-target", id: String(targetId) })]);
      for (let index = files.length - 1; index >= 0; index--)
        if (files[index]!.presence === "missing" && retired.has(files[index]!.id) && !requiredIds.has(files[index]!.id)) files.splice(index, 1);
    }
    let actualPresence: ActualPresence = "unknown";
    const required = files.filter((file) => requiredIds.has(file.id));
    if (mountVerified && tables && fileIds.size === objectRows.length) {
      if (options.wholeResource && ownsSelected && files.length) {
        actualPresence = files.some((file) => file.presence === "unknown") ? "unknown" : files.some((file) => file.presence === "missing") ? "missing" : "present";
      } else if (target.active_version_id === null) {
        const retired = stored?.desiredPresence === "evicted" && stored.actualPresence === "missing"
          ? new Set(this.repo.retention.retiredFileIds(targetId)) : new Set<string>();
        if (files.length && files.every((file) => file.presence === "missing" && retired.has(file.id))) actualPresence = "missing";
        else reasons.push("No selected canonical version; availability has not been established.");
      }
      else if (required.length && required.length === requiredIds.size) {
        if (required.some((file) => file.presence === "unknown")) reasons.push("At least one required object could not be inspected safely.");
        else actualPresence = required.some((file) => file.presence === "missing") ? "missing" : "present";
      } else reasons.push("Selected version has no complete canonical file manifest.");
    }
    const seeding: RetentionResourceDetail["seeding"] = inventoryOnly
      ? {state:"last-copy-or-unknown", reason:"Separate frozen inventory proof required.", obligations:[]}
      : await this.seedEvidence(targetId, settings.managedRoot, [...physical.values()]);
    const watch: RetentionResourceDetail["watch"] = { state: "unknown", coverage: "unknown", reason: "Global Plex history across users is unverified; owner viewCount is not all-user evidence.",
      playCount: null, lastViewedAt: null, activePlayback: "unknown" };
    if (!inventoryOnly && this.adapters.watchHistory) {
      try {
        const evidence = await this.adapters.watchHistory({ tmdbId: movie.tmdbId, imdbId: movie.imdbId,
          plexUrl: settings.plexUrl, plexToken: settings.plexToken, plexSectionId: settings.plexSectionId });
        if (evidence.coverage === "global-all-users" && ["watched", "unwatched", "unknown"].includes(evidence.state)) {
          watch.state = evidence.state; watch.coverage = "global-all-users";
          watch.playCount = evidence.playCount !== null && evidence.playCount !== undefined && count.safeParse(evidence.playCount).success ? evidence.playCount : null;
          watch.lastViewedAt = evidence.lastViewedAt && Number.isFinite(Date.parse(evidence.lastViewedAt)) ? evidence.lastViewedAt : null;
          watch.activePlayback = evidence.activePlayback ?? "unknown";
          watch.reason = "Server-side Plex global-history adapter supplied all-user coverage; no owner-only counters were used.";
        }
      } catch { watch.reason = "Global Plex history lookup failed; consumption remains unknown."; }
    }
    if (options.wholeResource && !ownsSelected) { actualPresence = "unknown"; reasons.push("Selected version does not belong to this movie target."); }
    let claims = snapshot?.claims ?? null;
    try {
      if (!mountVerified) throw new Error("Unverified mount");
      await assertVideoStorage(this.repo, contentRoot);
      for (const file of files) {
        if (file.ownership !== "verified-owned") continue;
        const current = await inspectRetentionFile(contentRoot, file);
        const expected = physical.get(file.id);
        if (file.presence === "missing" ? current !== null : !current || !expected ||
            String(current.stat.dev) !== expected.device || String(current.stat.ino) !== expected.inode ||
            current.stat.size !== BigInt(expected.sizeBytes) || String(current.stat.ctimeNs) !== expected.ctimeNs ||
            current.stat.nlink !== BigInt(expected.linkCount) || current.stat.blocks * 512n !== BigInt(expected.allocatedBytes))
          throw new Error("Canonical file changed across observation");
      }
      if (views !== null && JSON.stringify([...await viewReferences(path.join(settings.managedRoot, "views", "plex", "movies"), contentId!)].sort()) !==
          JSON.stringify([...views].sort())) throw new Error("Published view references changed");
      await assertVideoStorage(this.repo, contentRoot);
      if (JSON.stringify(movieSettings(this.repo)) !== JSON.stringify(settings) ||
          JSON.stringify(this.repo.retention.get(key)) !== JSON.stringify(stored) ||
          !snapshot || fingerprint(inventory()) !== fingerprint(snapshot)) throw new Error("Inventory changed");
    } catch {
      actualPresence = "unknown"; claims = null;
      for (const file of files) { file.presence = "unknown"; file.ownership = "unknown"; file.references = "unknown"; file.verifiedReclaimableBytes = null; }
      seeding.state = "last-copy-or-unknown";
      seeding.reason = "Mount/configuration/inventory changed; surviving seed-copy evidence must be collected again.";
      for (const obligation of seeding.obligations) obligation.remainingSeedableCopies = null;
      reasons.push("Mount, configuration, intent, or database inventory was not stable across this observation; retry inspection.");
    }
    const observed = stored ? { ...stored, actualPresence } : null;
    const evidence: DeletionFileEvidence[] = files.map((file) => ({
      fileId: file.physicalId ?? `unverified:${file.id}`, ownership: file.ownership,
      references: file.references, verifiedReclaimableBytes: file.verifiedReclaimableBytes,
    }));
    const input: DeletionAuditInput = { resource: observed, files: evidence, claims, watchState: watch.state,
      seeding: seeding.obligations.length ? { kind: "obligations", obligations: seeding.obligations } : { kind: "unknown" } };
    const audit = options.wholeResource ? auditProposal(input, { ...watch, history:[watch], now:options.now ?? Date.now() }) : auditDeletion(input);
    const verifiedBytes = files.length && files.every((file) => file.verifiedReclaimableBytes !== null)
      ? files.reduce((sum, file) => sum + file.verifiedReclaimableBytes!, 0) : null;
    return {
      key, targetId, title: movie.title, mode: "audit-only", scope: "canonical-movie-objects-only", deletionSupported: false,
      observedAt: new Date().toISOString(),
      storedIntent: stored ? { desiredPresence: stored.desiredPresence, actualPresence: stored.actualPresence, revision: stored.revision, updatedAt: stored.updatedAt } : null,
      observation: { presence: actualPresence, reasons },
      displayState: actualPresence === "unknown" ? "unknown" : stored?.desiredPresence === "evicted"
        ? actualPresence === "missing" ? "intentional-absence" : "eviction-intent-only" : actualPresence,
      desiredRecovery: recoveryDecision(observed), recoveryAllowedByIntent: stored?.desiredPresence === "present",
      files, activeAcquisitions: claims?.activeAcquisitions ?? null, watch, seeding,
      verifiedReclaimableBytes: verifiedBytes !== null && count.safeParse(verifiedBytes).success ? verifiedBytes : null, audit,
    };
  }

  async seedEvidence(targetId: number, root: string, objects: readonly PhysicalFile[]): Promise<RetentionResourceDetail["seeding"]> {
    const files = objects.map(object => ({ ...object,
      id: object.id ?? path.basename(object.canonicalPath, path.extname(object.canonicalPath)) }));
    let downloads: ReturnType<BooksRepo["retention"]["seedDownloads"]> = [];
    try {
      const ids = z.array(z.string().uuid()).parse(files.map(file => file.id));
      downloads = this.repo.retention.seedDownloads(targetId, ids);
    } catch { /* Unknown inventory cannot establish an independent copy. */ }
    const {state, obligations} = await observeIndependentSeeds(movieSeeds, {
      root, objects: files, transmission: this.adapters.transmission,
      downloads: downloads.map(d => ({id:d.id, clientId:d.client_id, nativeId:d.native_id, locationJson:d.location_json, fileIds:d.fileIds})),
    });
    return {
      state, obligations,
      reason: state === "verified-independent-seed-store"
        ? "Every canonical byte proof matches a fresh independently stored file in exact owned complete Transmission bindings. No seed-store files or registrations would be removed."
        : "Seed-store ownership, surviving independent copies, or history is unknown. Last-copy deletion remains blocked; tracker requirements are not inferred.",
    };
  }
}
