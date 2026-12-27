import type { LibraryStore } from "../db/library-store";
import type { MountRead } from "./recovery-filesystem";
import type { TvRepo } from "../tv/repo";
import type { RetentionRepo } from "./retention-repo";
import type { AppSettings } from "@podible/application/settings-schema";
import { lstat } from "node:fs/promises";
import { createHash } from "node:crypto";
import type { z } from "zod";
import path from "node:path";
import { tvViewEntries, tvRoots } from "../tv/publication";
import { configuredTvCatalog, type TvCatalog } from "../tv/catalog";
import { observeRecoveryMount, observeRecoveryView } from "./recovery-filesystem";
import { observeVideoFile } from "./video-storage";
import { freezeRemoval, observeObject, recheckObjects, unknownAllocation, verifiedAllocation, type PhysicalFile } from "./retention-filesystem";
import { assessRemoval } from "./retention";
import { verifiedUsage, pastRequestGrace } from "@podible/engine/retention";
import { createTvRetentionPlexReader, unknownTvRetentionWatch, type TvRetentionWatchInput, type TvRetentionWatch } from "./tv-retention-plex";
import { observeIndependentSeeds } from "./retention-seeds";
import type { RetentionAdapters } from "./retention-policy";
import {
  tvSeasonKey, tvRetentionSeasonSchema, tvRetentionPreviewParamsSchema, TV_RETENTION_MAX_EPISODES, TV_RETENTION_MAX_FILES,
  tvRetentionEvictParamsSchema, tvRetentionPlanSchema, type TvRetentionSeason, type TvRetentionInventory, type TvRetentionAudit,
  type TvRetentionSeedProof, TV_RETENTION_DEFAULT_HASH_BYTES, TV_RETENTION_DEFAULT_TIMEOUT_MS,
} from "./tv-retention-types";
import type { TvRetentionRepo } from "./tv-retention-repo";
import { retentionBlockers } from "@podible/engine/retention";
import { tvRetentionDemandHash } from "./tv-retention-query";

export type TvRetentionMembership = { complete: boolean; fullyAired: boolean; workKey: string; source: string; episodeKeys: string[] };
export type TvRetentionAdapters = Omit<RetentionAdapters,"watchHistory"> & {
  readInventory?: (scope: TvRetentionSeason) => TvRetentionInventory;
  membership?: (work: NonNullable<TvRetentionInventory["work"]>, scope: TvRetentionSeason) => Promise<TvRetentionMembership>;
  catalog?: Pick<TvCatalog, "resolve"> | null;
  watchHistory?: (input: TvRetentionWatchInput) => Promise<TvRetentionWatch>;
  maxHashBytes?: number; timeoutMs?: number;
  repository?: SeasonJournal;
  onHashBytes?: (file: string, bytes: number) => void;
};
const hash = (value: unknown) => createHash("sha256").update(JSON.stringify(value)).digest("hex");
export const seasonSeeds = {
  rootId: "tv", label: "Podible TV", maxBindings: 20, maxObjects: TV_RETENTION_MAX_FILES,
  obligationId: (d: TvRetentionInventory["downloads"][number]) => hash([d.id, d.clientId, d.nativeId]),
} as const;

export function seasonBudget(adapters: TvRetentionAdapters) {
  return {
    remainingBytes: Math.max(0, Math.min(TV_RETENTION_DEFAULT_HASH_BYTES, adapters.maxHashBytes ?? TV_RETENTION_DEFAULT_HASH_BYTES)),
    deadline: performance.now() + Math.max(1, Math.min(120_000, adapters.timeoutMs ?? TV_RETENTION_DEFAULT_TIMEOUT_MS)),
    onBytesRead: adapters.onHashBytes,
  };
}

export function verifiedEpisodeHistory(watch: TvRetentionWatch, episodes: readonly {id:number; key:string}[], now:number) {
  return verifiedUsage({...watch, history:watch.episodes, now}) && watch.episodes.length === episodes.length &&
    new Set(watch.episodes.map(episode => episode.episodeId)).size === episodes.length &&
    episodes.every(episode => watch.episodes.some(watched => watched.episodeId === episode.id && watched.episodeKey === episode.key &&
      watched.state === "watched"));
}

export function exactSeason(membership: TvRetentionMembership, workKey:string, episodes: readonly {key:string}[]) {
  return membership.complete && membership.workKey === workKey && membership.episodeKeys.length === episodes.length &&
    new Set(membership.episodeKeys).size === episodes.length && episodes.every(episode => membership.episodeKeys.includes(episode.key));
}

export const readSeasonPlayback = createTvRetentionPlexReader();
const executionBlockers = [
  { code: "season-audit-incomplete", message: "Could not verify all requests for this season. No files will be removed." },
];

/** Explicit, bounded read-only audit. Passing evidence is never represented as removal permission. */
type SeasonJournal = Pick<TvRetentionRepo, "inventory" | "selected" | "eviction" | "queue" |
  "demandChanged" | "assert" | "withFence" | "restoreSelection">;
export type SeasonSnapshot = {
  digest: string;
  tv: Pick<AppSettings["tv"], "managedRoot" | "plexViewPath" | "plexSectionId">;
  resolve: TvCatalog["resolve"];
  history(input: Pick<TvRetentionWatchInput, "episodes" | "tvdbId">): Promise<TvRetentionWatch>;
};
type SeasonAudit = MountRead & Partial<Pick<LibraryStore, "schedule">> & {
  readSettings(): SeasonSnapshot | AppSettings | null;
  tvRetention: SeasonJournal;
  tv: Pick<TvRepo, "target" | "publicationViewRows">;
  retention: Pick<RetentionRepo, "get">;
};

export class TvRetentionService {
  constructor(private readonly repo: SeasonAudit, private readonly adapters: TvRetentionAdapters = {}) {}

  async preview(input: z.input<typeof tvRetentionPreviewParamsSchema>) {
    const params = tvRetentionPreviewParamsSchema.parse(input);
    const resources: TvRetentionAudit[] = [];
    for (const season of params.seasons) resources.push(await this.audit(season));
    return { mode: "audit-only" as const, removalSupported: resources.some((resource) => resource.removalSupported), resources };
  }

  repository(): SeasonJournal {
    return this.adapters.repository ?? this.repo.tvRetention;
  }

  private inventory(scope: TvRetentionSeason): TvRetentionInventory {
    if (this.adapters.readInventory) return this.adapters.readInventory(scope);
    return this.repository().inventory(scope);
  }

  async membership(work: NonNullable<TvRetentionInventory["work"]>, scope: TvRetentionSeason): Promise<TvRetentionMembership> {
    if (this.adapters.membership) return this.adapters.membership(work, scope);
    const settings = this.repo.readSettings();
    const catalog = this.adapters.catalog === undefined && settings ? ("digest" in settings ? settings : configuredTvCatalog(settings)) : this.adapters.catalog;
    if (!catalog || !work.tmdbId) throw new Error("Authoritative season membership unavailable");
    const entry = await catalog.resolve(work.tmdbId);
    if (entry.episodes.length > 5000 || entry.key !== work.key || entry.tvdbId !== work.tvdbId || entry.tmdbId !== work.tmdbId)
      throw new Error("Canonical work identity changed");
    const episodes = entry.episodes.filter((episode) => episode.numbering.some((n) => n.scheme === scope.scheme && n.season === scope.seasonNumber));
    if (episodes.some((episode) => episode.identity?.stability === "ephemeral" || episode.key.startsWith("ephemeral:")) ||
        new Set(episodes.map((episode) => episode.key)).size !== episodes.length) throw new Error("Unstable season identity");
    return { complete: episodes.length > 0 && episodes.length <= TV_RETENTION_MAX_EPISODES, workKey: entry.key,
      source: entry.source ?? entry.key, episodeKeys: episodes.map((episode) => episode.key),
      fullyAired: episodes.every((episode) => episode.airDate && Number.isFinite(Date.parse(episode.airDate)) && Date.parse(episode.airDate) <= (this.adapters.now?.() ?? Date.now())) };
  }

  async watch(work: NonNullable<TvRetentionInventory["work"]>, episodes: TvRetentionInventory["episodes"],
    settings: ReturnType<SeasonAudit["readSettings"]>, complete = true) {
    const input = { tvdbId: work.tvdbId ?? 0,
      episodes: episodes.map(({id,key}) => ({ id, key, providerId: /^tvdb:([1-9]\d*)$/.exec(key)?.[1] ?? "" })) };
    if (!complete) return unknownTvRetentionWatch(input);
    try {
      if (settings && "digest" in settings) return await settings.history(input);
      return await (this.adapters.watchHistory ?? readSeasonPlayback)({ ...input, plexUrl: settings?.movies.plexUrl ?? "",
        plexToken: settings?.movies.plexToken ?? "", plexSectionId: settings?.tv.plexSectionId ?? "" });
    }
    catch { return unknownTvRetentionWatch(input); }
  }

  async audit(input: z.input<typeof tvRetentionSeasonSchema>): Promise<TvRetentionAudit> {
    return (await this.inspect(tvRetentionSeasonSchema.parse(input))).audit;
  }

  private async inspect(season: TvRetentionSeason) {
    const now = this.adapters.now?.() ?? Date.now();
    const settings = this.repo.readSettings();
    const key = tvSeasonKey(season);
    const mount = observeRecoveryMount(this.repo, settings?.tv.managedRoot ?? "", "tv");
    const result: TvRetentionAudit = {
      key, season, title: `TV target ${season.targetId}`, workKey: null, mode: "audit-only", removalSupported: false, eligible: false,
      safetyEligible: false, revision: "0".repeat(64), observedAt: new Date(now).toISOString(), targetRevision: null, desiredPresence: "unknown",
      membership: { state: "unknown", source: "Unverified complete canonical season membership", wholeSeasonRequested: false, expectedEpisodeCount: null, episodeIds: [] },
      mount: { state: mount.state, reason: mount.reason }, watch: unknownTvRetentionWatch({ episodes: [] }), files: [],
      seeding: { state: "last-copy-or-unknown", obligations: [] }, verifiedReclaimableBytes: null, planReclaimableBytes: 0,
      blockers: [], executionBlockers: executionBlockers.map((blocker) => ({ ...blocker })),
    };
    const block = (code: string, message: string) => { if (!result.blockers.some((blocker) => blocker.code === code)) result.blockers.push({ code, message }); };
    let inventory: TvRetentionInventory | null = null;
    let membership: TvRetentionMembership | null = null;
    const physical = new Map<string,PhysicalFile>();
    const targetKey = { namespace: "tv-target", id: String(season.targetId) };
    let selected: ReturnType<TvRetentionRepo["selected"]> = [];
    let seedProofs: TvRetentionSeedProof[] = [];
    let intentRevision = 0;
    let baseline: string | null = null;
    const unchanged = () => hash([this.inventory(season), this.repo.readSettings(), this.repo.retention.get(targetKey),
      this.repo.retention.get(key), observeRecoveryMount(this.repo, mount.root, "tv").evidence]) === baseline;
    try {
      inventory = this.inventory(season);
      if (inventory.overflow || inventory.episodes.length > 50 || inventory.files.length > 20 || inventory.requests.length > 100 ||
          inventory.downloads.length > 20) throw new Error("Whole-season inventory exceeds bounds");
      if (!inventory.target || !inventory.work) { block("not-found", "Owned TV target not found."); throw new Error("Unknown target"); }
      result.title = inventory.work.title; result.workKey = inventory.work.key; result.targetRevision = inventory.target.revision;
      const targetIntent = this.repo.retention.get(targetKey), seasonIntent = this.repo.retention.get(key);
      intentRevision = seasonIntent?.revision ?? 0;
      selected = this.repository().selected(season.targetId, inventory.episodes);
      result.desiredPresence = seasonIntent?.desiredPresence ?? targetIntent?.desiredPresence ?? "unknown";
      baseline = hash([inventory, settings, targetIntent, seasonIntent, mount.evidence]);
      if (!targetIntent) block("intent-unknown", "No retained target intent; missing files do not establish season demand.");
      if (targetIntent?.desiredPresence === "evicted" || seasonIntent?.desiredPresence === "evicted") block("already-evicted", "Existing intentional absence is not permission for another removal.");
      if (mount.state !== "verified") block("mount-unavailable", mount.reason);
      if (!inventory.lossInventoryKnown) block("loss-inventory-unknown", "Content-loss tombstones cannot be verified; old lost files must not be treated as eviction candidates.");
      const episodes = inventory.episodes;
      const members = new Set(episodes.map((episode) => episode.id));
      if (!members.size || members.size !== episodes.length || new Set(episodes.map((episode) => episode.key)).size !== episodes.length)
        block("season-membership-unknown", "Season episode identities are missing or duplicated.");
      try {
        membership = await this.membership(inventory.work, season);
        result.membership.expectedEpisodeCount = membership.episodeKeys.length;
        if (!exactSeason(membership, inventory.work.key, episodes))
          block("season-membership-incomplete", "The entire current canonical season is not represented by exact persisted episode IDs; a subset is not a whole-season candidate.");
        else { result.membership.state = "complete"; result.membership.source = membership.source; }
        if (!membership.fullyAired || episodes.some((episode) => !episode.airDate || !Number.isFinite(Date.parse(episode.airDate)) || Date.parse(episode.airDate) > now))
          block("season-not-fully-aired", "Future or unknown air dates protect the whole season.");
      } catch { block("season-membership-unknown", "Fresh authoritative whole-season membership is unavailable; persisted requested episodes alone are not completeness proof."); }
      result.membership.episodeIds = episodes.map((episode) => episode.id);
      if (inventory.requests.length <= 20) {
        result.removalSupported = true; result.executionBlockers = [];
      }
      const activeRequests = inventory.requests.filter((request) => request.withdrawnAt === null);
      const requested = new Set(activeRequests.filter((request) => request.targetId === season.targetId).flatMap((request) => request.episodeIds));
      result.membership.wholeSeasonRequested = members.size > 0 && [...members].every((id) => requested.has(id));
      if (!result.membership.wholeSeasonRequested) block("partial-or-absent-season-demand", "Active original requests do not cover the entire season for this target.");
      const dates = [...activeRequests.map((request) => request.createdAt), ...(inventory.lastRequestedAt ? [inventory.lastRequestedAt] : [])];
      if (!pastRequestGrace(dates, now))
        block("fresh-or-unknown-request", "Fresh/unknown demand for any season episode or policy target protects the entire season for 30 days.");
      if ([...members].some((id) => !inventory!.selectedEpisodeIds.includes(id))) block("partial-season-selection", "Not every canonical season episode has selected owned content.");
      if (!inventory.files.length) block("no-files", "There is no complete selected canonical season file inventory.");
      const covered = new Set<number>();
      for (const file of inventory.files) {
        const observed = observeVideoFile(mount, file);
        const detail: TvRetentionAudit["files"][number] = { id: file.id, relativePath: file.relativePath, episodeIds: file.episodeIds,
          presence: observed.presence, ownership: observed.presence === "present" ? "verified-owned" : "unknown", references: file.references,
          lost: file.lost, ...unknownAllocation };
        result.files.push(detail);
        if (file.lost) block("content-loss", "A selected object has a recorded loss tombstone; it cannot be an eviction candidate even if its path reappears.");
        if (!file.episodeIds.length || file.episodeIds.some((id) => !members.has(id))) block("cross-season-file", "A selected file contains episodes outside this exact whole-season removal set.");
        for (const id of file.episodeIds) covered.add(id);
        if (observed.presence !== "present") { block("presence-unverified", "At least one required canonical object is missing, replaced, unsafe, or unverified."); continue; }
        const object = await observeObject(mount.contentRoot,detail,file.sizeBytes);
        if (!object || physical.has(file.id)) throw new Error("Canonical file changed or duplicated");
        physical.set(file.id,object);
        if (detail.linkCount !== 1 || detail.references !== "verified-unshared") block("shared-or-unverified-reference", "Cross-target/domain references or surviving inode links block whole-season removal.");
        detail.verifiedReclaimableBytes = await verifiedAllocation(object,this.adapters.reclaimableAllocation);
        if (detail.verifiedReclaimableBytes === null) block("allocation-unknown", "Actual reclaimable allocation is unknown; file length/blocks alone are not storage savings.");
      }
      if ([...members].some((id) => !covered.has(id))) block("partial-season-files", "The selected files do not cover every canonical season episode.");
      const noPriorBlockers = result.blockers.length === 0 && !retentionBlockers(inventory.claims).length;
      if (noPriorBlockers) result.seeding = await observeIndependentSeeds(seasonSeeds, { root: mount.root, objects: [...physical.values()], downloads: inventory.downloads,
        transmission: this.adapters.transmission, seedObservation: this.adapters.seedObservation,
        onVerifiedMembers: (proofs) => { seedProofs = proofs; },
        budget: seasonBudget(this.adapters) });
      // Playback is always observed after expensive seed hashing.
      result.watch = await this.watch(inventory.work, episodes, settings, result.membership.state === "complete");
      if (!verifiedEpisodeHistory(result.watch, episodes, now))
        block("whole-season-watch-unverified", "Every exact canonical episode needs retained global Plex history; owner counters or a watched subset cannot authorize the whole season.");
      if (result.seeding.state !== "verified-independent-seed-store") block("seed-safety-unverified", "Exact owned seed bindings and independent matching bytes for every object are unverified or exceed the proof budget; last-copy deletion remains blocked.");
      if (!unchanged()) throw new Error("Season inventory/intent/configuration/mount changed");
      await recheckObjects(mount.contentRoot,result.files,physical);
      const {audit, verifiedReclaimableBytes} = assessRemoval(result.files, {
        resource: targetIntent ? { ...targetIntent, actualPresence: "present" } : null,
        claims: inventory.claims, watchState: result.watch.state, seeding: { kind: "obligations", obligations: result.seeding.obligations },
      }, { ...result.watch, history:result.watch.episodes, now });
      for (const blocker of audit.blockers) block(blocker.code, blocker.message);
      result.safetyEligible = result.blockers.length === 0 && audit.eligible;
      result.eligible = result.safetyEligible && result.removalSupported;
      result.verifiedReclaimableBytes = verifiedReclaimableBytes;
      result.planReclaimableBytes = result.safetyEligible ? audit.reclaimableBytes : 0;
    } catch {
      block("inventory-or-evidence-unverified", "Bounded season inventory, ownership, stable evidence, or required repository capability could not be verified; no removal is supported.");
      result.safetyEligible = false; result.eligible = false; result.planReclaimableBytes = 0; result.verifiedReclaimableBytes = null;
      for (const file of result.files) { file.presence = "unknown"; file.ownership = "unknown"; file.verifiedReclaimableBytes = null; }
      result.seeding = { state: "last-copy-or-unknown", obligations: result.seeding.obligations.map((o) => ({ ...o, remainingSeedableCopies: null })) };
    }
    result.revision = hash([inventory, membership, settings, { ...result, observedAt: null,
      seeding: { ...result.seeding, obligations: result.seeding.obligations.map((o) => ({ ...o, verifiedSecondsSeeded: null })) } }]);
    return { audit:result, inventory, selected, seedProofs, intentRevision, unchanged, settings, mount };
  }

  async evict(input: z.input<typeof tvRetentionEvictParamsSchema>, stillNeeded?: (device: string) => Promise<boolean>, pressureJob?:number) {
    const params = tvRetentionEvictParamsSchema.parse(input), repository = this.repository();
    const commandHash = hash(params);
    const prior = repository.eviction(params.operationId);
    if (prior) {
      if (prior.plan.commandHash !== commandHash) throw new Error("TV eviction operation conflict");
      return { status: "queued" as const, evictionId: prior.plan.id, jobId: prior.jobId, blockers: [] };
    }
    const scope = tvRetentionSeasonSchema.parse({ targetId: params.targetId, scheme: params.scheme, seasonNumber: params.seasonNumber });
    const {audit, inventory, selected, seedProofs, intentRevision, unchanged, settings, mount} = await this.inspect(scope);
    if (!audit.eligible) return { status: "blocked" as const, evictionId: null, jobId: null, blockers: [...audit.blockers, ...audit.executionBlockers] };
    if (audit.revision !== params.expectedRevision) return { status: "blocked" as const, evictionId: null, jobId: null,
      blockers: [{ code: "stale-revision", message: "TV retention evidence changed; preview the complete season again." }] };
    if (!settings || !inventory?.target || !inventory.work) throw new Error("TV eviction audit context is unavailable");
    await this.adapters.afterCheckpoint?.("audit-complete");
    const stale = () => ({ status: "blocked" as const, evictionId: null, jobId: null,
      blockers: [{ code: "stale-revision", message: "Demand, selection, storage or evidence changed after the audited snapshot; no eviction was queued." }] });
    const target = this.repo.tv.target(scope.targetId);
    if (!unchanged() || !target || target.revision !== audit.targetRevision ||
        (this.repo.retention.get(audit.key)?.revision ?? 0) !== intentRevision) return stale();
    const paths = new Set(audit.files.map(file => file.relativePath));
    const rendered = tvViewEntries(this.repo.tv, tvRoots(settings.tv.managedRoot, settings.tv.plexViewPath),
      { targetId: target.id, includeStaged: false }).filter(entry => paths.has(path.relative(mount.contentRoot, entry.contentPath)));
    if (new Set(rendered.map(entry => entry.contentPath)).size !== paths.size) throw new Error("TV season view is incomplete");
    const view = observeRecoveryView(mount, rendered);
    if (!["present", "missing"].includes(view.state) || rendered.length > 20) throw new Error("TV view ownership is unverified");
    const device = String((await lstat(mount.contentRoot, { bigint: true })).dev);
    const files = await freezeRemoval(mount.contentRoot,audit.files,device,
      () => this.adapters.afterCheckpoint?.("queue-file-inspected"));
    if (stillNeeded && !await stillNeeded(device)) return stale();
    if (!unchanged()) return stale();
    const plan = tvRetentionPlanSchema.parse({ id: params.operationId, commandHash, scope, seasonOnly: true, reason: params.reason, settingsHash: "digest" in settings ? settings.digest : hash(settings),
      demandHash: tvRetentionDemandHash(inventory), expectedTargetRevision: audit.targetRevision, retiredRevision: audit.targetRevision + 1,
      expectedIntentRevision: intentRevision, intentRevision: intentRevision + 1, contentId: mount.contentId,
      device, createdAt: new Date(this.adapters.now?.() ?? Date.now()).toISOString(), work: inventory.work,
      episodes: inventory.episodes, selected, files, downloads: inventory.downloads, seedProofs,
      views: rendered.map((entry) => ({ relativePath: entry.relativePath, contentRelativePath: path.relative(mount.contentRoot, entry.contentPath) })),
    });
    const queued = repository.queue(plan, id => {
      if (pressureJob !== undefined) return pressureJob;
      if (!this.repo.schedule) throw new Error("Missing cleanup scheduler");
      return this.repo.schedule({ type: "retention_cleanup", payload: { evictionId: id },
        idempotencyKey: `tv-retention:${id}`, maxAttempts: 5 }).id;
    });
    return { status: "queued" as const, evictionId: queued.plan.id, jobId: queued.jobId, blockers: [] };
  }
}
