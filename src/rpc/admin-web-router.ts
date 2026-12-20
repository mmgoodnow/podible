import { explainFailure as normalizedAdminError, jobActive, jobOutcome } from "../job-outcome";
export { normalizedAdminError };
import { isOperationJob, jobPolicy } from "../job-types";
import { decisionSummary, historyLimit } from "@podible/application/decision-summary";
import { underPressure } from "@podible/engine/retention";
import { movieProgress } from "../movies/acquisition-state";
import { tvDecisionProgress, waitingPackSchema } from "../tv/decision";
import { createHash, randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import type { JobRow } from "../app-types";
import type { Access } from "../runtime/store-ports";
import { fetchPlexServerDevices, decodePlexTokenExpiry, type PlexServerDevice } from "../plex";
import { defaultSettings, parseSettings } from "@podible/application/settings";
import { assertVideoStorage } from "../media/video-storage";
import { defineMethod, defineRouter } from "./framework";
import { RpcError, type RpcContext } from "./shared";
import { readBookTransfers } from "../runtime/acquisition-transfer";
import { bookDownloadClient } from "../media/book-torrents";
import { adminTorrentKey, readAdminTorrents, type AdminTorrentBinding, type AdminTorrentSource, type AdminTransmissionReader } from "./admin-torrents";
import { feedGapDiagnosticsSchema, readFeedGapDiagnostics } from "../media/feed-gap";
import { seerrInstance } from "../media/seerr";
import { tvSeerrMappingIssues } from "../tv/sync";
import { copyDispatchId, failedCopyDispatches, retryCopyDispatch } from "../media/reuse-dispatch";
import { reuseItem, describeReuseIncident } from "./activity-reuse-incident";
import { reviewInput, reviewOutput, scanInput, confirmInput } from "../media/library-intake";
import { stewardshipConnection, type StewardshipConnection } from "../media/torrent-stewardship";
import { migrationPlanParams, migrationPlanSchema, planLibraryMigration,
  migrationPreviewParams, migrationPreviewSchema, previewLibraryMigration } from "../media/library-migration";
import { advanceRehearsal, prepareRehearsal, rehearsalAdvanceInput, rehearsalInput, rehearsalStatus,
  rehearsalStatusResult } from "../media/library-rehearsal";

type IntakeReview = Access<"readSettings"> & { readonly intake: Pick<Access<"intake">["intake"], "review"> };
type IntakeScan = IntakeReview & { readonly intake: Pick<Access<"intake">["intake"], "scan"> };
type IntakeConfirmation = IntakeReview & { readonly intake: Pick<Access<"intake">["intake"], "confirm"> };
type UserList = Access<"readSettings"> & { readonly identity: Pick<Access<"identity">["identity"], "listUsers"> };
type ServerDiscovery = Access<"readSettings" | "getJsonState" | "setJsonState">;
type ServerSelection = Access<"readSettings" | "setJsonState" | "transaction" | "updateSettings">;

export type AdminWebStores = Access<"readMigrationCoverage" | "listJobsByType" | "createJob">
  & IntakeScan & IntakeConfirmation & UserList & ServerDiscovery & ServerSelection & OperationsView
  & Parameters<typeof rehearsalStatus>[0]
  & Parameters<typeof prepareRehearsal>[0]
  & Parameters<typeof advanceRehearsal>[0]
  & Parameters<typeof retryCopyDispatch>[0];

const empty = z.object({}).strict();
const id = z.number().int().positive().safe();
const count = z.number().int().nonnegative().safe();
const machineId = z.string().min(1).max(256).regex(/^[a-zA-Z0-9._:-]+$/);
const safeErrorSchema = z.object({ code: z.string(), message: z.string() });
const serverSchema = z.object({ machineId, name: z.string(), product: z.string(), owned: z.boolean(), sourceTitle: z.string().nullable() });
export const adminWebUsersSchema = z.object({ users: z.array(z.object({
  id, provider: z.string(), username: z.string(), displayName: z.string().nullable(), isAdmin: z.boolean(),
  createdAt: z.string(), updatedAt: z.string(),
})) });
export const adminWebPlexServersSchema = z.object({
  authMode: z.literal("plex"), ownerTokenConfigured: z.boolean(), ownerTokenExpired: z.boolean().nullable(),
  selectedMachineId: z.string().nullable(), servers: z.array(serverSchema),
  source: z.enum(["fresh", "cache", "stale-cache", "not-configured", "unavailable"]),
  fetchedAt: z.string().nullable(), error: z.string().nullable(),
});
const decisionsSchema = z.array(decisionSummary).max(historyLimit).optional();
export const adminWebJobSchema = z.object({
  id, type: z.string(), status: z.enum(["queued", "running", "succeeded", "failed", "cancelled"]),
  bookId: id.nullable(), releaseId: id.nullable(), attempts: count, maxAttempts: count,
  nextWakeAt: z.string().nullable(), error: safeErrorSchema.nullable(),
  decisions: decisionsSchema,
  recovery: z.enum(["running", "automatic-retry", "scheduled-wake", "queued", "manual-retry", "cancelled", "complete", "unknown"]),
});
const workSchema = z.object({
  key: z.string(), title: z.string(), media: z.enum(["book", "movie", "tv", "system"]),
  targetId: id.nullable(), href: z.string().nullable(), stage: z.string().nullable(), job: adminWebJobSchema,
  scope: z.string().nullable().optional(),
  waitingPack: waitingPackSchema.optional(),
});
const incidentSchema = z.object({
  copyDispatchId: copyDispatchId.optional(),
  decisions: decisionsSchema,
  key: z.string(), title: z.string(), detail: z.string(), code: z.string(), jobId: id.nullable(), href: z.string().nullable(),
  recovery: adminWebJobSchema.shape.recovery, nextWakeAt: z.string().nullable(),
});
export const adminWebOpsSchema = z.object({
  observedAt: z.string(), summary: z.object({ activeAcquisitions: count, downloads: count, incidents: count, waiting: count, nextWakeAt: z.string().nullable() }),
  activeAcquisitions: z.array(workSchema),
  recentStops: z.array(workSchema.pick({title:true,href:true,job:true})).max(10).optional(),
  downloads: z.array(workSchema.extend({
    torrentId: id.optional(),
    bytesDone: count.nullable(), sizeBytes: count.nullable(), bytesPerSecond: count.nullable(),
    observedAt: z.string().nullable(), telemetry: z.enum(["live", "recorded", "unknown"]), problem: safeErrorSchema.nullable(),
    state: z.enum(["checking", "download-queued", "downloading", "stopped", "seeding"]).nullable().optional(),
  })),
  incidents: z.array(incidentSchema),
  feeds: z.array(z.object({
    id: z.string(), provider: z.string(), mediaType: z.string(), state: z.enum(["healthy", "cooldown", "unavailable", "unknown"]),
    lastSuccessAt: z.string().nullable(), lastPolledAt: z.string().nullable(), retryAt: z.string().nullable(), nextPollAt: z.string().nullable(),
    error: safeErrorSchema.nullable(), gap: z.boolean(), gapSince: z.string().nullable(),
    gapDiagnostics: feedGapDiagnosticsSchema.nullable(),
  })),
  storage: z.array(z.object({
    media: z.enum(["book", "movie", "tv"]), root: z.string().nullable(),
    capacityState: z.enum(["known", "unknown", "not-configured"]), identityState: z.enum(["verified", "unknown", "mismatch", "not-configured"]),
    totalBytes: count.nullable(), availableBytes: count.nullable(), reason: z.string(),
  })),
  diagnostics: z.object({ recentJobs: z.array(adminWebJobSchema), warnings: z.array(z.string()), truncated: z.boolean() }),
});
export type AdminWebOps = z.infer<typeof adminWebOpsSchema>;
type PublicJob = z.infer<typeof adminWebJobSchema>;
type PublicServer = z.infer<typeof serverSchema>;
type Work = z.infer<typeof workSchema>;
type Context = Omit<Work, "job"> & { suppressIncident: boolean };
export type AdminWebDependencies = {
  inventoryConnection?: StewardshipConnection;
  migrationFetcher?: typeof fetch;
  now?: () => number;
  fetchPlexServers?: (settings: AppSettings) => Promise<PlexServerDevice[]>;
  transmission?: AdminTransmissionReader | null;
};

const CACHE_KEY = "plex_server_devices";
const CACHE_TTL = 5 * 60_000;
const cacheSchema = z.object({ ownerTokenHash: z.string(), fetchedAtMs: count, servers: z.array(serverSchema) });
const tokenHash = (token: string) => createHash("sha256").update(token).digest("hex");
const iso = (value: string | null | undefined) => value && Number.isFinite(Date.parse(value)) ? new Date(value).toISOString() : null;
const active = (job: JobRow) => jobActive(job.status);

function settingsForRead(repo: Access<"readSettings">): AppSettings {
  return repo.readSettings() ?? defaultSettings();
}

function labelSanitizer(settings: AppSettings) {
  const secrets: string[] = [];
  const visit = (value: unknown, key = "") => {
    if (typeof value === "string" && value && /token|password|secret|api.?key|private.?key/i.test(key)) secrets.push(value);
    else if (value && typeof value === "object") for (const [name, child] of Object.entries(value)) visit(child, name);
  };
  visit(settings);
  return (value: string) => {
    let result = value.replace(/https?:\/\/\S+/gi, "[redacted URL]")
      .replace(/(?:bearer|basic)\s+\S+/gi, "[redacted credential]")
      .replace(/((?:api[_-]?key|token|password|secret)\s*[:=]\s*)[^\s,;]+/gi, "$1[redacted]")
      .replace(/[\x00-\x1f\x7f]/g, " ");
    for (const secret of secrets) result = result.split(secret).join("[redacted]");
    return result.slice(0, 300);
  };
}

function publicJob(job: JobRow, now: number, retryPending = false): PublicJob {
  return {
    id: job.id, type: job.type, bookId: job.book_id, releaseId: job.release_id,
    attempts: job.attempt_count, maxAttempts: job.max_attempts, ...jobOutcome(job, now, retryPending),
  };
}

function publicServers(devices: readonly PublicServer[], settings: AppSettings): PublicServer[] {
  const label = labelSanitizer(settings);
  const seen = new Set<string>();
  return devices.filter((device) => machineId.safeParse(device.machineId).success &&
    label(device.machineId) === device.machineId && !seen.has(device.machineId) && Boolean(seen.add(device.machineId)))
    .map((device) => ({ machineId: device.machineId, name: label(device.name), product: label(device.product),
      owned: device.owned, sourceTitle: device.sourceTitle === null ? null : label(device.sourceTitle) }));
}

function cachedServers(repo: Access<"getJsonState">, settings: AppSettings, now: number) {
  const parsed = cacheSchema.safeParse(repo.getJsonState(CACHE_KEY));
  if (!parsed.success || parsed.data.ownerTokenHash !== tokenHash(settings.auth.plex.ownerToken) || parsed.data.fetchedAtMs > now) return null;
  return { ...parsed.data, servers: publicServers(parsed.data.servers, settings) };
}
function storeServers(repo: Access<"setJsonState">, settings: AppSettings, servers: PublicServer[], now: number) {
  repo.setJsonState(CACHE_KEY, { ownerTokenHash: tokenHash(settings.auth.plex.ownerToken), fetchedAtMs: now, servers });
}

async function storageView(repo: Access<"getJsonState">, settings: AppSettings): Promise<AdminWebOps["storage"]> {
  const label = labelSanitizer(settings);
  const roots = [{ media: "book" as const, root: settings.libraryRoot },
    { media: "movie" as const, root: settings.movies.managedRoot }, { media: "tv" as const, root: settings.tv.managedRoot }];
  const result: AdminWebOps["storage"] = [];
  for (const { media, root } of roots) {
    const row: AdminWebOps["storage"][number] = { media, root: root ? label(root) : null,
      capacityState: root ? "unknown" : "not-configured", identityState: root ? "unknown" : "not-configured",
      totalBytes: null, availableBytes: null, reason: root ? "Storage capacity and identity have not been verified." : "No managed root is configured." };
    result.push(row);
    if (!root) continue;
    try {
      if (!path.isAbsolute(root)) throw new Error("Nonabsolute storage root");
      const canonical = await fs.realpath(root);
      if (media !== "book" && canonical !== root) { row.identityState = "mismatch"; throw new Error("Noncanonical root"); }
      const space = await fs.statfs(canonical);
      const total = space.blocks * space.bsize, available = space.bavail * space.bsize;
      if (!count.safeParse(total).success || !count.safeParse(available).success) throw new Error("Unsafe capacity counters");
      row.capacityState = "known"; row.totalBytes = total; row.availableBytes = available;
      if (media === "book") {
        row.reason = "Capacity observed; no durable book-content mount pin is exposed for identity verification. Marker existence alone is not success.";
      } else {
        const contentRoot = path.join(root, "objects");
        try { await assertVideoStorage(repo, contentRoot); row.identityState = "verified"; row.reason = "Capacity observed and the pinned canonical content mount identity verified."; }
        catch {
          row.reason = "Capacity observed, but the canonical content mount identity is unknown or unavailable.";
          const key = "movie-content-mount:" + createHash("sha256").update(path.resolve(contentRoot)).digest("hex");
          const expected = repo.getJsonState<string>(key);
          if (expected) {
            try {
              const marker = path.join(contentRoot, ".podible-content.json");
              const stat = await fs.lstat(marker);
              if (stat.isSymbolicLink() || !stat.isFile() || (await fs.realpath(contentRoot)) !== contentRoot) row.identityState = "mismatch";
              else if (JSON.parse(await fs.readFile(marker, "utf8")).id !== expected) row.identityState = "mismatch";
            } catch { /* Missing or unreadable mounts stay unknown, never healthy. */ }
            if (row.identityState === "mismatch") row.reason = "Canonical content mount identity mismatched; filesystem effects must remain fenced.";
          }
        }
      }
    } catch { row.reason = "Storage path or capacity inspection failed; unknown capacity is not zero or success."; }
  }
  return result;
}

type OperationsView = Access<"listActivityJobs" | "activityReads" | "getJobs" | "getJobStatuses" | "jobWaits"
  | "latestJobByType" | "listRecentJobs" | "getJsonState"> & {
  readonly tvShadow: Pick<Access<"tvShadow">["tvShadow"], "get">;
  readonly movieShadow: Pick<Access<"movieShadow">["movieShadow"], "get">;
  readonly releaseInbox: Pick<Access<"releaseInbox">["releaseInbox"], "feeds">;
} & Parameters<typeof failedCopyDispatches>[0]
  & Parameters<typeof describeReuseIncident>[0]
  & Parameters<typeof readBookTransfers>[0]
  & Parameters<typeof bookDownloadClient>[0];

async function operationalView(repo: OperationsView, settings: AppSettings, includeJobs: boolean, now: number, actorUserId: number,
  transmission?: AdminTransmissionReader | null, bookClient?: RpcContext<OperationsView>["bookTorrentClient"]): Promise<AdminWebOps> {
  const label = labelSanitizer(settings);
  const warnings: string[] = [];
  const incidents: AdminWebOps["incidents"] = [];
  try {
    for (const failure of failedCopyDispatches(repo)) {
      const item = failure.scope ? reuseItem(repo, failure.scope, label) : { title: "Cross-seeding", href: null };
      incidents.push({ ...item, key: failure.id, copyDispatchId: failure.id, jobId: null, nextWakeAt: null,
        recovery: "manual-retry", code: failure.invalid ? "invalid-copy-evidence" : "reuse-enqueue-failed",
        detail: (failure.invalid ? "Podible could not read the saved alternatives for this release."
          : `Podible couldn't queue checks for additional trackers after ${failure.attempts} attempts.`)
          + " Retrying checks the alternatives without downloading the original again." });
    }
  } catch { warnings.push("Some cross-seeding failures could not be read."); }
  let jobs: JobRow[] = [];
  try { jobs = repo.listActivityJobs(); }
  catch {
    warnings.push("Execution journal could not be read; active work and failure counts are incomplete.");
    incidents.push({ key: "execution-authority", title: "Execution state unavailable", detail: "The execution journal cannot be read; do not infer an empty queue or successful execution.",
      code: "execution-state-unknown", jobId: null, href: null, recovery: "unknown", nextWakeAt: null });
  }
  const contexts = new Map<number, Context>();
  const torrents = new Map<number, AdminTorrentBinding[]>();
  const byId = new Map(jobs.map(job => [job.id, job]));
  const reads = repo.activityReads;
  let stopped: JobRow[] = [];
  try {
    const ids = reads.recentStopIds(now).filter(id => !byId.has(id));
    const rows = repo.getJobs(ids);
    for (const id of ids) {
      const row = rows.get(id);
      if (row?.status === "cancelled") stopped.push(row);
    }
  } catch { warnings.push("Recent stopped downloads could not be read."); }
  const commands = reads.jobCommands();
  const retryPending = new Set(commands.filter(command => command.kind === "retry").map(command => command.job_id));
  const canceled = new Set(commands.filter(command => command.kind === "cancel").map(command => command.job_id));
  const activeIds = jobs.filter(job => active(job) && !canceled.has(job.id)).map(job => job.id);
  const relevantIds = jobs.map(job => job.id);
  let waiting = 0;
  try {
    const movieTransfers = new Map<number, (id: number) => boolean>();
    const waitIds = new Set<number>();
    const batches: Parameters<typeof reads.tvBatchScopes>[0] = [];
    for (const row of reads.movieAcquisitions(relevantIds)) {
      const suppressed = !row.latest || row.available || !row.active_request || row.evicted;
      const progress = movieProgress(row.stage, Boolean(row.finished_at), row.decision_json);
      if (byId.has(row.job_id)) movieTransfers.set(row.job_id, progress.acceptsDownload);
      if (!suppressed && progress.waiting) waitIds.add(row.job_id);
      if (byId.has(row.job_id)) contexts.set(row.job_id, {
        key: `movie:${row.id}`, title: label(row.title ?? `Movie target ${row.target_id}`), media: "movie", targetId: row.target_id,
        href: row.tmdb_id ? `/movies/${row.tmdb_id}` : null, stage: progress.stage, suppressIncident: Boolean(suppressed),
      });
    }
    for (const row of reads.tvAcquisitions(relevantIds)) {
      const pending = JSON.parse(row.missing_dates) as (string | null)[];
      const nothingAiredMissing = pending.every(airDate => !airDate || Date.parse(airDate) > now);
      const decision = tvDecisionProgress(row.decision_json, row.stage);
      const noOffer = decision.blockedCode === "no-match" || decision.selection?.title === null;
      if (row.latest && row.finished_at && !row.evicted && pending.length &&
          decision.blockedCode !== "stopped" && (nothingAiredMissing || noOffer)) waitIds.add(row.job_id);
      if (!byId.has(row.job_id)) continue;
      if (decision.batchEpisodeIds?.length)
        batches.push({ jobId: row.job_id, entryId: row.entry_id, episodeIds: decision.batchEpisodeIds });
      const stage = row.stage === "publishing" && row.publishing_acquisition !== row.id ? "publication-queued" : row.stage;
      contexts.set(row.job_id, {
        key: `tv:${row.id}`, title: label(row.title ?? `TV target ${row.target_id}`), media: "tv", targetId: row.target_id,
        href: row.title !== null && (row.request_user_id === actorUserId || row.available) ? `/tv/library/${row.entry_id}` : null,
        stage: decision.waitingForSources ? "pack-pending" : stage,
        ...(decision.waitingForSources && decision.waitingPack
          ? { waitingPack: { ...decision.waitingPack, title: label(decision.waitingPack.title) } } : {}),
        suppressIncident: !row.latest || !row.active_request || nothingAiredMissing || Boolean(row.evicted),
      });
    }
    for (const [jobId, scope] of reads.tvBatchScopes(batches)) contexts.get(jobId)!.scope = scope;
    for (const media of ["movie", "tv"] as const) {
      for (const { job_id, ...torrent } of reads.acquisitionTorrents(media, activeIds.filter(jobId => contexts.get(jobId)?.media === media))) {
        if (media === "movie" && !movieTransfers.get(job_id)?.(torrent.id)) continue;
        const bindings = torrents.get(job_id) ?? [];
        bindings.push(torrent);
        torrents.set(job_id, bindings);
      }
    }
    waiting = [...repo.getJobStatuses([...waitIds]).values()].filter(status => status === "succeeded").length;
  } catch { warnings.push("Some movie/TV acquisition associations could not be read; those operational counts may be incomplete."); }

  const sources: AdminTorrentSource[] = [];
  for (const job of jobs) {
    const context = contexts.get(job.id);
    if (!active(job) || canceled.has(job.id) || (context?.media !== "movie" && context?.media !== "tv")) continue;
    for (const binding of torrents.get(job.id) ?? []) sources.push({ media: context.media, binding });
  }
  const [inventory, storage] = await Promise.all([readAdminTorrents(sources, settings, now, transmission), storageView(repo, settings)]);
  const writers = activeIds.filter(id => byId.get(id)?.book_id);
  const parts = writers.length ? await readBookTransfers(repo,writers,id => bookDownloadClient(repo,bookClient,id),100).catch(() => null) : [];
  if (!parts) warnings.push("Book transfers changed or could not be verified.");
  const bookTransfers = new Map<number,NonNullable<typeof parts>>();
  for (const part of parts ?? []) {
    const group = bookTransfers.get(part.row.job_id) ?? [];
    group.push(part);
    bookTransfers.set(part.row.job_id,group);
  }
  if (inventory.unknown)
    warnings.push(`Current managed torrent activity could not be verified for ${inventory.unknown} bound source(s); recorded observations are not counted as active downloads or actionable torrent errors.`);
  if (inventory.truncated) warnings.push("Managed torrent inventory exceeded the bounded read budget; current download counts are incomplete.");

  let jobWaits = new Map<number, import("../db/job-status").JobWait[]>();
  try { jobWaits = repo.jobWaits(jobs.filter(job => active(job) && job.type === "acquire" && job.book_id).slice(0, 100).map(job => job.id)); }
  catch { warnings.push("Some scheduled search reasons could not be read; no provider wait is inferred."); }
  const bookJobs = reads.bookJobs([...jobs,...stopped].filter(job => job.book_id).map(job => job.id));
  const inspecting = (job: JobRow) => job.type === "acquire" && bookJobs.get(job.id)?.stage === "inspect";
  function contextFor(job: JobRow): Context {
    const associated = contexts.get(job.id);
    if (associated) return associated;
    if (job.type === "tv_sync") return { key: `job:${job.id}`, title: "TV request sync", media: "system", targetId: null,
      href: null, stage: "Import approved Seerr TV seasons", suppressIncident: false };
    if (job.type === "tv_shadow_evaluate" || job.type === "movie_shadow_evaluate") {
      let caseId: number | null = null;
      try { const payload = JSON.parse(job.payload_json ?? "{}"); if (id.safeParse(payload.caseId).success) caseId = payload.caseId; } catch { /* Unknown case identity stays unnamed. */ }
      const tvCase = caseId && job.type === "tv_shadow_evaluate" ? repo.tvShadow.get(caseId) : null;
      const movieCase = caseId && job.type === "movie_shadow_evaluate" ? repo.movieShadow.get(caseId) : null;
      const name = tvCase?.input.entry.title ?? movieCase?.input.observation.movie.title;
      const kind = job.type === "tv_shadow_evaluate" ? "Sonarr" : "Radarr";
      return { key: `job:${job.id}`, title: name ? `${label(name)}: ${kind} comparison` : `${kind} comparison`,
        media: "system", targetId: null, href: null, stage: `Compare imports with ${kind}`,
        suppressIncident: !!(tvCase?.result || movieCase?.result) };
    }
    if (job.book_id) {
      const book = bookJobs.get(job.id);
      let media: string[] = book?.media_type ? [book.media_type] : ["audio", "ebook"];
      try { const payload = JSON.parse(job.payload_json ?? "{}"); if (!book?.media_type && Array.isArray(payload.media) && payload.media.length) media = payload.media; } catch { /* Unknown payload is not returned. */ }
      const ready = (kind: string) => kind === "audio" ? Boolean(book?.audio_ready) : kind === "ebook" && Boolean(book?.ebook_ready);
      const available = book?.title != null && media.every(ready);
      const formats = media.map(kind => kind === "audio" ? "audiobook" : kind === "ebook" ? "ebook" : "edition").join(" and ");
      const waits = (jobWaits.get(job.id) ?? []).filter(wait => !ready(wait.media));
      const stage = waits.length ? `Waiting for providers before retrying the ${waits.map(wait => wait.media === "audio" ? "audiobook" : "ebook").join(" and ")} search.`
        : job.type === "import" || inspecting(job) ? `Importing the ${formats}`
        : bookTransfers.has(job.id) ? "downloading"
        : job.type === "acquire" ? `Finding ${formats} editions`
        : "Updating this book";
      return { key: `job:${job.id}`, title: label(book?.title ?? "Unavailable book title"), media: "book", targetId: job.book_id,
        href: book?.title != null ? `/book/${job.book_id}` : null, stage,
        suppressIncident: ["acquire", "download", "import"].includes(job.type) && available };
    }
    return { key: `job:${job.id}`, title: job.type.replaceAll("_", " "), media: "system", targetId: null, href: null, stage: job.type, suppressIncident: false };
  }
  const acquisitions: Work[] = [], downloads: AdminWebOps["downloads"] = [];
  const supersededJobs = reads.newerJobs(jobs.filter(job => !contexts.has(job.id) &&
    (job.status === "failed" || (active(job) && Boolean(job.error)))).map(job => job.id));
  for (const job of jobs) {
    if (canceled.has(job.id)) continue;
    const mayHaveIncident = job.status === "failed" || (active(job) && Boolean(job.error));
    const superseded = supersededJobs.has(job.id);
    if (!active(job) && (!mayHaveIncident || superseded)) continue;
    let context: Context;
    try { context = contextFor(job); } catch { warnings.push("An operation's domain metadata is unavailable."); continue; }
    const { suppressIncident, ...work } = context;
    const view = publicJob(job, now, retryPending.has(job.id));
    const activity = isOperationJob(job.type) ? jobPolicy[job.type].activity : undefined;
    if (active(job) && activity === "acquisition") acquisitions.push({ ...work, job: view });
    const registrations = new Set<number>();
    for (const {row,snapshot} of inspecting(job) ? [] : bookTransfers.get(job.id) ?? []) {
      const torrentId = row.registration_id;
      if (torrentId === null || registrations.has(torrentId)) continue;
      registrations.add(torrentId);
      downloads.push({ ...work, key: `${work.key}:torrent:${torrentId}`, job: view, torrentId,
        bytesDone: snapshot?.bytesDone ?? null, sizeBytes: snapshot?.sizeBytes ?? null,
        bytesPerSecond: snapshot?.downloadBytesPerSecond ?? null, observedAt: snapshot?.observedAt ?? null,
        state: snapshot?.state === "inactive" ? null : snapshot?.state,
        telemetry: snapshot ? "live" : "unknown", problem: null });
    }
    if (active(job)) for (const torrent of torrents.get(job.id) ?? []) {
      if (work.media !== "movie" && work.media !== "tv") continue;
      const observed = inventory.observations.get(adminTorrentKey({ media: work.media, binding: torrent }));
      if (!observed?.active) continue;
      const classified = normalizedAdminError(observed.error);
      const problem = classified?.code === "tracker-client-not-allowed" ? classified : observed.error
        ? { code: "torrent-tracker-or-storage", message: "The private managed client currently reports a tracker or storage problem. Exact cause is unknown from its status; inspect tracker requirements and local storage." }
        : null;
      downloads.push({ ...work, key: `${work.key}:torrent:${torrent.id}`, job: view, torrentId: torrent.id,
        bytesDone: observed.bytesDone, sizeBytes: observed.sizeBytes, bytesPerSecond: observed.bytesPerSecond,
        observedAt: observed.observedAt, telemetry: "live", problem, state: observed.state });
      if (problem && !suppressIncident && view.error?.code !== problem.code)
        incidents.push({ key: `torrent:${torrent.id}`, title: work.title, detail: problem.message, code: problem.code,
          jobId: job.id, href: work.href, recovery: view.recovery, nextWakeAt: view.nextWakeAt });
    }
    if (!mayHaveIncident || suppressIncident || superseded || retryPending.has(job.id)) continue;
    const comparison = job.type === "tv_shadow_evaluate" || job.type === "movie_shadow_evaluate";
    const error = comparison ? { code: "comparison-failed", message: job.type === "tv_shadow_evaluate"
      ? "The independent Sonarr comparison could not finish inspecting episode mappings. This comparison does not change downloads or your Plex library."
      : "The independent Radarr comparison could not finish. This comparison does not change downloads or your Plex library." }
      : view.error ?? normalizedAdminError("Operation failed")!;
    const reuse = describeReuseIncident(repo, settings, job, label);
    incidents.push({ key: `job:${job.id}`, title: reuse?.title ?? work.title, detail: reuse?.detail ?? error.message, code: reuse?.code ?? error.code,
      jobId: job.id, href: reuse ? reuse.href : work.href, recovery: view.recovery, nextWakeAt: view.nextWakeAt });
  }
  let feeds: AdminWebOps["feeds"] = [];
  try {
    if (settings.movies.seerr.url) for (const issue of tvSeerrMappingIssues(repo, seerrInstance(settings.movies.seerr.url)))
      incidents.push({ key: `tv-season-mapping:${issue.requestId}`, title: label(issue.title), code: "tv-season-mapping",
        detail: `Podible is matching the episodes in Seerr seasons ${issue.approvedSeasons.join(", ")} to the TV catalog's seasons ${issue.catalogSeasons.filter(season => season !== 0).join(", ") || "(not yet available)"}. A complete reliable match is not ready yet. Your request is saved. Other requests can continue.`,
        jobId: null, href: `/tv/${issue.tmdbId}`, recovery: "unknown", nextWakeAt: null });
  } catch { warnings.push("Unresolved TV season mappings could not be read; the saved approvals remain unchanged."); }
  try {
    const feedJob = repo.latestJobByType("indexer_feed_sync");
    const nextPollAt = feedJob && active(feedJob) ? iso(feedJob.next_run_at) : null;
    feeds = repo.releaseInbox.feeds().map((feed) => {
      const retryAt = iso(feed.retry_at), error = normalizedAdminError(feed.last_error);
      const state = retryAt && Date.parse(retryAt) > now ? "cooldown" as const : error ? "unavailable" as const : feed.last_success_at ? "healthy" as const : "unknown" as const;
      if (error) incidents.push({ key: `feed:${feed.id}`, title: label(feed.provider), detail: error.message, code: error.code,
        jobId: null, href: "/movie-dual-write", recovery: nextPollAt ? "scheduled-wake" : "unknown", nextWakeAt: nextPollAt });
      return { id: label(feed.id), provider: label(feed.provider), mediaType: label(feed.media_type), state,
        lastSuccessAt: iso(feed.last_success_at), lastPolledAt: iso(feed.last_polled_at), retryAt, nextPollAt, error, gap: Boolean(feed.gap_since),
        gapSince: iso(feed.gap_since), gapDiagnostics: readFeedGapDiagnostics(feed.gap_diagnostics_json) };
    });
  } catch { warnings.push("Provider feed observations are unavailable; provider health is unknown."); }
  const low = storage.filter(store => store.capacityState === "known" && store.identityState !== "mismatch" &&
    underPressure(store.availableBytes, settings.retention.minimumFreeBytes));
  if (low.length) {
    const labels = { book: "books", tv: "TV", movie: "movies" };
    incidents.unshift({ key: "storage:reserve", title: "Low disk space",
      detail: "New requests for " + low.map(store => labels[store.media]).join(", ") +
        " will wait for free space. Podible checks again every minute. If cleanup cannot safely make room, free up space on the disk.",
      code: "storage-capacity", jobId: null, href: "/retention", recovery: "scheduled-wake", nextWakeAt: null });
  }
  for (const store of storage) if (store.identityState === "mismatch" || store.capacityState === "known" && store.availableBytes === 0 && !low.includes(store))
    incidents.push({ key: `storage:${store.media}`, title: `${store.media} storage`, detail: store.reason,
      code: store.identityState === "mismatch" ? "storage-identity" : "storage-capacity", jobId: null, href: "/retention", recovery: "manual-retry", nextWakeAt: null });
  let recentJobs: PublicJob[] = [];
  if (includeJobs) {
    try { recentJobs = repo.listRecentJobs(30).map((job) => publicJob(canceled.has(job.id) ? { ...job, status: "cancelled" } : job, now, !canceled.has(job.id) && retryPending.has(job.id))); }
    catch { warnings.push("Recent execution diagnostics could not be read."); }
  }
  const wakes = jobs.filter((job) => active(job) && !canceled.has(job.id))
    .flatMap((job) => iso(job.next_run_at) ? [iso(job.next_run_at)!] : []).sort();
  const truncated = inventory.truncated || acquisitions.length > 100 || downloads.length > 100 || incidents.length > 100 || feeds.length > 100;
  const activeAcquisitions = acquisitions.slice(0, 100), visibleDownloads = downloads.slice(0, 100), visibleIncidents = incidents.slice(0, 100);
  const stops = stopped.map(row => {
    const {title,href} = contextFor(row);
    return {title,href,job:publicJob(row,now,false)};
  });
  const visibleJobs = [...activeAcquisitions.map(work => work.job), ...visibleDownloads.map(work => work.job),
    ...recentJobs, ...stops.map(work => work.job)];
  const jobIds = new Set(visibleJobs.map(job => job.id));
  for (const incident of visibleIncidents) if (incident.jobId !== null) jobIds.add(incident.jobId);
  if (jobIds.size) {
    try {
      const history = reads.decisions([...jobIds]);
      for (const job of visibleJobs) {
        const decisions = history.get(job.id);
        if (decisions?.length) job.decisions = decisions;
      }
      for (const incident of visibleIncidents) {
        const decisions = incident.jobId !== null && history.get(incident.jobId);
        if (decisions && decisions.length) incident.decisions = decisions;
      }
    } catch { warnings.push("Recent release choices could not be read."); }
  }
  return { observedAt: new Date(now).toISOString(), summary: { activeAcquisitions: acquisitions.length, downloads: downloads.length, incidents: incidents.length, waiting, nextWakeAt: wakes[0] ?? null },
    activeAcquisitions, downloads: visibleDownloads, incidents: visibleIncidents, feeds: feeds.slice(0, 100), storage,
    recentStops: stops.filter(work => work.job.decisions?.[0]?.outcome === "stop"),
    diagnostics: { recentJobs, warnings: [...new Set(warnings)], truncated } };
}

export function createAdminWebRouter(deps: AdminWebDependencies = {}) {
  const now = deps.now ?? Date.now;
  const fetchServers = deps.fetchPlexServers ?? fetchPlexServerDevices;
  return defineRouter({
    migrationPlan: defineMethod({ auth: "admin", readOnly: true, summary: "Compare existing libraries against saved Podible records. Does not change libraries, files or clients.",
      paramsSchema: migrationPlanParams, resultSchema: migrationPlanSchema,
      handler(ctx: RpcContext<Access<"readMigrationCoverage" | "readSettings">>, params) {
        const settings = settingsForRead(ctx.repo);
        return planLibraryMigration(settings, params, (source, ids) => ctx.repo.readMigrationCoverage(source, ids),
          { fetcher: deps.migrationFetcher, now, label: labelSanitizer(settings) });
      } }),
    migrationPreview: defineMethod({ auth: "admin", readOnly: true, summary: "Preview existing Radarr or Sonarr inventory without importing, acquiring or claiming files.",
      paramsSchema: migrationPreviewParams, resultSchema: migrationPreviewSchema,
      handler(ctx: RpcContext<Access<"readSettings">>, params) {
        const settings = settingsForRead(ctx.repo);
        return previewLibraryMigration(settings, params, { fetcher: deps.migrationFetcher, now, label: labelSanitizer(settings) });
      } }),
    migrationRehearsal: defineMethod({ auth: "admin", readOnly: true, summary: "Read the current isolated migration rehearsal.",
      paramsSchema: empty, resultSchema: rehearsalStatusResult, handler: (ctx: RpcContext<Parameters<typeof rehearsalStatus>[0]>) => rehearsalStatus(ctx.repo) }),
    prepareMigrationRehearsal: defineMethod({ auth: "admin", readOnly: false, summary: "Record a bounded, exact single-title staging manifest.",
      paramsSchema: rehearsalInput, resultSchema: rehearsalStatusResult,
      handler(ctx: RpcContext<Access<"readSettings"> & Parameters<typeof prepareRehearsal>[0]>, input) {
        const settings = settingsForRead(ctx.repo);
        return prepareRehearsal(ctx.repo, settings, input, { fetcher: deps.migrationFetcher, label: labelSanitizer(settings) });
      } }),
    advanceMigrationRehearsal: defineMethod({ auth: "admin", readOnly: false, summary: "Stage or roll back a bounded batch of rehearsal links.",
      paramsSchema: rehearsalAdvanceInput, resultSchema: rehearsalStatusResult, handler: (ctx: RpcContext<Parameters<typeof advanceRehearsal>[0]>, input) => advanceRehearsal(ctx.repo,input) }),
    importReview: defineMethod({auth:"admin",readOnly:true,summary:"Review protected files and torrents.",
      paramsSchema:reviewInput,resultSchema:reviewOutput,
      handler:(ctx: RpcContext<IntakeReview>,input)=>ctx.repo.intake.review(input,labelSanitizer(settingsForRead(ctx.repo))) }),
    importInventory: defineMethod({auth:"admin",readOnly:false,summary:"Record existing files and torrents without controlling them.",
      paramsSchema:scanInput,resultSchema:reviewOutput,
      async handler(ctx: RpcContext<IntakeScan>,input) {
        const settings=settingsForRead(ctx.repo);
        await ctx.repo.intake.scan(settings,input,input.transmission ? deps.inventoryConnection ?? stewardshipConnection({}) : null);
        return ctx.repo.intake.review({query:"",offset:0},labelSanitizer(settings));
      }}),
    confirmImport: defineMethod({auth:"admin",readOnly:false,summary:"Associate a protected file with a library item.",
      paramsSchema:confirmInput,resultSchema:reviewOutput,
      async handler(ctx: RpcContext<IntakeConfirmation>,input) {
        await ctx.repo.intake.confirm(input);
        return ctx.repo.intake.review({query:"",offset:0},labelSanitizer(settingsForRead(ctx.repo)));
      }}),
    users: defineMethod({ auth: "admin", readOnly: true, summary: "Read user account metadata, never sessions or credentials.", paramsSchema: empty, resultSchema: adminWebUsersSchema,
      handler(ctx: RpcContext<UserList>) {
        const label = labelSanitizer(settingsForRead(ctx.repo));
        return { users: ctx.repo.identity.listUsers().map((user) => ({ id: user.id, provider: user.provider, username: label(user.username),
          displayName: user.display_name === null ? null : label(user.display_name), isAdmin: user.is_admin === 1, createdAt: user.created_at, updatedAt: user.updated_at })) };
      } }),
    plexServers: defineMethod({ auth: "admin", readOnly: true, summary: "Read Plex access-control server metadata with token-scoped cache freshness.", paramsSchema: empty, resultSchema: adminWebPlexServersSchema,
      async handler(ctx: RpcContext<ServerDiscovery>) {
        const settings = settingsForRead(ctx.repo), token = settings.auth.plex.ownerToken;
        const expiry = decodePlexTokenExpiry(token);
        const result: z.infer<typeof adminWebPlexServersSchema> = { authMode: "plex", ownerTokenConfigured: Boolean(token),
          ownerTokenExpired: token && expiry.expSeconds !== null ? expiry.expired : null,
          selectedMachineId: machineId.safeParse(settings.auth.plex.machineId).success && labelSanitizer(settings)(settings.auth.plex.machineId) === settings.auth.plex.machineId ? settings.auth.plex.machineId : null,
          servers: [], source: token ? "unavailable" : "not-configured", fetchedAt: null, error: null };
        if (!token) return result;
        const cached = cachedServers(ctx.repo, settings, now());
        if (cached && now() - cached.fetchedAtMs < CACHE_TTL) return { ...result, servers: cached.servers, source: "cache", fetchedAt: new Date(cached.fetchedAtMs).toISOString() };
        try {
          const fetched = await fetchServers(settings);
          if (settingsForRead(ctx.repo).auth.plex.ownerToken !== token) throw new Error("Owner identity changed");
          result.servers = publicServers(fetched.filter((server) => server.provides.includes("server")), settings);
          storeServers(ctx.repo, settings, result.servers, now());
          result.source = "fresh"; result.fetchedAt = new Date(now()).toISOString();
        } catch {
          if (settingsForRead(ctx.repo).auth.plex.ownerToken !== token) return { ...result, selectedMachineId: null, error: "Plex owner identity changed; reload server discovery." };
          result.error = "Plex server discovery failed; check the owner account connection and try again.";
          if (cached) { result.servers = cached.servers; result.source = "stale-cache"; result.fetchedAt = new Date(cached.fetchedAtMs).toISOString(); }
        }
        return result;
      } }),
    selectPlexServer: defineMethod({ auth: "admin", summary: "Select an exact freshly verified Plex server without replacing other settings.",
      paramsSchema: z.object({ machineId }).strict(), resultSchema: z.object({ selectedMachineId: z.string() }),
      async handler(ctx: RpcContext<ServerSelection>, params) {
        const settings = settingsForRead(ctx.repo), token = settings.auth.plex.ownerToken;
        if (!token) throw new RpcError(-32602, "Link a Plex owner account before selecting a server");
        let devices: PlexServerDevice[];
        try { devices = await fetchServers(settings); } catch { throw new RpcError(-32000, "Plex server discovery failed; selection was not changed"); }
        const matches = devices.filter((server) => server.machineId === params.machineId && server.provides.includes("server"));
        if (matches.length !== 1 || !publicServers(matches, settings).some((server) => server.machineId === params.machineId))
          throw new RpcError(-32602, "Select a server from the freshly verified Plex server list");
        return ctx.repo.transaction(() => {
          const current = settingsForRead(ctx.repo);
          if (current.auth.plex.ownerToken !== token) throw new RpcError(-32000, "Plex owner identity changed; reload server discovery before selecting");
          ctx.repo.updateSettings({ ...current, auth: { ...current.auth, plex: { ...current.auth.plex, machineId: params.machineId } } });
          storeServers(ctx.repo, current, publicServers(devices.filter((server) => server.provides.includes("server")), current), now());
          return { selectedMachineId: params.machineId };
        });
      } }),
    ops: defineMethod({ auth: "admin", readOnly: true, summary: "Read active media work, genuine failures, provider cooldowns, and verified/unknown storage facts.",
      paramsSchema: z.object({ includeJobs: z.boolean().default(false) }).strict(), resultSchema: adminWebOpsSchema,
      handler: (ctx: RpcContext<OperationsView & Access<"readSettings">>, params) => operationalView(ctx.repo, settingsForRead(ctx.repo), params.includeJobs, now(), ctx.session!.user_id, deps.transmission, ctx.bookTorrentClient) }),
    retryCopyDispatch: defineMethod({ auth: "admin", summary: "Retry only a stopped check for selected release alternatives.",
      paramsSchema: z.object({ id: copyDispatchId }).strict(), resultSchema: z.object({ queued: z.literal(true) }),
      handler(ctx: RpcContext<Parameters<typeof retryCopyDispatch>[0]>, { id }) {
        if (!retryCopyDispatch(ctx.repo, id)) throw new RpcError(-32602, "This check is no longer stopped. Refresh Activity.");
        return { queued: true as const };
      } }),
    refresh: defineMethod({ auth: "admin", summary: "Queue one bounded full-library refresh through the existing transactional outbox.", paramsSchema: empty,
      resultSchema: z.object({ jobId: id, shared: z.boolean() }),
      handler(ctx: RpcContext<Access<"transaction" | "listJobsByType" | "createJob">>) {
        return ctx.repo.transaction(() => {
          const existing = ctx.repo.listJobsByType("full_library_refresh").find((job) =>
            active(job));
          if (existing) return { jobId: existing.id, shared: true };
          const job = ctx.repo.createJob({ type: "full_library_refresh", maxAttempts: 2, idempotencyKey: `admin-refresh:${randomUUID()}` });
          return { jobId: job.id, shared: false };
        });
      } }),
  });
}

export const adminWebRouter = createAdminWebRouter();
