import type { DecisionSummary } from "@podible/application/decision-summary";
import { underPressure } from "@podible/engine/retention";
import type { JobRow, JobStatus } from "../app-types";
import { explainFailure, jobActive, jobOutcome } from "../job-outcome";
import { isOperationJob, jobPolicy } from "../job-types";
import type { FeedGapDiagnostics } from "../media/feed-gap";
import { reuseItem, describeReuseIncident, type ReuseItem, type ReuseIncident } from "./activity-reuse-incident";

type Job = Pick<JobRow, "id" | "type" | "status" | "book_id" | "release_id" | "attempt_count" | "max_attempts" | "next_run_at">
  & { error: string | null; media?: string[]; caseId?: number };
type PublicJob = ReturnType<typeof jobOutcome> & {
  id: number; type: string; bookId: number | null; releaseId: number | null;
  attempts: number; maxAttempts: number; decisions?: DecisionSummary[];
};
type WaitingPack = { title: string; episodeCount: number };
type Work = {
  key: string; title: string; media: "book" | "movie" | "tv" | "system"; targetId: number | null;
  href: string | null; stage: string | null; scope?: string | null; waitingPack?: WaitingPack; job: PublicJob;
};
type Context = Omit<Work, "job"> & { suppressIncident: boolean };
type Incident = {
  key: string; title: string; detail: string; code: string; jobId: number | null; href: string | null;
  recovery: PublicJob["recovery"] | "unknown"; nextWakeAt: string | null; copyDispatchId?: string; decisions?: DecisionSummary[];
};
type Video = "movie" | "tv";
type Registration = { media: Video; id: number };
type Sample = {
  state: "checking" | "download-queued" | "downloading" | "stopped" | "seeding" | null;
  bytesDone: number | null; sizeBytes: number | null; bytesPerSecond: number | null; observedAt: string;
};
type Download = Work & Omit<Sample, "state" | "observedAt"> & {
  torrentId: number; telemetry: "live" | "unknown"; state?: Sample["state"];
  observedAt: string | null; problem: { code: string; message: string } | null;
};
type Feed = {
  id: string; provider: string; mediaType: string; lastSuccessAt: string | null; lastPolledAt: string | null;
  retryAt: string | null; error: ReturnType<typeof explainFailure>; gapSince: string | null; gapDiagnostics: FeedGapDiagnostics | null;
};
export type Storage = {
  media: Video | "book"; root: string | null;
  capacityState: "known" | "unknown" | "not-configured"; identityState: "verified" | "unknown" | "mismatch" | "not-configured";
  totalBytes: number | null; availableBytes: number | null; reason: string;
};
type Acquisition = {
  id: number; job_id: number; target_id: number; title: string | null; latest: boolean;
  active_request: boolean; evicted: boolean;
};
type Movie = Acquisition & {
  tmdb_id: number | null; available: boolean; stage: string; waiting: boolean; acceptsDownload(id: number): boolean;
};
type Tv = Acquisition & {
  entry_id: number; mine: boolean; available: boolean; pending: (string | null)[]; finished: boolean;
  publishing_acquisition: number | null; stage: string | null; batchEpisodeIds?: number[];
  noOffer: boolean; stopped: boolean; waitingForSources?: boolean; waitingPack?: WaitingPack;
};
type Book = { title: string | null; media_type: string | null; stage: string | null; audio_ready: boolean; ebook_ready: boolean };
type Wait = { media: "audio" | "ebook" };

export type Activity = {
  now(): number;
  failedCopies(): { id: string; attempts: number; invalid: boolean; item: ReuseItem }[];
  reuseIncident(id: number): ReuseIncident | null;
  jobs(): Job[];
  recentStops(now: number, exclude: number[]): Job[];
  jobCommands(): { kind: "retry" | "cancel"; job_id: number }[];
  movieAcquisitions(ids: number[]): Movie[];
  tvAcquisitions(ids: number[]): Tv[];
  tvBatchScopes(batches: { jobId: number; entryId: number; episodeIds: number[] }[]): Map<number, string>;
  acquisitionTorrents(media: Video, ids: number[]): { job_id: number; id: number }[];
  statuses(ids: number[]): JobStatus[];
  observe(sources: Registration[], at: number): Promise<{
    observations: Map<string, Sample & { active: boolean; error: ReturnType<typeof explainFailure> }>;
    unknown: number; truncated: boolean;
  }>;
  storage(): Promise<Storage[]>;
  minimumFreeBytes(): number;
  transfers(ids: number[]): Promise<{ jobId: number; registrationId: number | null; snapshot: Sample | null }[] | null>;
  jobWaits(ids: number[]): Map<number, Wait[]>;
  bookJobs(ids: number[]): Map<number, Book>;
  comparison(kind: "tv_shadow_evaluate" | "movie_shadow_evaluate", id: number): { title?: string; completed: boolean };
  newerJobs(ids: number[]): Set<number>;
  mappingIssues(): { requestId: number; title: string; approvedSeasons: number[]; catalogSeasons: number[]; tmdbId: number }[];
  latestSync(): { status: JobStatus; next_run_at: string | null } | null;
  feeds(): Feed[];
  recentJobs?(): Job[];
  decisions(ids: number[]): Map<number, DecisionSummary[]>;
};

const iso = (value: string | null | undefined) => value && Number.isFinite(Date.parse(value)) ? new Date(value).toISOString() : null;
const active = (job: Job) => jobActive(job.status);

function publicJob(job: Job, now: number, retryPending = false): PublicJob {
  return {
    id: job.id, type: job.type, bookId: job.book_id, releaseId: job.release_id,
    attempts: job.attempt_count, maxAttempts: job.max_attempts, ...jobOutcome(job, now, retryPending),
  };
}

export async function operationalView(reads: Activity, { includeJobs }: { includeJobs: boolean }) {
  const now = reads.now();
  const warnings: string[] = [];
  const incidents: Incident[] = [];
  try {
    for (const failure of reads.failedCopies()) {
      const item = reuseItem(failure.item);
      incidents.push({ ...item, key: failure.id, copyDispatchId: failure.id, jobId: null, nextWakeAt: null,
        recovery: "manual-retry", code: failure.invalid ? "invalid-copy-evidence" : "reuse-enqueue-failed",
        detail: (failure.invalid ? "Podible could not read the saved alternatives for this release."
          : `Podible couldn't queue checks for additional trackers after ${failure.attempts} attempts.`)
          + " Retrying checks the alternatives without downloading the original again." });
    }
  } catch { warnings.push("Some cross-seeding failures could not be read."); }
  let jobs: Job[] = [];
  try { jobs = reads.jobs(); }
  catch {
    warnings.push("Execution journal could not be read; active work and failure counts are incomplete.");
    incidents.push({ key: "execution-authority", title: "Execution state unavailable", detail: "The execution journal cannot be read; do not infer an empty queue or successful execution.",
      code: "execution-state-unknown", jobId: null, href: null, recovery: "unknown", nextWakeAt: null });
  }
  const contexts = new Map<number, Context>();
  const torrents = new Map<number, number[]>();
  const byId = new Map(jobs.map(job => [job.id, job]));
  let stopped: Job[] = [];
  try {
    stopped = reads.recentStops(now, [...byId.keys()]).filter(row => row.status === "cancelled");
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
      if (byId.has(row.job_id)) movieTransfers.set(row.job_id, row.acceptsDownload);
      if (!suppressed && row.waiting) waitIds.add(row.job_id);
      if (byId.has(row.job_id)) contexts.set(row.job_id, {
        key: `movie:${row.id}`, title: row.title ?? `Movie target ${row.target_id}`, media: "movie", targetId: row.target_id,
        href: row.tmdb_id ? `/movies/${row.tmdb_id}` : null, stage: row.stage, suppressIncident: Boolean(suppressed),
      });
    }
    for (const row of reads.tvAcquisitions(relevantIds)) {
      const { pending } = row;
      const nothingAiredMissing = pending.every(airDate => !airDate || Date.parse(airDate) > now);
      if (row.latest && row.finished && !row.evicted && pending.length &&
          !row.stopped && (nothingAiredMissing || row.noOffer)) waitIds.add(row.job_id);
      if (!byId.has(row.job_id)) continue;
      if (row.batchEpisodeIds?.length)
        batches.push({ jobId: row.job_id, entryId: row.entry_id, episodeIds: row.batchEpisodeIds });
      const stage = row.stage === "publishing" && row.publishing_acquisition !== row.id ? "publication-queued" : row.stage;
      contexts.set(row.job_id, {
        key: `tv:${row.id}`, title: row.title ?? `TV target ${row.target_id}`, media: "tv", targetId: row.target_id,
        href: row.title !== null && (row.mine || row.available) ? `/tv/library/${row.entry_id}` : null,
        stage: row.waitingForSources ? "pack-pending" : stage,
        ...(row.waitingForSources && row.waitingPack
          ? { waitingPack: row.waitingPack } : {}),
        suppressIncident: !row.latest || !row.active_request || nothingAiredMissing || Boolean(row.evicted),
      });
    }
    for (const [jobId, scope] of reads.tvBatchScopes(batches)) contexts.get(jobId)!.scope = scope;
    for (const media of ["movie", "tv"] as const) {
      for (const { job_id, ...torrent } of reads.acquisitionTorrents(media, activeIds.filter(jobId => contexts.get(jobId)?.media === media))) {
        if (media === "movie" && !movieTransfers.get(job_id)?.(torrent.id)) continue;
        const bindings = torrents.get(job_id) ?? [];
        bindings.push(torrent.id);
        torrents.set(job_id, bindings);
      }
    }
    waiting = reads.statuses([...waitIds]).filter(status => status === "succeeded").length;
  } catch { warnings.push("Some movie/TV acquisition associations could not be read; those operational counts may be incomplete."); }

  const sources: Registration[] = [];
  for (const job of jobs) {
    const context = contexts.get(job.id);
    if (!active(job) || canceled.has(job.id) || (context?.media !== "movie" && context?.media !== "tv")) continue;
    for (const id of torrents.get(job.id) ?? []) sources.push({ media: context.media, id });
  }
  const [inventory, storage] = await Promise.all([reads.observe(sources, now), reads.storage()]);
  const writers = activeIds.filter(id => byId.get(id)?.book_id);
  const parts = writers.length ? await reads.transfers(writers).catch(() => null) : [];
  if (!parts) warnings.push("Book transfers changed or could not be verified.");
  const bookTransfers = new Map<number,NonNullable<typeof parts>>();
  for (const part of parts ?? []) {
    const group = bookTransfers.get(part.jobId) ?? [];
    group.push(part);
    bookTransfers.set(part.jobId,group);
  }
  if (inventory.unknown)
    warnings.push(`Current managed torrent activity could not be verified for ${inventory.unknown} bound source(s); recorded observations are not counted as active downloads or actionable torrent errors.`);
  if (inventory.truncated) warnings.push("Managed torrent inventory exceeded the bounded read budget; current download counts are incomplete.");

  let jobWaits = new Map<number, Wait[]>();
  try { jobWaits = reads.jobWaits(jobs.filter(job => active(job) && job.type === "acquire" && job.book_id).slice(0, 100).map(job => job.id)); }
  catch { warnings.push("Some scheduled search reasons could not be read; no provider wait is inferred."); }
  const bookJobs = reads.bookJobs([...jobs,...stopped].filter(job => job.book_id).map(job => job.id));
  const inspecting = (job: Job) => job.type === "acquire" && bookJobs.get(job.id)?.stage === "inspect";
  function contextFor(job: Job): Context {
    const associated = contexts.get(job.id);
    if (associated) return associated;
    if (job.type === "tv_sync") return { key: `job:${job.id}`, title: "TV request sync", media: "system", targetId: null,
      href: null, stage: "Import approved Seerr TV seasons", suppressIncident: false };
    if (job.type === "tv_shadow_evaluate" || job.type === "movie_shadow_evaluate") {
      const comparison = job.caseId ? reads.comparison(job.type, job.caseId) : null;
      const name = comparison?.title;
      const kind = job.type === "tv_shadow_evaluate" ? "Sonarr" : "Radarr";
      return { key: `job:${job.id}`, title: name ? `${name}: ${kind} comparison` : `${kind} comparison`,
        media: "system", targetId: null, href: null, stage: `Compare imports with ${kind}`,
        suppressIncident: !!comparison?.completed };
    }
    if (job.book_id) {
      const book = bookJobs.get(job.id);
      const media = book?.media_type ? [book.media_type] : job.media ?? ["audio", "ebook"];
      const ready = (kind: string) => kind === "audio" ? Boolean(book?.audio_ready) : kind === "ebook" && Boolean(book?.ebook_ready);
      const available = book?.title != null && media.every(ready);
      const formats = media.map(kind => kind === "audio" ? "audiobook" : kind === "ebook" ? "ebook" : "edition").join(" and ");
      const waits = (jobWaits.get(job.id) ?? []).filter(wait => !ready(wait.media));
      const stage = waits.length ? `Waiting for providers before retrying the ${waits.map(wait => wait.media === "audio" ? "audiobook" : "ebook").join(" and ")} search.`
        : job.type === "import" || inspecting(job) ? `Importing the ${formats}`
        : bookTransfers.has(job.id) ? "downloading"
        : job.type === "acquire" ? `Finding ${formats} editions`
        : "Updating this book";
      return { key: `job:${job.id}`, title: book?.title ?? "Unavailable book title", media: "book", targetId: job.book_id,
        href: book?.title != null ? `/book/${job.book_id}` : null, stage,
        suppressIncident: ["acquire", "download", "import"].includes(job.type) && available };
    }
    return { key: `job:${job.id}`, title: job.type.replaceAll("_", " "), media: "system", targetId: null, href: null, stage: job.type, suppressIncident: false };
  }
  const acquisitions: Work[] = [], downloads: Download[] = [];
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
    for (const { registrationId: torrentId, snapshot } of inspecting(job) ? [] : bookTransfers.get(job.id) ?? []) {
      if (torrentId === null || registrations.has(torrentId)) continue;
      registrations.add(torrentId);
      downloads.push({ ...work, key: `${work.key}:torrent:${torrentId}`, job: view, torrentId,
        bytesDone: snapshot?.bytesDone ?? null, sizeBytes: snapshot?.sizeBytes ?? null,
        bytesPerSecond: snapshot?.bytesPerSecond ?? null, observedAt: snapshot?.observedAt ?? null,
        state: snapshot?.state,
        telemetry: snapshot ? "live" : "unknown", problem: null });
    }
    if (active(job)) for (const torrentId of torrents.get(job.id) ?? []) {
      if (work.media !== "movie" && work.media !== "tv") continue;
      const observed = inventory.observations.get(`${work.media}:${torrentId}`);
      if (!observed?.active) continue;
      const classified = observed.error;
      const problem = classified?.code === "tracker-client-not-allowed" ? classified : observed.error
        ? { code: "torrent-tracker-or-storage", message: "The private managed client currently reports a tracker or storage problem. Exact cause is unknown from its status; inspect tracker requirements and local storage." }
        : null;
      downloads.push({ ...work, key: `${work.key}:torrent:${torrentId}`, job: view, torrentId,
        bytesDone: observed.bytesDone, sizeBytes: observed.sizeBytes, bytesPerSecond: observed.bytesPerSecond,
        observedAt: observed.observedAt, telemetry: "live", problem, state: observed.state });
      if (problem && !suppressIncident && view.error?.code !== problem.code)
        incidents.push({ key: `torrent:${torrentId}`, title: work.title, detail: problem.message, code: problem.code,
          jobId: job.id, href: work.href, recovery: view.recovery, nextWakeAt: view.nextWakeAt });
    }
    if (!mayHaveIncident || suppressIncident || superseded || retryPending.has(job.id)) continue;
    const comparison = job.type === "tv_shadow_evaluate" || job.type === "movie_shadow_evaluate";
    const error = comparison ? { code: "comparison-failed", message: job.type === "tv_shadow_evaluate"
      ? "The independent Sonarr comparison could not finish inspecting episode mappings. This comparison does not change downloads or your Plex library."
      : "The independent Radarr comparison could not finish. This comparison does not change downloads or your Plex library." }
      : view.error ?? explainFailure("Operation failed")!;
    const reuse = job.type === "torrent_reuse" && job.status === "failed" ? describeReuseIncident(reads.reuseIncident(job.id)) : null;
    incidents.push({ key: `job:${job.id}`, title: reuse?.title ?? work.title, detail: reuse?.detail ?? error.message, code: reuse?.code ?? error.code,
      jobId: job.id, href: reuse ? reuse.href : work.href, recovery: view.recovery, nextWakeAt: view.nextWakeAt });
  }
  let feeds: (Feed & { state: "cooldown" | "unavailable" | "healthy" | "unknown"; nextPollAt: string | null; gap: boolean })[] = [];
  try {
    for (const issue of reads.mappingIssues())
      incidents.push({ key: `tv-season-mapping:${issue.requestId}`, title: issue.title, code: "tv-season-mapping",
        detail: `Podible is matching the episodes in Seerr seasons ${issue.approvedSeasons.join(", ")} to the TV catalog's seasons ${issue.catalogSeasons.filter(season => season !== 0).join(", ") || "(not yet available)"}. A complete reliable match is not ready yet. Your request is saved. Other requests can continue.`,
        jobId: null, href: `/tv/${issue.tmdbId}`, recovery: "unknown", nextWakeAt: null });
  } catch { warnings.push("Unresolved TV season mappings could not be read; the saved approvals remain unchanged."); }
  try {
    const feedJob = reads.latestSync();
    const nextPollAt = feedJob && jobActive(feedJob.status) ? iso(feedJob.next_run_at) : null;
    feeds = reads.feeds().map((feed) => {
      const retryAt = iso(feed.retryAt), error = feed.error;
      const state = retryAt && Date.parse(retryAt) > now ? "cooldown" as const : error ? "unavailable" as const : feed.lastSuccessAt ? "healthy" as const : "unknown" as const;
      if (error) incidents.push({ key: `feed:${feed.id}`, title: feed.provider, detail: error.message, code: error.code,
        jobId: null, href: "/movie-dual-write", recovery: nextPollAt ? "scheduled-wake" : "unknown", nextWakeAt: nextPollAt });
      return { ...feed, state, lastSuccessAt: iso(feed.lastSuccessAt), lastPolledAt: iso(feed.lastPolledAt),
        retryAt, nextPollAt, gap: Boolean(feed.gapSince), gapSince: iso(feed.gapSince) };
    });
  } catch { warnings.push("Provider feed observations are unavailable; provider health is unknown."); }
  const low = storage.filter(store => store.capacityState === "known" && store.identityState !== "mismatch" &&
    underPressure(store.availableBytes, reads.minimumFreeBytes()));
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
  if (includeJobs && reads.recentJobs) {
    try { recentJobs = reads.recentJobs().map((job) => publicJob(canceled.has(job.id) ? { ...job, status: "cancelled" } : job, now, !canceled.has(job.id) && retryPending.has(job.id))); }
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
