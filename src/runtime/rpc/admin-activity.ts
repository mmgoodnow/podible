import type { Database } from "bun:sqlite";
import { settings as configuration } from "../persistence/accounts";
import { operations } from "../persistence/jobs";
import { activityReads } from "../persistence/queries";
import { releaseInbox } from "../persistence/transfers";
import { movieShadow, tvShadow } from "../persistence/video";
import { downloadBindings } from "./book-inputs";
import { createHash } from "node:crypto";
import { promises as fs } from "node:fs";
import path from "node:path";
import { z } from "zod";
import type { AppSettings } from "@podible/application/settings-schema";
import type { JobRow } from "../../app-types";
import type { Activity, Storage } from "../../application/admin-activity";
import { labelSanitizer } from "../../application/plex-selection";
import type { JobStore } from "../../db/job-store";
import type { SettingsStore } from "../../db/settings-store";
import { explainFailure } from "../../job-outcome";
import { bookDownloadClient } from "../../media/book-torrents";
import { readFeedGapDiagnostics } from "../../media/feed-gap";
import { failedCopyDispatches } from "../../media/reuse-dispatch";
import { seerrInstance } from "../../media/seerr";
import type { TorrentClient } from "../../media/torrent-client";
import { assertVideoStorage } from "../../media/video-storage";
import { movieProgress } from "../../movies/acquisition-state";
import { tvDecisionProgress } from "../../tv/decision";
import { tvSeerrMappingIssues } from "../../tv/sync";
import { readBookTransfers } from "../acquisition-transfer";
import { adminTorrentKey, readAdminTorrents, type AdminTorrentSource, type AdminTransmissionReader } from "../admin-torrents";
import { bindIncidents } from "./activity-reuse-incident";

const count = z.number().int().nonnegative().safe();
const positiveId = z.number().int().positive().safe();
const dates = z.array(z.string().nullable());

async function storageView(repo: Pick<SettingsStore, "getJsonState">, settings: AppSettings): Promise<Storage[]> {
  const label = labelSanitizer(settings);
  const roots = [{ media: "book" as const, root: settings.libraryRoot },
    { media: "movie" as const, root: settings.movies.managedRoot }, { media: "tv" as const, root: settings.tv.managedRoot }];
  const result: Storage[] = [];
  for (const { media, root } of roots) {
    const row: Storage = { media, root: root ? label(root) : null,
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

function jobSummary(job: JobRow) {
  return {
    id: job.id, type: job.type, status: job.status, book_id: job.book_id, release_id: job.release_id,
    attempt_count: job.attempt_count, max_attempts: job.max_attempts, next_run_at: job.next_run_at,
    error: explainFailure(job.error)?.code ?? null,
  };
}

function jobContext(job: JobRow) {
  const summary = jobSummary(job);
  try {
    if (job.type === "tv_shadow_evaluate" || job.type === "movie_shadow_evaluate")
      return { ...summary, caseId: positiveId.safeParse(JSON.parse(job.payload_json ?? "{}").caseId).data };
    if (job.book_id) {
      const media: unknown = JSON.parse(job.payload_json ?? "{}").media;
      if (Array.isArray(media) && media.length)
        return { ...summary, media: media.map(value => value === "audio" || value === "ebook" ? value : "edition") };
    }
  } catch { /* Unknown payloads stay unnamed. */ }
  return summary;
}

export function bindActivity(db: Database, jobs: JobStore, transmission?: AdminTransmissionReader | null, bookClient?: TorrentClient) {
  const activity = activityReads(db);
  const config = configuration(db);
  const state = { getJsonState: config.getJsonState.bind(config) };
  const queue = operations(db);
  const failures = { operations: { failed: queue.failed.bind(queue) } };
  const { reuseTitle, readIncident } = bindIncidents(db, jobs);
  const inspection = downloadBindings(db);
  const transfers = {
    activeBookDownloads: jobs.activeBookDownloads.bind(jobs),
    bookReleases: inspection.bookReleases,
    bookTorrents: { get: inspection.bookTorrents.get },
  };
  const shows = tvShadow(db, jobs);
  const films = movieShadow(db, jobs);
  const inbox = releaseInbox(db);

  return function forViewer(settings: () => AppSettings, userId: number, includeJobs: boolean, now: () => number): Activity {
    const bindings = new Map<string, AdminTorrentSource>();
    const reuse = new Map<number, string | null>();
    let sanitize: ReturnType<typeof labelSanitizer> | undefined;
    const label = (value: string) => (sanitize ??= labelSanitizer(settings()))(value);
    return {
      now,
      failedCopies: () => failedCopyDispatches(failures).map(({ id, attempts, invalid, scope }) => ({
        id, attempts, invalid, item: scope ? reuseTitle(scope, label) : null,
      })),
      reuseIncident: id => readIncident(id, reuse.get(id) ?? null, settings().prowlarr.url, label),
      jobs: () => jobs.listActivityJobs().map(job => {
        if (job.type === "torrent_reuse" && job.status === "failed") reuse.set(job.id, job.payload_json);
        return jobContext(job);
      }),
      recentStops(at, exclude) {
        const seen = new Set(exclude);
        const ids = activity.recentStopIds(at).filter(id => !seen.has(id));
        const rows = jobs.getJobs(ids);
        return ids.flatMap(id => {
          const row = rows.get(id);
          return row ? [jobContext(row)] : [];
        });
      },
      jobCommands: () => activity.jobCommands().map(({ kind, job_id }) => ({ kind, job_id })),
      movieAcquisitions: ids => activity.movieAcquisitions(ids).map(row => {
        const progress = movieProgress(row.stage, Boolean(row.finished_at), row.decision_json);
        return {
          id: row.id, job_id: row.job_id, target_id: row.target_id, title: row.title && label(row.title),
          latest: !!row.latest, active_request: !!row.active_request, evicted: !!row.evicted,
          tmdb_id: row.tmdb_id, available: !!row.available, stage: progress.stage,
          waiting: progress.waiting, acceptsDownload: progress.acceptsDownload,
        };
      }),
      tvAcquisitions: ids => activity.tvAcquisitions(ids).map(row => {
        const decision = tvDecisionProgress(row.decision_json, row.stage);
        return {
          id: row.id, job_id: row.job_id, target_id: row.target_id, title: row.title && label(row.title),
          latest: !!row.latest, active_request: !!row.active_request, evicted: !!row.evicted,
          entry_id: row.entry_id, mine: row.request_user_id === userId, available: !!row.available,
          pending: dates.parse(JSON.parse(row.missing_dates)), finished: !!row.finished_at,
          publishing_acquisition: row.publishing_acquisition, stage: row.stage,
          batchEpisodeIds: decision.batchEpisodeIds, waitingForSources: decision.waitingForSources,
          waitingPack: decision.waitingPack && { ...decision.waitingPack, title: label(decision.waitingPack.title) },
          noOffer: decision.blockedCode === "no-match" || decision.selection?.title === null,
          stopped: decision.blockedCode === "stopped",
        };
      }),
      tvBatchScopes: batches => activity.tvBatchScopes(batches),
      acquisitionTorrents: (media, ids) => activity.acquisitionTorrents(media, ids).map(({ job_id, ...binding }) => {
        const source = { media, binding };
        bindings.set(adminTorrentKey(source), source);
        return { job_id, id: binding.id };
      }),
      statuses: ids => [...jobs.getJobStatuses(ids).values()],
      async observe(registrations, at) {
        const selected = registrations.flatMap(({ media, id }) => {
          const source = bindings.get(`${media}:${id}`);
          return source ? [source] : [];
        });
        const inventory = await readAdminTorrents(selected, settings(), at, transmission);
        return {
          unknown: inventory.unknown, truncated: inventory.truncated,
          observations: new Map([...inventory.observations].map(([key, row]) => [key, {
            active: row.active, bytesDone: row.bytesDone, sizeBytes: row.sizeBytes, bytesPerSecond: row.bytesPerSecond,
            observedAt: row.observedAt, state: row.state, error: explainFailure(row.error),
          }])),
        };
      },
      storage: () => storageView(state, settings()),
      minimumFreeBytes: () => settings().retention.minimumFreeBytes,
      async transfers(ids) {
        const readings = await readBookTransfers(transfers, ids, id => bookDownloadClient(inspection, bookClient, id), 100);
        return readings && readings.map(({ row, snapshot }) => ({
          jobId: row.job_id, registrationId: row.registration_id,
          snapshot: snapshot && {
            bytesDone: snapshot.bytesDone, sizeBytes: snapshot.sizeBytes,
            bytesPerSecond: snapshot.downloadBytesPerSecond, observedAt: snapshot.observedAt,
            state: snapshot.state === "inactive" ? null : snapshot.state,
          },
        }));
      },
      jobWaits: ids => new Map([...jobs.jobWaits(ids)].map(([id, waits]) => [id, waits.map(({ media }) => ({ media }))])),
      bookJobs: ids => new Map([...activity.bookJobs(ids)].map(([id, book]) => [id, {
        stage: book.stage, title: book.title && label(book.title), media_type: book.media_type,
        audio_ready: !!book.audio_ready, ebook_ready: !!book.ebook_ready,
      }])),
      comparison(kind, id) {
        const tv = kind === "tv_shadow_evaluate" ? shows.get(id) : null;
        const movie = kind === "movie_shadow_evaluate" ? films.get(id) : null;
        const title = tv?.input.entry.title ?? movie?.input.observation.movie.title;
        return { title: title && label(title), completed: Boolean(tv?.result || movie?.result) };
      },
      newerJobs: ids => activity.newerJobs(ids),
      mappingIssues() {
        const url = settings().movies.seerr.url;
        if (!url) return [];
        return tvSeerrMappingIssues(state, seerrInstance(url)).map(issue => ({
          requestId: issue.requestId, title: label(issue.title), tmdbId: issue.tmdbId,
          catalogSeasons: issue.catalogSeasons, approvedSeasons: issue.approvedSeasons,
        }));
      },
      latestSync() {
        const job = jobs.latestJobByType("indexer_feed_sync");
        return job && { status: job.status, next_run_at: job.next_run_at };
      },
      feeds: () => inbox.feeds().map(feed => ({
        id: label(feed.id), provider: label(feed.provider), mediaType: label(feed.media_type),
        lastSuccessAt: feed.last_success_at, lastPolledAt: feed.last_polled_at, retryAt: feed.retry_at,
        error: explainFailure(feed.last_error), gapSince: feed.gap_since, gapDiagnostics: readFeedGapDiagnostics(feed.gap_diagnostics_json),
      })),
      ...(includeJobs ? { recentJobs: () => jobs.listRecentJobs(30).map(jobSummary) } : {}),
      decisions: ids => activity.decisions(ids),
    };
  };
}
