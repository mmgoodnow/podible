import { jobActive } from "../job-outcome";
import { tvDecisionProgress } from "./decision";
import { z } from "zod";
import type { JobStatus } from "../app-types";
import type { TvRepo } from "./repo";
import type { TvClaimItem } from "../db/lifecycle/publication-reads";
import type { TvAcquisition, TvEpisode, TvEvent } from "./types";
import type { AdminTorrentObservation } from "../runtime/admin-torrents";

const stage = z.enum(["ready", "queued", "searching", "downloading", "verifying", "publishing", "pack-pending", "waiting", "failed", "upcoming"]);
const count = z.number().int().nonnegative().safe();
export const episodeStatesSchema = z.array(z.object({
  id: count.positive(), state: z.enum(["ready", "upcoming", "waiting", "active", "retrying", "failed"]),
}));

type Operations = ReadonlyMap<number, { status: JobStatus; watching: boolean }>;
export function episodeStates(items: TvClaimItem[], operations: Operations,
  available?: ReadonlySet<number>, now = Date.now()): z.infer<typeof episodeStatesSchema> {
  return items.map(item => {
    const id = item.episode_id;
    const operation = item.attempt_id === null ? undefined : operations.get(item.attempt_id);
    const status = operation?.status;
    if (item.version_id !== null || available?.has(id)) return { id, state: "ready" };
    if (!item.air_date || Date.parse(item.air_date) > now) return { id, state: "upcoming" };
    if (!item.finished_at && !operation?.watching && jobActive(status))
      return { id, state: item.reason === "recovery" ? "retrying" : "active" };
    return { id, state: status === "failed" || status === "cancelled" ? "failed" : "waiting" };
  });
}
const downloadSample = z.object({ bytesDone: count, sizeBytes: count.positive(), bytesPerSecond: count.nullable(),
  lastReportedAt: z.iso.datetime().optional() });
const download = downloadSample.extend({ etaSeconds: count.nullable() });
const observation = downloadSample.omit({ bytesPerSecond: true, lastReportedAt: true }).extend({
  state: z.literal("downloading"), complete: z.literal(false), seedOnly: z.boolean().optional(),
  downloadBytesPerSecond: count.nullable(), observedAt: z.string(),
});
const episodeProgress = z.object({ id: count, number: count, title: z.string(), airDate: z.string().nullable(),
  status: z.enum(["ready", "upcoming", "missing", "queued", "searching", "downloading", "verifying", "publishing", "pack-pending"]),
  lastAttempt: z.object({ at: z.string(), outcome: z.enum(["no-match", "stopped", "not-published"]) }).nullable(),
  retryRequestId: count.positive().nullable(),
});
type Transfer = z.infer<typeof downloadSample>;
const TRANSFER_MAX_AGE_MS = 60_000;
export const tvRequestProgressSchema = z.object({
  episodeStates: episodeStatesSchema,
  activeBatches: z.number().int().nonnegative(),
  searchableAiredEpisodes: z.number().int().nonnegative(),
  lastAttemptAt: z.string().nullable(), lastPublishedAt: z.string().nullable(),
  download: download.nullable(),
  seasons: z.array(z.object({ seasonNumber: z.number().int().nonnegative(), total: z.number().int().nonnegative(),
    available: z.number().int().nonnegative(), future: z.number().int().nonnegative(), stage,
    download: download.nullable(), episodes: z.array(episodeProgress) })),
});

function summarize(transfers: { torrentId: number; sample: Transfer }[]): z.infer<typeof download> | null {
  const unique = [...new Map(transfers.map(t => [t.torrentId, t.sample])).values()];
  if (!unique.length) return null;
  const bytesDone = unique.reduce((sum, t) => sum + t.bytesDone, 0);
  const sizeBytes = unique.reduce((sum, t) => sum + t.sizeBytes, 0);
  const bytesPerSecond = unique.some(t => t.bytesPerSecond === null) ? null
    : unique.reduce((sum, t) => sum + t.bytesPerSecond!, 0);
  // The last download to finish determines the ETA, not the combined speed.
  const etaSeconds = unique.some(t => !t.bytesPerSecond) ? null
    : unique.reduce((slowest, t) => Math.max(slowest, Math.ceil((t.sizeBytes - t.bytesDone) / t.bytesPerSecond!)), 0);
  const lastReportedAt = unique.flatMap(t => t.lastReportedAt ? [t.lastReportedAt] : []).sort()[0];
  const parsed = download.safeParse({ bytesDone, sizeBytes, bytesPerSecond, etaSeconds, ...(lastReportedAt ? { lastReportedAt } : {}) });
  return parsed.success ? parsed.data : null;
}

type LiveTransfer = Pick<AdminTorrentObservation, "state" | "active" | "seedOnly" | "bytesDone" | "sizeBytes" | "bytesPerSecond">;
type ProgressInput = {
  episodes: TvEpisode[]; items: TvClaimItem[]; available: ReadonlySet<number>; events: TvEvent[]; acquisitions: TvAcquisition[];
  operations: Operations;
  readTransfers?: TvRepo["requestDownloadObservations"];
  readPublishingEpisodes?: TvRepo["publishingEpisodeIds"];
  requestByEpisode?: ReadonlyMap<number, number>;
};

function prepareWork({ episodes, items, available, events, acquisitions, operations }: ProgressInput) {
  const latestEvents = new Map(events.flatMap(e => e.acquisitionId === null ? [] : [[e.acquisitionId, e] as const]));
  const missing = episodes.filter(ep => !available.has(ep.id));
  const scope = new Map<number, Set<number>>();
  for (const item of items) {
    if (item.attempt_id === null || available.has(item.episode_id)) continue;
    const ids = scope.get(item.attempt_id) ?? new Set<number>();
    ids.add(item.episode_id);
    scope.set(item.attempt_id, ids);
  }
  const work = acquisitions.filter(a => scope.has(a.id)).map(a => {
    const operation = operations.get(a.id);
    const status = operation?.status;
    const last = latestEvents.get(a.id);
    const scoped = tvDecisionProgress(a.decision_json, last?.stage);
    const current = !a.finished_at && !operation?.watching && jobActive(status);
    const runningStage = scoped.waitingForSources ? "pack-pending" : last?.stage === "downloading" || last?.stage === "verifying" || last?.stage === "publishing"
      ? last.stage : last?.stage === "searching" || last?.stage === "selecting" || last?.stage === "replacing" ? "searching" : "queued";
    return { id: a.id, ids: scope.get(a.id)!, current, last,
      finishedAt: a.finished_at, failed: status === "failed", blockedCode: scoped.blockedCode,
      stage: current ? runningStage : status === "failed" ? "failed" : "waiting" } as const;
  });
  const activeWork = work.filter(w => w.current);
  const downloading = new Map(activeWork.filter(w => w.stage === "downloading").map(w => [w.id, w]));
  return { missing, work, activeWork, downloading };
}

function currentTransferRows(downloading: ReturnType<typeof prepareWork>["downloading"], readTransfers: ProgressInput["readTransfers"], now: number) {
  return (downloading.size ? readTransfers?.([...downloading.keys()]) ?? [] : []).flatMap(row => {
    const batch = downloading.get(row.acquisitionId);
    if (!batch?.last) return [];
    try {
      const result = observation.safeParse(JSON.parse(row.observation));
      if (!result.success) return [];
      const value = result.data, observed = Date.parse(value.observedAt), age = now - observed;
      if (value.seedOnly || value.bytesDone >= value.sizeBytes || !Number.isFinite(age) || age < 0
        || observed < Date.parse(batch.last.createdAt)) return [];
      return [{ row, ids: batch.ids, value, observed }];
    } catch { return []; }
  });
}

/** Scope the daemon read to still-current download attempts, then project public progress once. */
export function prepareTvRequestProgress(input: ProgressInput) {
  const now = Date.now();
  const { missing, work, activeWork, downloading } = prepareWork(input);
  const rows = currentTransferRows(downloading, input.readTransfers, now);
  return {
    bindings: rows.map(({ row }) => row),
    project(liveTransfers?: ReadonlyMap<number, LiveTransfer>): z.infer<typeof tvRequestProgressSchema> {
      const transfers = rows.flatMap<{ torrentId: number; ids: Set<number>; sample: Transfer }>(({ row, ids, value, observed }) => {
        const live = liveTransfers?.get(row.torrentId);
        if (live) {
          if (live.seedOnly || !["downloading", "download-queued"].includes(live.state)
            || !live.active || live.sizeBytes <= 0 || live.bytesDone >= live.sizeBytes) return [];
          return [{ torrentId: row.torrentId, ids, sample: {
            bytesDone: live.bytesDone, sizeBytes: live.sizeBytes, bytesPerSecond: live.bytesPerSecond,
          } }];
        }
        const stale = now - observed > TRANSFER_MAX_AGE_MS;
        return [{ torrentId: row.torrentId, ids, sample: {
          bytesDone: value.bytesDone, sizeBytes: value.sizeBytes,
          bytesPerSecond: stale ? null : value.downloadBytesPerSecond,
          ...(stale ? { lastReportedAt: new Date(observed).toISOString() } : {}),
        } }];
      });
      return projectProgress(input, { missing, work, activeWork }, transfers, now);
    },
  };
}

export function tvRequestProgress(input: ProgressInput) {
  return prepareTvRequestProgress(input).project();
}

function projectProgress({ episodes, items, available, operations, events, acquisitions, readTransfers, readPublishingEpisodes, requestByEpisode }: ProgressInput,
  { missing, work, activeWork }: Pick<ReturnType<typeof prepareWork>, "missing" | "work" | "activeWork">,
  transfers: { torrentId: number; ids: Set<number>; sample: Transfer }[], now: number): z.infer<typeof tvRequestProgressSchema> {
  const queuedIds = new Set(activeWork.flatMap(w => [...w.ids]));
  const attemptsByEpisode = new Map<number, NonNullable<z.infer<typeof episodeProgress>["lastAttempt"]>>();
  if (readTransfers) for (const batch of work) {
    if (batch.current || !batch.last || (!batch.finishedAt && !batch.failed)) continue;
    const outcome = batch.last.stage === "blocked" ? batch.blockedCode ?? "stopped"
      : batch.failed ? "stopped" : "not-published";
    const at = batch.finishedAt ?? batch.last.createdAt;
    for (const id of batch.ids) {
      const prior = attemptsByEpisode.get(id);
      if (!prior || at > prior.at) attemptsByEpisode.set(id, { at, outcome });
    }
  }
  const activeByEpisode = new Map<number, (typeof activeWork)[number]>();
  const publishingIds = activeWork.filter(batch => batch.stage === "publishing").map(batch => batch.id);
  const publishing = new Map<number, number[]>();
  if (publishingIds.length) for (const { acquisitionId, episodeId } of readPublishingEpisodes?.(publishingIds) ?? []) {
    const ids = publishing.get(acquisitionId) ?? [];
    ids.push(episodeId);
    publishing.set(acquisitionId, ids);
  }
  for (const batch of activeWork) {
    const scope = batch.stage === "publishing" ? publishing.get(batch.id) ?? [] : batch.ids;
    for (const id of scope) if (batch.ids.has(id) && !activeByEpisode.has(id)) activeByEpisode.set(id, batch);
  }
  const searchableAiredEpisodes = missing.filter(ep =>
    ep.airDate && Date.parse(ep.airDate) <= now && !queuedIds.has(ep.id)).length;
  const seasons = [...new Set(episodes.flatMap(ep => ep.numbering.filter(n => n.scheme === "tvdb:aired" && n.season !== null).map(n => n.season!)))].sort((a,b) => a-b);
  return {
    episodeStates: episodeStates(items, operations, available, now),
    activeBatches: activeWork.length,
    searchableAiredEpisodes,
    download: summarize(transfers),
    lastAttemptAt: events.filter(e => e.stage === "searching" && e.acquisitionId !== null && acquisitions.some(a => a.id === e.acquisitionId)).at(-1)?.createdAt ?? null,
    lastPublishedAt: available.size ? events.filter(e => e.stage === "available").at(-1)?.createdAt ?? null : null,
    seasons: seasons.map(seasonNumber => {
      const members = episodes.filter(ep => ep.numbering.some(n => n.scheme === "tvdb:aired" && n.season === seasonNumber));
      const ready = members.filter(ep => available.has(ep.id)).length;
      const pending = members.filter(ep => !available.has(ep.id));
      const upcoming = (ep: TvEpisode) => !ep.airDate || Date.parse(ep.airDate) > now;
      const future = pending.filter(upcoming).length;
      const matching = work.filter(w => pending.some(ep => w.ids.has(ep.id)));
      const active = matching.find(w => w.current);
      const seasonDownload = summarize(transfers.filter(t => pending.some(ep => t.ids.has(ep.id))));
      return { seasonNumber, total: members.length, available: ready, future,
        stage: ready === members.length ? "ready" : seasonDownload ? "downloading"
          : active?.stage ?? (future === pending.length ? "upcoming" : matching[0]?.stage ?? "waiting"),
        download: seasonDownload,
        episodes: readTransfers ? members.flatMap(ep => {
          const number = ep.numbering.find(n => n.scheme === "tvdb:aired" && n.season === seasonNumber)?.episode;
          if (number == null) return [];
          const batch = activeByEpisode.get(ep.id);
          const activeStage = batch?.stage;
          const canRetry = !available.has(ep.id) && ep.airDate && Date.parse(ep.airDate) <= now
            && !queuedIds.has(ep.id);
          return [{ id: ep.id, number, title: ep.title, airDate: ep.airDate,
            lastAttempt: available.has(ep.id) || upcoming(ep) || activeStage ? null : attemptsByEpisode.get(ep.id) ?? null,
            retryRequestId: canRetry ? requestByEpisode?.get(ep.id) ?? null : null,
            status: available.has(ep.id) ? "ready" as const : upcoming(ep) ? "upcoming" as const
              : !activeStage || activeStage === "waiting" || activeStage === "failed" ? "missing" as const : activeStage }];
        }).sort((a, b) => a.number - b.number || a.id - b.id) : [] };
    }),
  };
}
