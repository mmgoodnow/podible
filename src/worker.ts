import { createOperationRuntime } from "./worker/operation-runtime";
import { startOperationWorker } from "./worker/operations";
import { log as workerLog } from "@podible/application/capabilities";
import type { AppSettings } from "@podible/application/settings-schema";
import type { TvRepo } from "./tv/repo";
import { activeFormats } from "./media/formats";
import { createHash } from "node:crypto";
import { scheduleTick, periodicPrefix, type Schedule } from "./application/periodic";
import type { JobName } from "./job-types";
import { hasTorrentStewardshipBindings } from "./media/torrent-stewardship";
import { queuePeriodicJob } from "./worker/periodic";
import { startNotificationDelivery } from "./notifications/delivery";

type ScheduleSource = Parameters<typeof activeFormats>[0] & Parameters<typeof queuePeriodicJob>[0]
  & Parameters<typeof hasTorrentStewardshipBindings>[0] & {
    tv: Pick<TvRepo, "requests">;
    trackerAnnounces: { pendingProvider(): unknown };
    retention: { hasPublications(): boolean };
  };

function bindSchedule(repo: ScheduleSource, settings: AppSettings, recent: boolean): Schedule {
  const { movies: { seerr, shadow, tmdbAccessToken }, tv, prowlarr, torznab } = settings;
  return {
    enqueue({ type, idempotencyKey, maxAttempts }) {
      if (!periodicPrefix({ type, dedupe_key: idempotencyKey, payload_json: null, book_id: null, release_id: null }))
        throw new Error("Not a periodic observation");
      queuePeriodicJob(repo, { type, idempotencyKey, maxAttempts });
    },
    hasBooks: () => repo.catalog.hasBooks(),
    hasMovies: () => repo.movies.hasTargets(),
    hasTv: () => repo.tv.hasTargets(),
    hasStewardshipBindings: () => hasTorrentStewardshipBindings(repo),
    hasPendingAnnounce: () => Boolean(repo.trackerAnnounces.pendingProvider()),
    hasPublications: () => repo.retention.hasPublications(),
    hasNativeSeasons: () => repo.tv.requests().some(request =>
      !request.withdrawn_at && request.request_key.startsWith("native-seasons:")),
    hasActiveFormats: () => activeFormats(repo).length > 0,
    feedIdentity: () => createHash("sha256").update(JSON.stringify([prowlarr, torznab])).digest("hex"),
    recent,
    feedsConfigured: Boolean(prowlarr.url || torznab.length),
    seerr: seerr.url && seerr.apiKey ? { url: seerr.url, minutes: seerr.pollIntervalMinutes } : null,
    shadowMinutes: shadow.enabled ? shadow.pollIntervalMinutes : null,
    tv: { sonarr: Boolean(tv.sonarrUrl && tv.sonarrApiKey), catalog: Boolean(tmdbAccessToken.trim()),
      managed: Boolean(tv.managedRoot && tv.plexSectionId && tv.plexViewPath), minutes: tv.pollIntervalMinutes },
  };
}

/** Periodic work and secondary operations share a single scheduler lifecycle. */
export async function runWorker(
  ctx: Parameters<typeof createOperationRuntime>[0] & Parameters<typeof startOperationWorker>[0] & {
    repo: ScheduleSource & { notifications: { delivery: Parameters<typeof startNotificationDelivery>[0] } };
  },
  options: {
    draining?: () => boolean;
    runtime?: Pick<ReturnType<typeof createOperationRuntime>, "reconcile" | "stop">;
  } = {},
): Promise<void> {
  const runtime = options.runtime ?? createOperationRuntime(ctx);
  const stopNotifications = startNotificationDelivery(ctx.repo.notifications.delivery, message => workerLog(ctx, message));
  const stopOperations = startOperationWorker(ctx, message => workerLog(ctx, message), options.draining);
  try {
    const next = new Map<JobName, number>();
    while (!ctx.shouldStop?.()) {
      try {
        if (!options.draining?.())
          scheduleTick(bindSchedule(ctx.repo, ctx.getSettings(), Boolean(ctx.itemServices?.recent)), next, Date.now());
        await runtime.reconcile();
      } catch (error) {
        workerLog(
          ctx,
          `[execution] worker reconciliation failed: ${String(error)}`,
        );
      }
      await Bun.sleep(100);
    }
  } finally {
    await Promise.all([stopOperations(), runtime.stop(), stopNotifications()]);
  }
}
