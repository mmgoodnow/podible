import { createOperationRuntime } from "./worker/operation-runtime";
import { startOperationWorker } from "./worker/operations";
import { log as workerLog } from "@podible/application/capabilities";
import { type WorkerContext } from "./worker/context";
import { activeFormats } from "./media/formats";
import { createHash } from "node:crypto";
import { scheduleTick, periodicPrefix, type Schedule } from "./application/periodic";
import type { JobName } from "./job-types";
import { hasTorrentStewardshipBindings } from "./media/torrent-stewardship";
import { queuePeriodicJob } from "./worker/periodic";
import { startNotificationDelivery } from "./notifications/delivery";

function bindSchedule(ctx: WorkerContext): Schedule {
  const { repo } = ctx;
  const { movies: { seerr, shadow, tmdbAccessToken }, tv, prowlarr, torznab } = ctx.getSettings();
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
    recent: Boolean(ctx.itemServices?.recent),
    feedsConfigured: Boolean(prowlarr.url || torznab.length),
    seerr: seerr.url && seerr.apiKey ? { url: seerr.url, minutes: seerr.pollIntervalMinutes } : null,
    shadowMinutes: shadow.enabled ? shadow.pollIntervalMinutes : null,
    tv: { sonarr: Boolean(tv.sonarrUrl && tv.sonarrApiKey), catalog: Boolean(tmdbAccessToken.trim()),
      managed: Boolean(tv.managedRoot && tv.plexSectionId && tv.plexViewPath), minutes: tv.pollIntervalMinutes },
  };
}

/** Periodic work and secondary operations share a single scheduler lifecycle. */
export async function runWorker(
  ctx: WorkerContext,
  options: {
    draining?: () => boolean;
    runtime?: Pick<ReturnType<typeof createOperationRuntime>, "reconcile" | "stop">;
    processJob?: typeof import("./worker/dispatcher").processJob;
  } = {},
): Promise<void> {
  const runtime = options.runtime ?? createOperationRuntime(ctx, undefined, undefined, { processJob: options.processJob });
  const stopNotifications = startNotificationDelivery(ctx.repo.notifications.delivery, message => workerLog(ctx, message));
  const stopOperations = startOperationWorker(ctx, message => workerLog(ctx, message), options.draining);
  try {
    const next = new Map<JobName, number>();
    while (!ctx.shouldStop?.()) {
      try {
        if (!options.draining?.()) scheduleTick(bindSchedule(ctx), next, Date.now());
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
