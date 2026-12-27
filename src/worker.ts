import { createOperationRuntime } from "./worker/operation-runtime";
import { startOperationWorker } from "./worker/operations";
import { log as workerLog } from "@podible/application/capabilities";
import type { AppSettings } from "@podible/application/settings-schema";
import type { Database } from "bun:sqlite";
import { notifications } from "./runtime/persistence/accounts";
import { catalog } from "./runtime/persistence/books";
import { retention } from "./runtime/persistence/lifecycle";
import { readStewardshipInventory } from "./runtime/persistence/queries";
import { trackerAnnounces } from "./runtime/persistence/transfers";
import { movies, tv } from "./runtime/persistence/video";
import { workerStore } from "./worker/connection";
import { activeFormats } from "./media/formats";
import { createHash } from "node:crypto";
import { scheduleTick, periodicPrefix, type Schedule } from "./application/periodic";
import type { ServiceKind } from "./service-operations";
import { hasTorrentStewardshipBindings } from "./media/torrent-stewardship";
import { queuePeriodic } from "./worker/periodic";
import { startNotificationDelivery } from "./notifications/delivery";

export function bindSchedule(db: Database) {
  const repository = workerStore(db);
  const queue = {
    transaction: repository.transaction.bind(repository),
    latestJobByDedupePrefix: repository.latestJobByDedupePrefix.bind(repository),
    schedule: repository.schedule.bind(repository),
  };
  const books = catalog(db, repository), films = movies(db), series = tv(db);
  const inventory = {
    catalog: { hasBooks: books.hasBooks.bind(books) },
    movies: { hasTargets: films.hasTargets.bind(films) },
    tv: { hasTargets: series.hasTargets.bind(series) },
  };
  const stewardship = { readStewardshipInventory: readStewardshipInventory(db) };
  const announces = trackerAnnounces(db), policy = retention(db);
  const observations: Pick<Schedule, "enqueue" | "hasBooks" | "hasMovies" | "hasTv" | "hasStewardshipBindings"
    | "hasPendingAnnounce" | "hasPublications" | "hasNativeSeasons" | "hasActiveFormats"> = {
    enqueue({ type, idempotencyKey, maxAttempts }) {
      if (!periodicPrefix({ type, dedupe_key: idempotencyKey, payload_json: null, book_id: null, release_id: null }))
        throw new Error("Not a periodic observation");
      queuePeriodic(queue, { type, idempotencyKey, maxAttempts });
    },
    hasBooks: inventory.catalog.hasBooks,
    hasMovies: inventory.movies.hasTargets,
    hasTv: inventory.tv.hasTargets,
    hasStewardshipBindings: () => hasTorrentStewardshipBindings(stewardship),
    hasPendingAnnounce: () => Boolean(announces.pendingProvider()),
    hasPublications: () => policy.hasPublications(),
    hasNativeSeasons: () => series.requests().some(request =>
      !request.withdrawn_at && request.request_key.startsWith("native-seasons:")),
    hasActiveFormats: () => activeFormats(inventory).length > 0,
  };
  return (settings: AppSettings, recent: boolean): Schedule => ({ ...observations, ...scheduleSettings(settings, recent) });
}

function scheduleSettings(settings: AppSettings, recent: boolean) {
  const { movies: { seerr, tmdbAccessToken }, tv, prowlarr, torznab } = settings;
  return {
    feedIdentity: () => createHash("sha256").update(JSON.stringify([prowlarr, torznab])).digest("hex"),
    recent,
    feedsConfigured: Boolean(prowlarr.url || torznab.length),
    seerr: seerr.url && seerr.apiKey ? { url: seerr.url, minutes: seerr.pollIntervalMinutes } : null,
    tv: { sonarr: Boolean(tv.sonarrUrl && tv.sonarrApiKey), catalog: Boolean(tmdbAccessToken.trim()),
      managed: Boolean(tv.managedRoot && tv.plexSectionId && tv.plexViewPath), minutes: tv.pollIntervalMinutes },
  };
}

/** Periodic work and secondary operations share a single scheduler lifecycle. */
export async function runWorker(
  ctx: Parameters<typeof createOperationRuntime>[0],
  options: {
    draining?: () => boolean;
    runtime?: Pick<ReturnType<typeof createOperationRuntime>, "reconcile" | "stop">;
  } = {},
): Promise<void> {
  const runtime = options.runtime ?? createOperationRuntime(ctx);
  const schedule = bindSchedule(ctx.db);
  const log = (message: string) => workerLog({ onLog: ctx.onLog }, message);
  const stopNotifications = startNotificationDelivery(notifications(ctx.db).delivery, log);
  const stopOperations = startOperationWorker({
    db: ctx.db, activeLocks: ctx.activeLocks ??= new Set(), shouldStop: ctx.shouldStop,
    transferMetricsAdapters: ctx.transferMetricsAdapters,
  }, log, options.draining);
  try {
    const next = new Map<ServiceKind, number>();
    while (!ctx.shouldStop?.()) {
      try {
        if (!options.draining?.())
          scheduleTick(schedule(ctx.getSettings(), Boolean(ctx.itemServices?.recent)), next, Date.now());
        await runtime.reconcile();
      } catch (error) {
        log(`[execution] worker reconciliation failed: ${String(error)}`);
      }
      await Bun.sleep(100);
    }
  } finally {
    await Promise.all([stopOperations(), runtime.stop(), stopNotifications()]);
  }
}
