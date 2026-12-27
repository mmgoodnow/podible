import { INDEXER_FEED_INTERVAL_MS } from "@podible/application/providers";
import { isServiceKind, servicePolicy, type ServiceKind } from "../service-operations";
import { RETENTION_PRESSURE_INTERVAL_MS } from "../media/retention-policy-types";
import { STEWARDSHIP_INTERVAL_MS } from "../media/torrent-stewardship-types";

type PeriodicInput = {
  type: string;
  dedupe_key?: string | null;
  book_id: number | null;
  release_id: number | null;
  payload_json: string | null;
};

export function periodicPrefix(observation: PeriodicInput): string | null {
  if (!isServiceKind(observation.type)) return null;
  const prefix = servicePolicy[observation.type].periodic?.find(value => observation.dedupe_key?.startsWith(value));
  return prefix && !observation.book_id && !observation.release_id &&
    (observation.payload_json === null || observation.payload_json === "{}") ? prefix : null;
}

/** Polling observes latest state. Keep the observation if it is still outstanding. */
export function admitPeriodic<Row extends { status: string }>(observation: PeriodicInput, latest: (prefix: string) => Row | null, enqueue: () => Row) {
  const prefix = periodicPrefix(observation);
  const previous = prefix && latest(prefix);
  return previous && (previous.status === "queued" || previous.status === "running") ? previous : enqueue();
}

type Observation = {
  type: ServiceKind;
  idempotencyKey: string;
  maxAttempts: number;
};
export type Schedule = {
  enqueue(observation: Observation): void;
  hasBooks(): boolean;
  hasMovies(): boolean;
  hasTv(): boolean;
  hasStewardshipBindings(): boolean;
  hasPendingAnnounce(): boolean;
  hasPublications(): boolean;
  hasNativeSeasons(): boolean;
  hasActiveFormats(): boolean;
  feedIdentity(): string;
  recent: boolean;
  feedsConfigured: boolean;
  seerr: { url: string; minutes: number } | null;
  tv: { sonarr: boolean; catalog: boolean; managed: boolean; minutes: number };
};

const hour = 3_600_000;

/** Deadlines throttle local polling; only the durable slot key identifies work across restarts. */
export function scheduleTick(access: Schedule, next: Map<ServiceKind, number>, now: number) {
  const due = (type: ServiceKind) => now >= (next.get(type) ?? 0);
  function schedule(type: ServiceKind, prefix: string, interval: number, maxAttempts = 3) {
    access.enqueue({ type, idempotencyKey: prefix + ":" + Math.floor(now / interval), maxAttempts });
    next.set(type, now + interval);
  }

  if (due("torrent_stewardship_collect")) {
    if (access.hasStewardshipBindings() || access.hasPendingAnnounce())
      schedule("torrent_stewardship_collect", "torrent-stewardship", STEWARDSHIP_INTERVAL_MS);
    else next.set("torrent_stewardship_collect", now + STEWARDSHIP_INTERVAL_MS);
  }
  if (due("reconcile") && access.hasBooks()) schedule("reconcile", "book-maintenance", hour, 2);
  if (due("indexer_feed_sync") && (access.recent || (access.feedsConfigured && access.hasActiveFormats())))
    schedule("indexer_feed_sync", "indexer-feeds:" + access.feedIdentity(), INDEXER_FEED_INTERVAL_MS);

  const { seerr, tv } = access;
  if (seerr && due("movie_dual_write_sync"))
    schedule("movie_dual_write_sync", "movie-seerr:" + seerr.url, seerr.minutes * 60_000);
  if (due("tv_sync")) {
    const interval = tv.minutes * 60_000;
    const source = tv.sonarr && tv.managed ? seerr : null;
    if (source || (tv.catalog && access.hasNativeSeasons()))
      schedule("tv_sync", source ? "tv-seerr:" + source.url : "tv-native", interval);
    else if (tv.sonarr) next.set("tv_sync", now + interval);
  }
  if (due("tv_reconcile") && tv.managed && access.hasTv()) schedule("tv_reconcile", "tv-maintenance", hour, 2);
  if (due("movie_reconcile") && access.hasMovies()) schedule("movie_reconcile", "movie-maintenance", hour, 2);
  if (due("retention_cleanup")) {
    if (access.hasPublications()) schedule("retention_cleanup", "retention-pressure", RETENTION_PRESSURE_INTERVAL_MS);
    const slot = Math.floor(now / RETENTION_PRESSURE_INTERVAL_MS);
    next.set("retention_cleanup", (slot + 1) * RETENTION_PRESSURE_INTERVAL_MS);
  }
}
