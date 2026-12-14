type Resource = "none" | "exclusive" | "stewardship" | "metrics" | "reuse" | "tv" | "movie" | "book" | "release" | "chapters";
type Options = {
  exclusive?: boolean;
  periodic?: readonly string[];
  expireRoutineSuccess?: boolean;
  activity?: "acquisition" | "download";
  completionEvents?: boolean;
  refreshLibrary?: boolean;
  attempts?: number;
};

function job<M extends "handler" | "machine" | "maintenance">(
  mode: M, stage: string, concurrency: number, resource: Resource, options: Options = {},
) {
  return { mode, stage, concurrency, resource, ...options, attempts: options.attempts ?? 5 };
}

const video = { activity: "acquisition", completionEvents: true, refreshLibrary: true } as const;

// Data only: importing the API inventory must not load worker integrations.
// The dispatcher supplies exactly one handler for every key.
// Declaration order is the worker's initial round-robin order.
export const jobPolicy = {
  movie_acquire: job("machine", "acquire", 2, "movie", video),
  tv_acquire: job("machine", "acquire", 2, "tv", video),
  acquire: job("machine", "select", 1, "book", { activity: "acquisition" }),
  download: job("machine", "download", 16, "release", { activity: "download", completionEvents: true }),
  import: job("handler", "import", 2, "release", { activity: "acquisition" }),
  torrent_reuse_backfill: job("machine", "inventory", 1, "none"),
  torrent_reuse: job("machine", "plan", 2, "reuse", { refreshLibrary: true }),
  chapter_analysis: job("machine", "identify", 2, "chapters"),
  movie_reconcile: job("handler", "repair", 1, "none", { exclusive: true, periodic: ["movie-maintenance:"] }),
  tv_reconcile: job("handler", "repair", 1, "none", { exclusive: true, periodic: ["tv-maintenance:"] }),
  reconcile: job("handler", "repair", 16, "exclusive", { periodic: ["book-maintenance:"] }),
  full_library_refresh: job("handler", "scan", 16, "exclusive"),
  cover_generation: job("handler", "generate", 16, "none"),
  screen_issue_diagnosis: job("handler", "diagnose", 1, "none"),
  torrent_metrics_collect: job("handler", "sample", 1, "metrics", { periodic: ["torrent-metrics:"] }),
  tv_sync: job("handler", "sync", 1, "none", { expireRoutineSuccess: true, periodic: ["tv-seerr:", "tv-native:"] }),
  movie_dual_write_sync: job("handler", "sync", 1, "none", { expireRoutineSuccess: true, periodic: ["movie-seerr:"] }),
  tv_shadow_sync: job("handler", "sync", 1, "none", { expireRoutineSuccess: true, periodic: ["tv-shadow:"] }),
  movie_shadow_sync: job("handler", "sync", 1, "none", { expireRoutineSuccess: true, periodic: ["movie-shadow-sync:"] }),
  tv_shadow_evaluate: job("handler", "evaluate", 2, "none"),
  movie_shadow_evaluate: job("handler", "evaluate", 2, "none"),
  indexer_feed_sync: job("handler", "ingest", 1, "none", { periodic: ["indexer-feeds:"] }),
  tv_feed_match: job("handler", "match", 1, "none"),
  movie_feed_match: job("handler", "match", 1, "none"),
  book_feed_match: job("handler", "match", 1, "none"),
  torrent_reuse_feed: job("handler", "match", 1, "none"),
  retention_cleanup: job("maintenance", "maintain", 16, "exclusive", { periodic: ["retention-pressure:"] }),
  tv_retention_cleanup: job("maintenance", "maintain", 16, "exclusive"),
  tv_retention_pressure: job("maintenance", "maintain", 16, "exclusive", { periodic: ["tv-retention-pressure:"] }),
  torrent_stewardship_collect: job("maintenance", "maintain", 1, "stewardship", { periodic: ["torrent-stewardship:"] }),
  metadata_hydration: job("handler", "hydrate", 16, "none"),
};

export type JobName = keyof typeof jobPolicy;
export const JOB_TYPES = Object.freeze(Object.keys(jobPolicy) as JobName[]);

export type MachineJob = {
  [K in JobName]: typeof jobPolicy[K]["mode"] extends "machine" ? K : never
}[JobName];

export function isOperationJob(kind: string): kind is JobName {
  return Object.hasOwn(jobPolicy, kind);
}

export function isMachineJob(kind: JobName): kind is MachineJob {
  return jobPolicy[kind].mode === "machine";
}
