type Resource = "none" | "exclusive" | "stewardship" | "metrics" | "reuse" | "tv" | "movie" | "book" | "release" | "chapters";
type Options = {
  periodic?: readonly string[];
  activity?: "acquisition" | "download";
  completionEvents?: boolean;
  refreshLibrary?: boolean;
  attempts?: number;
};

function job(concurrency: number, resource: Resource, options: Options = {}) {
  return { concurrency, resource, ...options, attempts: options.attempts ?? 5 };
}

const video = { activity: "acquisition", completionEvents: true, refreshLibrary: true } as const;

// Data only: importing the API inventory must not load worker integrations.
// The dispatcher supplies exactly one handler for every key.
export const jobPolicy = {
  tv_acquire: job(2, "tv", video),
  tv_sync: job(1, "none", { periodic: ["tv-seerr:", "tv-native:"] }),
  tv_reconcile: job(1, "none", { periodic: ["tv-maintenance:"] }),
  tv_shadow_sync: job(1, "none", { periodic: ["tv-shadow:"] }),
  tv_shadow_evaluate: job(2, "none"),
  tv_feed_match: job(1, "none"),
  indexer_feed_sync: job(1, "none", { periodic: ["indexer-feeds:"] }),
  movie_feed_match: job(1, "none"),
  book_feed_match: job(1, "none"),
  movie_acquire: job(2, "movie", video),
  movie_reconcile: job(1, "none", { periodic: ["movie-maintenance:"] }),
  movie_shadow_sync: job(1, "none", { periodic: ["movie-shadow-sync:"] }),
  movie_shadow_evaluate: job(2, "none"),
  movie_dual_write_sync: job(1, "none", { periodic: ["movie-seerr:"] }),
  acquire: job(1, "book", { activity: "acquisition" }),
  download: job(16, "release", { activity: "download", completionEvents: true }),
  import: job(2, "release", { activity: "acquisition" }),
  reconcile: job(16, "exclusive", { periodic: ["book-maintenance:"] }),
  full_library_refresh: job(16, "exclusive"),
  chapter_analysis: job(2, "chapters"),
  cover_generation: job(16, "none"),
  metadata_hydration: job(16, "none"),
  screen_issue_diagnosis: job(1, "none"),
  retention_cleanup: job(16, "exclusive", { periodic: ["retention-pressure:"] }),
  tv_retention_cleanup: job(16, "exclusive"),
  tv_retention_pressure: job(16, "exclusive", { periodic: ["tv-retention-pressure:"] }),
  torrent_stewardship_collect: job(1, "stewardship", { periodic: ["torrent-stewardship:"] }),
  torrent_reuse: job(2, "reuse", { refreshLibrary: true }),
  torrent_reuse_feed: job(1, "none"),
  torrent_reuse_backfill: job(1, "none"),
  torrent_metrics_collect: job(1, "metrics", { periodic: ["torrent-metrics:"] }),
};

export type JobName = keyof typeof jobPolicy;
export const JOB_TYPES = Object.freeze(Object.keys(jobPolicy) as JobName[]);

// Fail closed: only these workloads have application-owned continuations.
// A full view rebuild must not race another worker changing the same tree.
export const operationStarts = {
  movie_acquire: { stage: "acquire" },
  tv_acquire: { stage: "acquire" },
  chapter_analysis: { stage: "identify" },
  movie_reconcile: { stage: "repair", exclusive: true },
  tv_reconcile: { stage: "repair", exclusive: true },
  acquire: { stage: "select" },
  download: { stage: "download" },
  import: { stage: "import" },
  torrent_reuse_backfill: { stage: "inventory" },
  torrent_reuse: { stage: "plan" },
  reconcile: { stage: "repair" },
  full_library_refresh: { stage: "scan" },
  cover_generation: { stage: "generate" },
  screen_issue_diagnosis: { stage: "diagnose" },
  torrent_metrics_collect: { stage: "sample" },
  tv_sync: { stage: "sync" },
  movie_dual_write_sync: { stage: "sync" },
  tv_shadow_sync: { stage: "sync" },
  movie_shadow_sync: { stage: "sync" },
  tv_shadow_evaluate: { stage: "evaluate" },
  movie_shadow_evaluate: { stage: "evaluate" },
  indexer_feed_sync: { stage: "ingest" },
  tv_feed_match: { stage: "match" },
  movie_feed_match: { stage: "match" },
  book_feed_match: { stage: "match" },
  torrent_reuse_feed: { stage: "match" },
  retention_cleanup: { stage: "maintain", exclusive: true },
  tv_retention_cleanup: { stage: "maintain", exclusive: true },
  tv_retention_pressure: { stage: "maintain", exclusive: true },
  torrent_stewardship_collect: { stage: "maintain", exclusive: true },
  metadata_hydration: { stage: "hydrate" },
} as const satisfies Record<JobName, { stage: string; exclusive?: boolean }>;
export type OperationJob = keyof typeof operationStarts;
export function isOperationJob(kind: string): kind is OperationJob {
  return Object.hasOwn(operationStarts, kind);
}
