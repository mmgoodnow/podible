type Resource = "none" | "exclusive" | "stewardship" | "metrics" | "reuse" | "tv" | "movie" | "book" | "release" | "chapters" | "work";
type Options = {
  resume?: readonly string[];
  registration?: "decision" | "parts" | { stage: string };
  exclusive?: boolean;
  periodic?: readonly string[];
  expireRoutineSuccess?: boolean;
  activity?: "acquisition" | "download";
  completionEvents?: boolean;
  refreshLibrary?: boolean;
  attempts?: number;
};

// One foreground budget, including delegated download and import writers.
// Waiting operations release their slot; background reuse has its own limit.
const writers = { pool: "writers", concurrency: 4 };

function job<M extends "handler" | "machine" | "maintenance">(
  mode: M, stage: string, budget: number | typeof writers, resource: Resource, options: Options = {},
) {
  const capacity = typeof budget === "number" ? { pool: null, concurrency: budget } : budget;
  return { mode, stage, ...capacity, resource, ...options, attempts: options.attempts ?? 5 };
}

const video = { activity: "acquisition", completionEvents: true, refreshLibrary: true } as const;

// Data only: importing the API inventory must not load worker integrations.
// The dispatcher supplies exactly one handler for every key.
// Declaration order is the worker's initial round-robin order.
export const jobPolicy = {
  item_lifecycle: job("machine", "discover", writers, "work",
    { registration:{stage:"register"}, resume: ["observe","observe-transfer","verify","verify-publication","retire"], completionEvents:true, refreshLibrary: true }),
  movie_acquire: job("machine", "acquire", writers, "movie", { ...video, registration:"decision", resume: ["wait-provider", "observe-transfer", "inspect", "verify-publication"] }),
  tv_acquire: job("machine", "acquire", writers, "tv", { ...video, registration:{stage:"adding"},
    resume: ["wait-provider", "attached", "observe-transfer", "inspect", "verify-publication"] }),
  acquire: job("machine", "select", writers, "book", { registration:"parts", resume: ["wait-provider"], activity: "acquisition" }),
  download: job("machine", "download", writers, "release", { resume: ["observe-transfer", "inspect"], activity: "download", completionEvents: true, refreshLibrary: true }),
  import: job("machine", "import", writers, "release", { activity: "acquisition" }),
  torrent_reuse_backfill: job("machine", "inventory", 1, "none", { resume: ["providers"] }),
  torrent_reuse: job("machine", "plan", 2, "reuse", { resume: ["cooldown", "register", "observe-seed"], refreshLibrary: true }),
  chapter_analysis: job("machine", "identify", 2, "chapters", { resume: ["transcribe", "curate"] }),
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

export function isJobStage(kind: string, stage: string) {
  if (!isOperationJob(kind)) return false;
  const policy = jobPolicy[kind];
  return policy.stage === stage || policy.resume?.includes(stage) === true ||
    (policy.registration !== undefined && (stage === "settle-add" ||
      (typeof policy.registration === "object" && stage === policy.registration.stage)));
}
