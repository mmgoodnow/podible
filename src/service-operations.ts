type Resource = "none" | "exclusive" | "chapters" | "local";
type Options = {
  priority?: "arrival" | "normal" | "background";
  resume?: readonly string[];
  periodic?: readonly string[];
  expireRoutineSuccess?: boolean;
  attempts?: number;
  failureCode?: string;
};

function service<M extends "handler" | "machine" | "maintenance">(
  mode: M, stage: string, concurrency: number, resource: Resource, options: Options = {},
) {
  return { mode, stage, concurrency, resource, ...options,
    priority: options.priority ?? ("normal" as const), attempts: options.attempts ?? 5 };
}

// Scheduling and supported protocol stages only. Declaration order is the
// initial round-robin order. Startup requires a binding for every entry.
export const servicePolicy = {
  torrent_reuse_backfill: service("machine", "inventory", 1, "none", { priority: "background", resume: ["providers"], failureCode: "backfill-failed" }),
  chapter_analysis: service("machine", "identify", 2, "chapters", { resume: ["transcribe", "curate"], failureCode: "chapter-analysis-failed" }),
  local_files: service("handler", "verify", 4, "local", { failureCode: "import-failed" }),
  movie_reconcile: service("handler", "repair", 1, "exclusive", { periodic: ["movie-maintenance:"] }),
  tv_reconcile: service("handler", "repair", 1, "exclusive", { periodic: ["tv-maintenance:"] }),
  reconcile: service("handler", "repair", 16, "exclusive", { periodic: ["book-maintenance:"] }),
  full_library_refresh: service("handler", "scan", 16, "exclusive"),
  cover_generation: service("handler", "generate", 16, "none"),
  screen_issue_diagnosis: service("handler", "diagnose", 1, "none"),
  tv_sync: service("handler", "sync", 1, "none", { expireRoutineSuccess: true, periodic: ["tv-seerr:", "tv-native:"] }),
  movie_dual_write_sync: service("handler", "sync", 1, "none", { expireRoutineSuccess: true, periodic: ["movie-seerr:"] }),
  indexer_feed_sync: service("handler", "ingest", 1, "none", { priority: "arrival", periodic: ["indexer-feeds:"] }),
  tv_feed_match: service("handler", "match", 1, "none", { priority: "arrival" }),
  movie_feed_match: service("handler", "match", 1, "none", { priority: "arrival" }),
  book_feed_match: service("handler", "match", 1, "none", { priority: "arrival" }),
  retention_cleanup: service("maintenance", "maintain", 16, "exclusive", { periodic: ["retention-pressure:"] }),
  torrent_stewardship_collect: service("maintenance", "maintain", 1, "exclusive", { periodic: ["torrent-stewardship:"] }),
  metadata_hydration: service("handler", "hydrate", 16, "none"),
};

export type ServiceKind = keyof typeof servicePolicy;
export const serviceKinds = Object.freeze(Object.keys(servicePolicy) as ServiceKind[]);

export type MachineKind = {
  [K in ServiceKind]: typeof servicePolicy[K]["mode"] extends "machine" ? K : never
}[ServiceKind];

export function isServiceKind(kind: string): kind is ServiceKind {
  return Object.hasOwn(servicePolicy, kind);
}

export function isMachine(kind: ServiceKind): kind is MachineKind {
  return servicePolicy[kind].mode === "machine";
}

export function isServiceStage(kind: string, stage: string) {
  if (!isServiceKind(kind)) return false;
  const policy = servicePolicy[kind];
  return policy.stage === stage || policy.resume?.includes(stage) === true;
}
