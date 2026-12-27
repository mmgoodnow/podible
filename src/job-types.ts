import { serviceKinds } from "./service-operations";

// Names on historical receipts remain readable even after their executors retire.
export const metricsKind = "torrent_metrics_collect";
export const retiredComparisons = ["movie_shadow_sync", "movie_shadow_evaluate", "tv_shadow_sync", "tv_shadow_evaluate"] as const;
export const READABLE_JOB_TYPES = Object.freeze([
  ...serviceKinds, metricsKind, "acquisition", ...retiredComparisons,
  "item_lifecycle", "movie_acquire", "tv_acquire", "acquire", "import", "torrent_reuse", "torrent_reuse_feed",
] as const);
export type ReadableJobType = typeof READABLE_JOB_TYPES[number];
