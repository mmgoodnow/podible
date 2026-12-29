import type { JobRow, JobStatus } from "./app-types";

const messages = {
  "tv-season-mapping": "The seasons approved in Seerr do not match Sonarr's episode numbering. Check the show's season mapping in both services before retrying. Existing downloads and Plex content are unchanged.",
  "tracker-client-not-allowed": "A tracker rejected the torrent client or version. Check that tracker's allowed client/version list and the managed client's tracker status before retrying.",
  "provider-configuration": "A provider rejected access; check its configured credentials and permissions.",
  "provider-cooldown": "A provider is in cooldown; upstream health or credentials may need attention.",
  "storage-capacity": "Storage capacity prevented the operation; inspect free space.",
  "storage-identity": "Storage ownership or mount identity could not be verified.",
  "provider-unavailable": "An upstream service is unavailable; inspect its health and the recorded retry state.",
  "publication-failed": "Publication or library verification failed; existing content is retained.",
  "operation-failed": "The operation failed; inspect its diagnostics or retry after resolving the cause.",
  "no-usable-release": "Auto-acquire found no usable release. Try a different release or wait for a new one.",
  "release-identity": "The torrent did not match the selected release. Search again before retrying.",
  "movie-acquisition-failed": "The movie request could not finish. Check the selected release and retry.",
  "tv-acquisition-failed": "The episode request could not finish. Check the affected episodes and retry.",
  "book-acquisition-failed": "The book search could not finish. Retry or select an edition manually.",
  "book-transfer-failed": "The book download could not finish. Check the download client before retrying.",
  "import-failed": "The book import could not finish. Check the downloaded files before retrying.",
  "chapter-analysis-failed": "Chapter analysis failed. Retry analysis without downloading the book again.",
  "backfill-failed": "The search for more seeds stopped. Check the indexers before retrying.",
};
type Code = keyof typeof messages;

// Older jobs may contain arbitrary provider text. Only emit known codes and
// application-owned messages, even when a stored value looks like a code.
function classify(raw: string): Code {
  if (Object.hasOwn(messages, raw)) return raw as Code;
  const signal = raw.replace(/https?:\/\/\S+/gi, "[URL]");
  if (/\bSeerr request [1-9]\d* has no explicitly mapped episodes in its approved seasons\b/i.test(signal))
    return "tv-season-mapping";
  if (/(?:client|version).*(?:not (?:on (?:the )?)?(?:white|allow)[ -]?list|not allowed|not permitted|banned|unsupported|unapproved)|(?:white|allow)[ -]?list.*(?:client|version)/i.test(signal))
    return "tracker-client-not-allowed";
  if (/(?:\b|HTTP)(?:401|403)\b|HTTP (?:400|404|405|422)\b|authentication.*(?:fail|reject)|invalid (?:provider )?(?:credential|api.?key|token)|unauthori[sz]ed|forbidden/i.test(signal))
    return "provider-configuration";
  if (/(?:\b|HTTP)429\b|cooldown|rate.?limit/i.test(signal))
    return "provider-cooldown";
  if (/ENOSPC|insufficient.*(?:disk|space)|no space/i.test(signal))
    return "storage-capacity";
  if (/mount|symlink|ownership|root.*identity/i.test(signal))
    return "storage-identity";
  if (/timeout|timed out|unavailable|ECONN|HTTP 5\d\d|network|fetch failed/i.test(signal))
    return "provider-unavailable";
  if (/plex|publication|publishing|indexing/i.test(signal))
    return "publication-failed";
  if (/^Auto-acquire found no usable release/i.test(signal)) return "no-usable-release";
  if (/advertised identity|metainfo hash|release changed identity/i.test(signal)) return "release-identity";
  return "operation-failed";
}

export function explainFailure(raw: string | null) {
  if (!raw) return null;
  const code = classify(raw);
  return { code, message: messages[code] };
}

// An adapter can identify the failing step without persisting a provider's
// message or altering the exception that the caller observes.
export abstract class OperationFailure extends Error {
  protected constructor(readonly code: string, cause: unknown) {
    super(code, { cause });
  }
}

export function operationFailure(error: unknown, fallback: string) {
  if (error instanceof OperationFailure) return error.code;
  const code = classify(error instanceof Error ? error.message : typeof error === "string" ? error : "");
  return code === "operation-failed" ? fallback : code;
}

export function jobActive(status: JobStatus | undefined) {
  return status === "queued" || status === "running";
}

type Observation = Pick<JobRow, "type" | "status" | "error" | "next_run_at">;

const fallbackByJob: Partial<Record<JobRow["type"], Code>> = {
  acquire: "book-acquisition-failed",
  download: "book-transfer-failed",
  import: "import-failed",
  movie_acquire: "movie-acquisition-failed",
  tv_acquire: "tv-acquisition-failed",
  chapter_analysis: "chapter-analysis-failed",
  torrent_reuse_backfill: "backfill-failed",
};

export function jobFailure(type: JobRow["type"], raw: string | null) {
  const specific = explainFailure(raw);
  if (specific && specific.code !== "operation-failed") return specific;
  const code = fallbackByJob[type] ?? "operation-failed";
  return { code, message: messages[code] };
}

export function jobOutcome(job: Observation, now = Date.now()) {
  const { status } = job;
  const scheduledAt = status === "queued" && job.next_run_at ? Date.parse(job.next_run_at) : NaN;
  const nextWakeAt = Number.isFinite(scheduledAt) ? new Date(scheduledAt).toISOString() : null;
  const error = status === "cancelled" || status === "succeeded" ? null
    : status === "failed" || job.error ? jobFailure(job.type, job.error) : null;
  const recovery = status === "running" ? "running" : status === "failed" ? "manual-retry"
    : status === "cancelled" ? "cancelled" : status === "succeeded" ? "complete"
    : scheduledAt > now ? error ? "automatic-retry" : "scheduled-wake" : "queued";
  return { status, nextWakeAt, error, recovery } as const;
}

export function failureMessage(job: Observation) {
  const view = jobOutcome(job);
  return view.status === "failed" ? view.error?.message ?? null : null;
}

export function bookOutcome(job: Observation, waitingForSearch: boolean, now = Date.now()) {
  const { status, error, recovery, nextWakeAt } = jobOutcome(job, now);
  const provider = error?.code === "provider-cooldown" || error?.code === "provider-unavailable";
  const scheduled = recovery === "automatic-retry" || recovery === "scheduled-wake";
  const state = status === "failed" && (provider || error?.code === "provider-configuration") ? "needs_attention"
    : status === "queued" && (waitingForSearch || (scheduled && provider)) ? "waiting_provider"
    : scheduled ? "scheduled" : status;
  const message = status === "failed" && job.type==="acquisition" && error?.code==="operation-failed"
    ? messages["book-acquisition-failed"]
    : status === "failed" ? error!.message
    : state === "waiting_provider" ? "Waiting for the search provider. Podible will retry automatically."
    : state === "scheduled" ? "Waiting before the next scheduled attempt. No need to start another acquisition."
    : status === "queued" ? "Queued for processing."
    : status === "running" ? "Working on your editions."
    : status === "succeeded" ? "This step completed." : "This step was cancelled.";
  return { state, message, nextRunAt: nextWakeAt } as const;
}
