import type { Lease } from "./capabilities";

export const INDEXER_FEED_INTERVAL_MS = 15 * 60_000;

export type IndexerFailure = {
  provider: string;
  kind: "unavailable" | "configuration";
  status: number | null;
  retryAt: number | null;
  message: string;
};

export const INDEXER_RETRY_MS = 60_000;

export function providerDelay(ms: number) {
  return Number.isFinite(ms) ? Math.min(86_400_000, Math.max(1000, Math.ceil(ms))) : INDEXER_RETRY_MS;
}

// Alternative providers: retry when the first can answer. Configuration
// failures have no retry deadline and must not trigger an endless wait.
export function nextProviderDelay(sources: readonly { retryAt: number | string | null }[], now = Date.now()) {
  let earliest: number | null = null;
  for (const { retryAt } of sources) {
    if (retryAt === null) continue;
    const time = typeof retryAt === "string" ? Date.parse(retryAt) : retryAt;
    earliest = Math.min(earliest ?? Infinity, Number.isFinite(time) ? time : Infinity);
  }
  return earliest === null ? null : providerDelay(earliest - now);
}

/** Error metadata is safe to checkpoint: no request URLs, bodies, or causes. */
export class IndexerError extends Error {
  constructor(readonly failure: IndexerFailure) {
    super(failure.message);
    this.name = "IndexerError";
  }
}

export class IndexerSearchError extends Error {
  constructor(readonly failures: IndexerFailure[]) {
    super(failures.map((failure) => failure.message).join("; "));
    this.name = "IndexerSearchError";
  }
}

export function indexerCooldown(provider: string, retryAt: number): IndexerFailure {
  const failure = indexerFailure(provider, null, retryAt);
  return {
    ...failure,
    message: `Indexer ${failure.provider} is temporarily unavailable because Prowlarr reports a cooldown. The cooldown does not identify the upstream cause; check indexer health and test its credentials.`,
  };
}

export function parseIndexerRetryAfter(value: string | null, now = Date.now()): number | null {
  if (!value?.trim()) return null;
  const trimmed = value.trim();
  const delay = /^\d+(?:\.\d+)?$/.test(trimmed) ? Number(trimmed) * 1000 : Date.parse(trimmed) - now;
  return Number.isFinite(delay) ? Math.max(0, delay) : null;
}

export function indexerFailure(
  provider: string,
  status: number | null,
  retryAt: number | null,
): IndexerFailure {
  // Names normally come from configuration, but must not smuggle credential URLs into errors.
  const name = provider.replace(/https?:\/\/\S+/gi, "[indexer]").replace(/[\r\n]/g, " ").slice(0, 120);
  const configuration = status !== null && status !== 408 && status !== 425 && status !== 429 && status < 500;
  return {
    provider: name,
    kind: configuration ? "configuration" : "unavailable",
    status,
    retryAt: configuration ? null : retryAt,
    message: configuration
      ? `Indexer ${name} rejected the request (HTTP ${status}); check its configuration and credentials.`
      : status === 429
        ? `Indexer ${name} is unavailable (HTTP 429). Prowlarr may be blocking an upstream failure, not rate limiting; check indexer health and credentials before retrying.`
        : `Indexer ${name} is temporarily unavailable${status === null ? "" : ` (HTTP ${status})`}; waiting before retrying.`,
  };
}

/** A typed retry instruction. Never infer retryability from text in a response. */
export class ProviderFailure extends Error {
  constructor(message: string, readonly retryAfterMs: number, readonly retryable: boolean) {
    super(message);
  }
}

export type ProviderContext = Lease & { deferProvider?: (delayMs: number) => never };

// Bun exposes transport codes directly; fetch implementations may wrap them in cause.
const connectivity = new Set([
  "ECONNREFUSED", "ECONNRESET", "ETIMEDOUT", "EHOSTUNREACH", "ENETUNREACH", "ENOTFOUND", "EAI_AGAIN",
  "ConnectionRefused", "ConnectionClosed", "FailedToOpenSocket", "SocketError",
]);

function transportFailure(error: unknown) {
  return error instanceof Error && "code" in error && typeof error.code === "string" && connectivity.has(error.code);
}

export function providerRetryDelay(error: unknown) {
  if (error instanceof IndexerSearchError) return nextProviderDelay(error.failures);
  if (error instanceof IndexerError) return nextProviderDelay([error.failure]);
  if (error instanceof ProviderFailure) return error.retryable ? providerDelay(error.retryAfterMs) : undefined;
  if (!(error instanceof Error) || error.name === "AbortError") return;
  if (error.name === "TimeoutError" || transportFailure(error) || (error instanceof TypeError && transportFailure(error.cause)))
    return INDEXER_RETRY_MS;
}

// Workers release the lease immediately. Only standalone callers retry in place.
export async function providerStep<T>(ctx: ProviderContext, action: () => Promise<T>, standaloneRetries = 2): Promise<T> {
  for (let attempt = 0; ; attempt++) {
    ctx.assertOperationActive?.();
    try {
      const result = await action();
      ctx.assertOperationActive?.();
      return result;
    } catch (error) {
      ctx.assertOperationActive?.();
      const delay = providerRetryDelay(error);
      if (delay == null) throw error;
      ctx.deferProvider?.(delay);
      if (attempt >= standaloneRetries) throw error;
      await Bun.sleep(delay);
    }
  }
}
