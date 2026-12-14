import { ProviderFailure } from "./provider-failure";
import { INDEXER_RETRY_MS, parseIndexerRetryAfter } from "./indexer-errors";

export class ReleaseIndexerError extends ProviderFailure {
  constructor(message: string, retryAfterMs = 60_000, retryable = true) {
    super(message, retryAfterMs, retryable);
  }
}
export class MetainfoHold extends ReleaseIndexerError {
  constructor(delay: number) {
    super("Waiting for the indexer to resume torrent metadata downloads", delay);
  }
}

export class MetainfoHttpError extends ReleaseIndexerError {
  readonly code: string;
  constructor(readonly status: number, retryAfterMs: number) {
    super(`Metainfo retrieval returned HTTP ${status}`, retryAfterMs,
      status === 408 || status === 425 || status === 429 || status >= 500);
    this.code = `podible:metainfo-http:${status}`;
  }
}
function retryDelay(value: string | null): number {
  const delay = parseIndexerRetryAfter(value) ?? INDEXER_RETRY_MS;
  return Math.min(24 * 60 * 60_000, Math.max(1000, Math.ceil(delay)));
}

export const MAX_METAINFO_BYTES = 8 * 1024 ** 2;

async function retrieve(downloadUrl: string, redirect: "manual" | "follow", fetcher: typeof fetch): Promise<Uint8Array> {
  if (!["http:", "https:"].includes(URL.parse(downloadUrl)?.protocol ?? ""))
    throw new Error("Unsupported metainfo retrieval protocol");
  const response = await fetcher(downloadUrl, { redirect, signal: AbortSignal.timeout(30_000) });
  if (!response.ok) {
    await response.body?.cancel().catch(() => {});
    throw new MetainfoHttpError(response.status, retryDelay(response.headers.get("retry-after")));
  }
  if (!response.body) throw new Error("Metainfo response has no body");
  const reader = response.body.getReader();
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      size += value.byteLength;
      if (size > MAX_METAINFO_BYTES) throw new Error("Metainfo exceeds 8 MiB");
      chunks.push(value);
    }
  } finally {
    await reader.cancel().catch(() => {});
  }
  return Buffer.concat(chunks);
}

export function fetchTorrentBytes(url: string): Promise<Uint8Array> {
  return retrieve(url, "follow", fetch);
}

export function fetchAutobrrTorrentBytes(url: string, fetcher: typeof fetch = fetch): Promise<Uint8Array> {
  // Only the original webhook URL passed the origin check.
  return retrieve(url, "manual", fetcher);
}
