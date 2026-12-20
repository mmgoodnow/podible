import type { RegistrationCache } from "../db/registration-cache";
import { inspectMetainfo } from "./metainfo";
import { fetchAutobrrTorrentBytes, fetchTorrentBytes, MetainfoHold, MetainfoHttpError, MAX_METAINFO_BYTES } from "./metainfo-client";

import { normalizeInfoHash } from "./torrent";
import { recordIndexerTraffic, type TrafficPurpose } from "./indexer-traffic";
import { AUTOBRR_ID_PREFIX } from "./autobrr";

type TorrentCacheIdentity = {
  provider?: string | null;
  providerGuid?: string | null;
  url: string;
  infoHash?: string | null;
};

function normalizeUrlForCache(value: string): string {
  const trimmed = value.trim();
  try {
    const parsed = new URL(trimmed);
    parsed.hash = "";
    return parsed.toString();
  } catch {
    return trimmed;
  }
}

export function torrentCacheKeyFor(identity: TorrentCacheIdentity): string {
  const provider = (identity.provider ?? "").trim();
  const guid = (identity.providerGuid ?? "").trim();
  if (provider && guid) {
    return `pg:${provider}:${guid}`;
  }
  const normalizedUrl = normalizeUrlForCache(identity.url);
  return `url:${provider}:${normalizedUrl}`;
}

type Manifest = { bytes: Uint8Array; metadata: ReturnType<typeof inspectMetainfo> };
const pendingByDatabase = new WeakMap<object, Map<string, Promise<Manifest>>>();
const unpinnedMetainfoMaxAgeMs = 30 * 60_000;

export async function getOrFetchCachedTorrentBytes(
  repo: Parameters<typeof recordIndexerTraffic>[0] & {
    readonly registrationCache: Pick<RegistrationCache<ReturnType<typeof inspectMetainfo>>,
      "get" | "namespace" | "blockedUntil" | "defer" | "put">;
  },
  identity: TorrentCacheIdentity,
  options: { onLog?: (message: string) => void; revalidate?: boolean; purpose?: TrafficPurpose;
    // Mutable book listings use the hash as a cache hint. Pinned offers must match even on a fresh fetch.
    fetchBytes?: (url: string) => Promise<Uint8Array>; requireAdvertisedHash?: boolean } = {}
): Promise<Manifest & { cacheKey: string; cacheHit: boolean }> {
  const cacheKey = torrentCacheKeyFor(identity);
  const cached = repo.registrationCache.get(cacheKey);
  const age = cached ? Date.now() - Date.parse(cached.updated_at) : Infinity;
  const fresh = identity.infoHash || (age >= 0 && age <= unpinnedMetainfoMaxAgeMs);
  const advertised = identity.infoHash ? normalizeInfoHash(identity.infoHash) : null;
  const required = options.requireAdvertisedHash ? advertised : null;
  let metadata: Manifest["metadata"] | undefined;
  if (cached?.torrent_bytes && cached.torrent_bytes.byteLength <= MAX_METAINFO_BYTES && fresh && !options.revalidate) {
    try {
      metadata = inspectMetainfo(cached.torrent_bytes, advertised);
    } catch { /* Refetch corrupt legacy cache entries. */ }
  }
  if (cached?.torrent_bytes && metadata && cached.url === identity.url) {
    options.onLog?.(`[torrent_cache] hit bytes=${cached.torrent_bytes.byteLength}`);
    recordIndexerTraffic(repo, options.purpose ?? "acquisition", "metainfo_cache_hit");
    return { bytes: cached.torrent_bytes, metadata, cacheKey, cacheHit: true };
  }
  const purpose = options.purpose ?? "acquisition";
  const namespace = repo.registrationCache.namespace;
  let pending = pendingByDatabase.get(namespace);
  if (!pending) pendingByDatabase.set(namespace, pending = new Map());
  const requestKey = JSON.stringify([cacheKey, identity.url, advertised, required]);
  const existing = pending.get(requestKey);
  if (existing) {
    recordIndexerTraffic(repo, purpose, "metainfo_coalesced");
    return { ...await existing, cacheKey, cacheHit: false };
  }
  const provider = identity.provider;
  if (provider && purpose === "reuse") {
    const delay = repo.registrationCache.blockedUntil(provider, identity.url) - Date.now();
    if (delay > 0) {
      recordIndexerTraffic(repo, purpose, "metainfo_deferred");
      throw new MetainfoHold(delay);
    }
  }
  options.onLog?.("[torrent_cache] miss");
  const request = (async () => {
    recordIndexerTraffic(repo, purpose, "metainfo_fetch");
    let bytes: Uint8Array, manifest: Manifest["metadata"];
    try {
      const fetchBytes = identity.providerGuid?.startsWith(AUTOBRR_ID_PREFIX)
        ? fetchAutobrrTorrentBytes : options.fetchBytes ?? fetchTorrentBytes;
      bytes = await fetchBytes(identity.url);
      manifest = inspectMetainfo(bytes, required);
    } catch (error) {
      if (provider && error instanceof MetainfoHttpError && error.status === 429)
        repo.registrationCache.defer(provider, identity.url, error.retryAfterMs);
      recordIndexerTraffic(repo, purpose, "metainfo_failure");
      throw error;
    }
    const stored = repo.registrationCache.put({ key: cacheKey, provider: identity.provider, providerGuid: identity.providerGuid,
      url: identity.url, infoHash: manifest.infoHash, torrentBytes: bytes, observedFetch: true }).torrent_bytes!;
    return { bytes: stored, metadata: manifest };
  })();
  pending.set(requestKey, request);
  let result: Manifest;
  try { result = await request; } finally { pending.delete(requestKey); }
  options.onLog?.(`[torrent_cache] stored bytes=${result.bytes.byteLength}`);
  return { ...result, cacheKey, cacheHit: false };
}
