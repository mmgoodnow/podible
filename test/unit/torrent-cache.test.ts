import { forRegistrationReference, forStateRead, forTorrentCache } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import bencode from "bencode";
import { initializeApplication } from "../../src/db";
import { storesForJobs, testStores, type TestStores } from "../fixtures/stores";
import { getOrFetchCachedTorrentBytes, torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { cachedReleaseMetainfo, MetainfoHttpError, registrationReference } from "../../src/media/offers";
import { indexerTrafficPrometheus } from "../../src/media/indexer-traffic";

const torrent = (name: string) => bencode.encode({ info: {
  name, length: 10, "piece length": 16384, pieces: Buffer.from("12345678901234567890"),
} });

async function fixture(run: (repo: TestStores, calls: string[], db: Database) => Promise<void>) {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  const original = globalThis.fetch;
  const calls: string[] = [];
  globalThis.fetch = (async (input: unknown) => {
    calls.push(String(input));
    return new Response(torrent("current.mp3"));
  }) as typeof fetch;
  try { await run(repo, calls, db); } finally { globalThis.fetch = original; db.close(); }
}

const identity = { provider: "fixture", providerGuid: "reused", url: "https://fixture.invalid/download" };

test("a pending registration survives a provider reusing its listing for different content", () => fixture(async repo => {
  const key = torrentCacheKeyFor(identity);
  const original = torrent("original.mp3");
  const infoHash = infoHashFromTorrentBytes(original);
  repo.registrationCache.put({...identity,key,infoHash,torrentBytes:original});
  const pinned = registrationReference(forRegistrationReference(repo), {...identity,key:"offer",title:"Book",sizeBytes:10,seeders:1,
    infoHash:null,attributes:{guid:identity.providerGuid}},original,infoHash)!;
  const replacement = torrent("corrected.mp3");
  repo.registrationCache.put({...identity,key,infoHash:infoHashFromTorrentBytes(replacement),torrentBytes:replacement});
  expect(infoHashFromTorrentBytes(repo.registrationCache.resolve(pinned,identity.provider))).toBe(infoHash);
  expect(repo.registrationCache.get(key)?.info_hash).toBe(infoHashFromTorrentBytes(replacement));
}));

test("book, screen and reuse fetches share timeouts, HTTP classification and streamed limits", async () => fixture(async (repo, _, db) => {
  const offer = { ...identity, key: "fixture", title: "Fixture", sizeBytes: 10, seeders: 1,
    infoHash: null, attributes: { guid: identity.providerGuid } };
  for (const read of [() => getOrFetchCachedTorrentBytes(forTorrentCache(repo), identity),
    () => cachedReleaseMetainfo(forTorrentCache(repo), offer, "acquisition"), () => cachedReleaseMetainfo(forTorrentCache(repo), offer, "reuse")]) {
    for (const status of [403, 429, 503]) {
      globalThis.fetch = (async (_url: string, init: RequestInit) => {
        expect(init.signal).toBeInstanceOf(AbortSignal);
        expect(init.redirect).toBe("follow");
        return new Response("private provider detail", { status, headers: { "Retry-After": "120" } });
      }) as typeof fetch;
      const failure = await read().catch((error: unknown) => error);
      expect(failure).toBeInstanceOf(MetainfoHttpError);
      expect(failure).toMatchObject({ status, retryable: status !== 403, retryAfterMs: 120_000 });
      expect(String(failure)).not.toContain("private provider detail");
      db.exec("DELETE FROM app_state WHERE key LIKE 'metainfo-hold:v1:%'");
    }
    let cancelled = false;
    globalThis.fetch = (async (_url: string) => new Response(new ReadableStream({
      start(stream) {
        stream.enqueue(new Uint8Array(8 * 1024 ** 2));
        stream.enqueue(new Uint8Array(1));
      },
      cancel() { cancelled = true; },
    }))) as typeof fetch;
    await expect(read()).rejects.toThrow("exceeds 8 MiB");
    expect(cancelled).toBe(true);
    expect(repo.registrationCache.get(torrentCacheKeyFor(identity))).toBeNull();
  }
}));

test("old metainfo is kept when pinned by infohash but refreshed when unpinned", async () => fixture(async (repo, calls, db) => {
  const bytes = torrent("current.mp3"), infoHash = infoHashFromTorrentBytes(bytes), key = torrentCacheKeyFor(identity);
  repo.registrationCache.put({ key, ...identity, infoHash, torrentBytes: bytes });
  const fetchedAt = new Date(Date.now() - 25 * 3_600_000).toISOString();
  db.query("UPDATE torrent_cache SET updated_at = ? WHERE key = ?").run(fetchedAt, key);
  expect((await getOrFetchCachedTorrentBytes(forTorrentCache(repo), { ...identity, infoHash })).cacheHit).toBe(true);
  expect(repo.registrationCache.get(key)?.updated_at).toBe(fetchedAt);
  expect((await getOrFetchCachedTorrentBytes(forTorrentCache(repo), identity)).cacheHit).toBe(false);
  expect(calls).toHaveLength(1);
}));

test("a verified matching cache hit avoids a network request", async () => fixture(async (repo, calls) => {
  const bytes = torrent("current.mp3");
  repo.registrationCache.put({ key: torrentCacheKeyFor(identity), ...identity, infoHash: "a".repeat(40), torrentBytes: bytes });
  const result = await getOrFetchCachedTorrentBytes(forTorrentCache(repo), { ...identity, infoHash: infoHashFromTorrentBytes(bytes) });
  expect(result.cacheHit).toBe(true);
  expect(result.bytes).toEqual(bytes);
  expect(calls).toHaveLength(0);
}));

test("same GUID with a differing hash bypasses stale bytes even if cached metadata claims that hash", async () => fixture(async (repo, calls) => {
  const current = torrent("current.mp3");
  const hash = infoHashFromTorrentBytes(current);
  repo.registrationCache.put({ key: torrentCacheKeyFor(identity), ...identity, infoHash: hash, torrentBytes: torrent("old.mp3") });
  const result = await getOrFetchCachedTorrentBytes(forTorrentCache(repo), { ...identity, infoHash: hash });
  expect(result.cacheHit).toBe(false);
  expect(result.bytes).toEqual(current);
  expect(calls).toHaveLength(1);
  expect(repo.registrationCache.get(torrentCacheKeyFor(identity))?.info_hash).toBe(hash);
}));

test("unknown-hash requests can explicitly revalidate mutable GUID content", async () => fixture(async (repo, calls) => {
  repo.registrationCache.put({ key: torrentCacheKeyFor(identity), ...identity, torrentBytes: torrent("old.mp3") });
  const result = await getOrFetchCachedTorrentBytes(forTorrentCache(repo), identity, { revalidate: true });
  expect(result.cacheHit).toBe(false);
  expect(result.bytes).toEqual(torrent("current.mp3"));
  expect(calls).toHaveLength(1);
}));

test("a refreshed GUID URL is fetched rather than replaced with the previous URL's bytes", async () => fixture(async (repo, calls) => {
  repo.registrationCache.put({ key: torrentCacheKeyFor(identity), ...identity, torrentBytes: torrent("old.mp3") });
  const url = "https://fixture.invalid/updated";
  const result = await getOrFetchCachedTorrentBytes(forTorrentCache(repo), { ...identity, url });
  expect(result.cacheHit).toBe(false);
  expect(calls).toEqual([url]);
}));

test("new cache entries persist the hash of fetched bytes, not an unverified supplied hash", async () => fixture(async (repo) => {
  const result = await getOrFetchCachedTorrentBytes(forTorrentCache(repo), { ...identity, infoHash: "a".repeat(40) });
  expect(repo.registrationCache.get(result.cacheKey)?.info_hash).toBe(infoHashFromTorrentBytes(result.bytes));
}));

test("corrupt legacy metainfo is refetched rather than treated as a cache hit", async () => fixture(async (repo, calls) => {
  repo.registrationCache.put({ key: torrentCacheKeyFor(identity), ...identity, torrentBytes: Buffer.from("invalid") });
  const result = await getOrFetchCachedTorrentBytes(forTorrentCache(repo), identity);
  expect(result.cacheHit).toBe(false);
  expect(result.bytes).toEqual(torrent("current.mp3"));
  expect(calls).toHaveLength(1);
}));

test("video inspection and acquisition share one fetch, then reuse the persisted bytes", async () => fixture(async (repo, calls) => {
  const offer = { ...identity, key: "fixture", title: "Fixture", sizeBytes: 10, seeders: 1,
    infoHash: infoHashFromTorrentBytes(torrent("current.mp3")), attributes: { guid: identity.providerGuid } };
  const first = cachedReleaseMetainfo(forTorrentCache(repo), offer, "inspection");
  const second = cachedReleaseMetainfo(forTorrentCache(repo), offer, "acquisition");
  expect(await first).toEqual(await second);
  expect(await cachedReleaseMetainfo(forTorrentCache(repo), offer, "reuse")).toEqual(torrent("current.mp3"));
  expect(calls).toHaveLength(1);
  const metrics = indexerTrafficPrometheus(forStateRead(repo));
  expect(metrics).toContain('purpose="inspection",event="metainfo_fetch"} 1');
  expect(metrics).toContain('purpose="acquisition",event="metainfo_coalesced"} 1');
  expect(metrics).toContain('purpose="reuse",event="metainfo_cache_hit"} 1');
  expect(metrics).not.toContain(identity.url);
}));

test("reuse shares 429 holds by provider across workers, never across origins or verified hits", async () => fixture(async (repo, calls, db) => {
  await getOrFetchCachedTorrentBytes(forTorrentCache(repo), identity);
  const other = { ...identity, providerGuid: "second", url: identity.url + "?private=secret" };
  const blocked = async () => { throw new MetainfoHttpError(429, 60_000); };
  await expect(getOrFetchCachedTorrentBytes(forTorrentCache(repo), other, { fetchBytes: blocked })).rejects.toThrow("429");
  const fresh = testStores(db);
  const until = fresh.registrationCache.blockedUntil(other.provider, other.url);
  fresh.registrationCache.defer(other.provider, other.url, 1000);
  expect(fresh.registrationCache.blockedUntil(other.provider, other.url)).toBe(until);
  const reuse = { purpose: "reuse" as const };
  expect((await getOrFetchCachedTorrentBytes(forTorrentCache(fresh), identity, reuse)).cacheHit).toBe(true);
  await expect(getOrFetchCachedTorrentBytes(forTorrentCache(fresh), other, reuse)).rejects.toThrow("Waiting");
  expect(calls).toHaveLength(1);
  expect(indexerTrafficPrometheus(forStateRead(fresh))).toContain('event="metainfo_deferred"} 1');
  expect(JSON.stringify(db.query("SELECT * FROM app_state WHERE key LIKE 'metainfo-hold:v1:%'").all())).not.toContain("secret");
  await getOrFetchCachedTorrentBytes(forTorrentCache(fresh), { ...other, provider: "independent" }, reuse);
  await getOrFetchCachedTorrentBytes(forTorrentCache(fresh), { ...other, url: "https://another.invalid/torrent" }, reuse);
  await getOrFetchCachedTorrentBytes(forTorrentCache(fresh), other, { purpose: "acquisition" });
  expect(calls).toHaveLength(4);
}));

test("metadata, tracker identity and telemetry commit atomically and fail closed on a stale lease", async () => fixture(async (repo, _, db) => {
  const input = { key: "meta", ...identity, observedFetch: true, torrentBytes: torrent("file.mp3") };
  const scoped = storesForJobs(repo.db, repo.jobs.guarded(() => { throw new Error("lost ownership"); }));
  expect(() => scoped.registrationCache.put(input)).toThrow("lost ownership");
  expect(repo.registrationCache.get(input.key)).toBeNull();
  const original = db.query("SELECT count(*) n FROM app_state").get();
  expect(() => repo.jobs.transaction(() => {
    repo.registrationCache.put(input);
    expect(repo.registrationCache.get(input.key)).not.toBeNull();
    throw new Error("rollback");
  })).toThrow("rollback");
  expect(repo.registrationCache.get(input.key)).toBeNull();
  expect(db.query("SELECT count(*) n FROM app_state").get()).toEqual(original);
}));

test("book inspection and reuse share one validated manifest when neither listing pins a hash", async () => fixture(async (repo, calls) => {
  const offer = { ...identity, key: "fixture", title: "Fixture", sizeBytes: 10, seeders: 1,
    infoHash: null, attributes: { guid: identity.providerGuid } };
  const [book, reuse] = await Promise.all([
    getOrFetchCachedTorrentBytes(forTorrentCache(repo), identity, { purpose: "inspection" }),
    cachedReleaseMetainfo(forTorrentCache(repo), offer, "reuse"),
  ]);
  expect(calls).toHaveLength(1);
  expect(book.bytes).toEqual(reuse);
  expect(book.metadata.files).toEqual([{ path: "current.mp3", size: 10 }]);
}));

test("a mutable listing cannot relax a concurrent reuse identity check", async () => fixture(async (repo) => {
  const infoHash = "a".repeat(40);
  const offer = { ...identity, key: "fixture", title: "Fixture", sizeBytes: 10, seeders: 1,
    infoHash, attributes: { guid: identity.providerGuid } };
  const book = getOrFetchCachedTorrentBytes(forTorrentCache(repo), { ...identity, infoHash });
  await expect(cachedReleaseMetainfo(forTorrentCache(repo), offer, "reuse")).rejects.toThrow("advertised identity");
  expect((await book).metadata.infoHash).not.toBe(infoHash);
  await expect(cachedReleaseMetainfo(forTorrentCache(repo), offer, "acquisition")).rejects.toThrow("advertised identity");
}));

test("book inspection rejects unsafe paths before caching or returning a manifest", async () => fixture(async (repo) => {
  await expect(getOrFetchCachedTorrentBytes(forTorrentCache(repo), identity, {
    purpose: "inspection", fetchBytes: async () => torrent("../outside.mp3"),
  })).rejects.toThrow("Unsafe metainfo path");
  expect(repo.registrationCache.get(torrentCacheKeyFor(identity))).toBeNull();
}));
