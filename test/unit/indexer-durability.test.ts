import { describe, expect, test } from "bun:test";
import { LostLease } from "../../src/runtime/lease";
import { IndexerSearchError, parseIndexerRetryAfter } from "@podible/application/providers";
import { parseTorznabSearch, TorznabSearchClient } from "../../src/media/indexer-gateway";
import { runSearch, runSearchBatch } from "../../src/library/service";
import { defaultSettings } from "@podible/application/settings";
import { selectWithIndexerRecovery } from "../../src/worker/indexer-search";

const EMPTY = "<rss><channel></channel></rss>";
const RSS = `<rss><channel><item><title>Dune [M4B EPUB]</title><enclosure url="https://downloads.example/dune.torrent" length="100" /></item></channel></rss>`;
const source = { name: "MAM", baseUrl: "https://indexer.example/1", apiKey: "private-api-key" };

describe("safe indexer failures and backoff", () => {
  test("parses Retry-After seconds and HTTP dates without shortening long waits", () => {
    const now = Date.parse("2026-11-02T12:00:00Z");
    expect(parseIndexerRetryAfter("120", now)).toBe(120_000);
    expect(parseIndexerRetryAfter("Mon, 02 Nov 2026 12:10:00 GMT", now)).toBe(600_000);
    expect(parseIndexerRetryAfter("86400", now)).toBe(86_400_000);
    expect(parseIndexerRetryAfter("Mon, 02 Nov 2026 11:00:00 GMT", now)).toBe(0);
    expect(parseIndexerRetryAfter("garbage", now)).toBeNull();
    expect(parseIndexerRetryAfter(null, now)).toBeNull();
  });

  for (const header of ["300", "Mon, 02 Nov 2026 12:05:00 GMT"]) {
    test(`honors HTTP Retry-After ${header} across queries and media`, async () => {
      let now = Date.parse("2026-11-02T12:00:00Z");
      let calls = 0;
      const client = new TorznabSearchClient(async () => {
        calls++;
        return new Response("upstream mam_id expired; private-api-key", { status: 429, headers: { "Retry-After": header } });
      }, () => now);
      const first = await client.search([source], "Dune", "audio");
      expect(first.failures[0]).toMatchObject({ kind: "unavailable", status: 429, retryAt: now + 300_000 });
      expect(first.failures[0]?.message).toContain("not rate limiting");
      expect(JSON.stringify(first)).not.toContain("private-api-key");
      expect(JSON.stringify(first)).not.toContain("indexer.example");
      expect(JSON.stringify(first)).not.toContain("mam_id");
      await client.search([source], "Another book", "ebook");
      now += 299_999;
      await client.search([source], "Yet another book", "audio");
      expect(calls).toBe(1);
      now++;
      await client.search([source], "Dune", "audio");
      expect(calls).toBe(2);
    });
  }

  test("repeated 429s increase conservative provider backoff, then recover", async () => {
    let now = 1_000_000;
    let calls = 0;
    const client = new TorznabSearchClient(async () => ++calls < 3 ? new Response("", { status: 429 }) : new Response(RSS), () => now);
    expect((await client.search([source], "Dune", "audio")).failures[0]?.retryAt).toBe(now + 60_000);
    now += 60_000;
    expect((await client.search([source], "Dune", "audio")).failures[0]?.retryAt).toBe(now + 120_000);
    now += 60_000;
    await client.search([source], "Other query", "ebook");
    expect(calls).toBe(2);
    now += 60_000;
    expect((await client.search([source], "Dune", "audio")).results).toHaveLength(1);
    expect(calls).toBe(3);
  });

  for (const status of [401, 403]) {
    test(`HTTP ${status} is configuration failure, not no-results or a guessed cooldown`, async () => {
      const client = new TorznabSearchClient(async () => new Response("private upstream details", { status }));
      const result = await client.search([source], "Dune", "audio");
      expect(result.failures[0]).toMatchObject({ kind: "configuration", status, retryAt: null });
      expect(result.failures[0]?.message).toContain("credentials");
      expect(result.failures[0]?.message).not.toContain("private upstream details");
    });
  }

  test("Torznab XML authentication errors and malformed successes cannot become no-results", async () => {
    const auth = new TorznabSearchClient(async () => new Response('<error code="100" description="https://secret.example/?apikey=secret" />'));
    expect((await auth.search([source], "Dune", "audio")).failures[0]).toMatchObject({ kind: "configuration", status: 401 });
    const html = new TorznabSearchClient(async () => new Response("<html>upstream offline</html>"));
    expect((await html.search([source], "Dune", "audio")).failures[0]?.kind).toBe("unavailable");
    const empty = new TorznabSearchClient(async () => new Response(EMPTY));
    expect(await empty.search([source], "Dune", "audio")).toEqual({ results: [], failures: [] });
  });

  test("fetch errors are sanitized, but worker ownership errors are not swallowed", async () => {
    const broken = new TorznabSearchClient(async (url) => { throw new Error(`fetch failed ${url.href}`); });
    const batch = await broken.search([source], "Dune", "audio");
    expect(batch.failures[0]?.kind).toBe("unavailable");
    expect(JSON.stringify(batch)).not.toContain("private-api-key");
    expect(JSON.stringify(batch)).not.toContain("indexer.example");
    for (const error of [new LostLease("fixture"), new LostLease("fixture")]) {
      const controlled = new TorznabSearchClient(async () => { throw error; });
      await expect(controlled.search([source], "Dune", "audio")).rejects.toBe(error);
    }
  });
});

describe("bounded coalescing and partial providers", () => {
  test("coalesces category-less URLs, re-tags each media, and expires the success cache", async () => {
    let calls = 0;
    let now = 1_000_000;
    const client = new TorznabSearchClient(async () => { calls++; await Bun.sleep(5); return new Response(RSS); }, () => now);
    const [audio, ebook] = await Promise.all([client.search([source], "Dune", "audio"), client.search([source], "Dune", "ebook")]);
    expect(calls).toBe(1);
    expect(audio.results[0]?.mediaType).toBe("audio");
    expect(ebook.results[0]?.mediaType).toBe("ebook");
    await client.search([source], "Dune", "ebook");
    expect(calls).toBe(1);
    now += 30_001;
    await client.search([source], "Dune", "ebook");
    expect(calls).toBe(2);
  });

  test("different categories and credentials do not share responses", async () => {
    const urls: URL[] = [];
    const client = new TorznabSearchClient(async (url) => { urls.push(url); return new Response(RSS); });
    const scoped = { ...source, categories: { audio: "3030", ebook: "7020" } };
    await Promise.all([client.search([scoped], "Dune", "audio"), client.search([scoped], "Dune", "ebook")]);
    expect(urls.map((url) => url.searchParams.get("cat")).sort()).toEqual(["3030", "7020"]);
    await client.search([{ ...scoped, apiKey: "changed" }], "Dune", "audio");
    expect(urls).toHaveLength(3);
  });

  test("a slower successful category cannot clear a newer provider cooldown", async () => {
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    let calls = 0;
    const client = new TorznabSearchClient(async (url) => {
      calls++;
      if (url.searchParams.get("cat") === "3030") { await gate; return new Response(RSS); }
      return new Response("", { status: 429 });
    });
    const scoped = { ...source, categories: { audio: "3030", ebook: "7020" } };
    const audio = client.search([scoped], "Dune", "audio");
    try {
      await client.search([scoped], "Dune", "ebook");
      release();
      expect((await audio).results).toHaveLength(1);
      expect((await client.search([scoped], "Another book", "audio")).failures[0]?.status).toBe(429);
      expect(calls).toBe(2);
    } finally { release(); }
  });

  test("a healthy source progresses while blocked applicable sources remain planned", async () => {
    let now = 1_000_000;
    const urls: string[] = [];
    const client = new TorznabSearchClient(async (url) => { urls.push(url.href); return new Response(RSS); }, () => now);
    const sources = [source, { name: "Healthy", baseUrl: "https://healthy.example" }];
    let batch = await client.search([{ ...source, availableAfter: now + 60_000 }, sources[1]!], "Dune", "audio");
    expect(batch.results[0]?.provider).toBe("Healthy");
    expect(batch.failures[0]).toMatchObject({ provider: "MAM", kind: "unavailable", retryAt: now + 60_000 });
    expect(urls).toHaveLength(1);
    now += 60_000;
    batch = await client.search(sources, "Dune", "audio");
    expect(batch.failures).toHaveLength(0);
    expect(batch.results).toHaveLength(2);
  });

  test("bounds success cache and unique in-flight requests", async () => {
    let calls = 0;
    const client = new TorznabSearchClient(async () => { calls++; return new Response(EMPTY); });
    for (let i = 0; i < 130; i++) await client.search([source], `Book ${i}`, "audio");
    await client.search([source], "Book 0", "audio");
    expect(calls).toBe(131);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    calls = 0;
    const busy = new TorznabSearchClient(async () => { calls++; await gate; return new Response(EMPTY); });
    try {
      const searches = Array.from({ length: 130 }, (_, i) => busy.search([source], `Book ${i}`, "audio"));
      const extra = await busy.search([source], "Extra", "ebook");
      expect(calls).toBe(128);
      expect(extra.failures[0]?.kind).toBe("unavailable");
      release();
      expect((await Promise.all(searches)).filter((batch) => batch.failures.length)).toHaveLength(2);
    } finally {
      release();
    }
  });
});

describe("book discovery and durable search phases", () => {
  test("discovers applicable book indexers and coalesces audio/ebook discovery", async () => {
    const routes: string[] = [];
    const server = Bun.serve({ port: 0, fetch(request) {
      const url = new URL(request.url);
      routes.push(url.pathname + url.searchParams.get("cat"));
      if (url.pathname === "/api/v1/indexer") {
        expect(request.headers.get("X-Api-Key")).toBe("discovery-key");
        return Response.json([
          { id: 1, name: "Books", enable: true, protocol: "torrent", capabilities: { categories: [{ id: 3030 }, { id: 7020 }] } },
          { id: 2, name: "Movies", enable: true, protocol: "torrent", capabilities: { categories: [{ id: 2000 }] } },
        ]);
      }
      if (url.pathname === "/api/v1/indexerstatus") return Response.json([]);
      if (url.pathname === "/1/api") return new Response(RSS);
      return new Response("Unexpected endpoint", { status: 500 });
    } });
    try {
      const settings = defaultSettings({ prowlarr: { url: server.url.origin, apiKey: "discovery-key" }, torznab: [{ name: "Legacy", baseUrl: "http://unused.example" }] });
      const [audio, ebook] = await Promise.all([runSearch(settings, { query: "Dune", media: "audio" }), runSearch(settings, { query: "Dune", media: "ebook" })]);
      expect(Array.isArray(audio)).toBe(true);
      expect(audio[0]?.provider).toBe("Books");
      expect(ebook[0]?.provider).toBe("Books");
      expect(routes.filter((route) => route.startsWith("/api/v1/indexerstatus"))).toHaveLength(1);
      expect(routes.filter((route) => route === "/api/v1/indexernull")).toHaveLength(1);
      expect(routes).toContain("/1/api3030");
      expect(routes).toContain("/1/api7020");
      expect(routes.some((route) => route.startsWith("/2"))).toBe(false);
    } finally { await server.stop(true); }
  });

  test("legacy fallback and public array API distinguish an outage from zero hits", async () => {
    const server = Bun.serve({ port: 0, fetch() { return new Response("blocked", { status: 429 }); } });
    try {
      const settings = defaultSettings({ torznab: [{ name: "MAM", baseUrl: server.url.origin }] });
      const batch = await runSearchBatch(settings, { query: "Dune", media: "audio" });
      expect(batch.results).toHaveLength(0);
      expect(batch.failures[0]?.status).toBe(429);
      await expect(runSearch(settings, { query: "Dune", media: "audio" })).rejects.toBeInstanceOf(IndexerSearchError);
    } finally { await server.stop(true); }
  });

  test("dynamic discovery retains temporarily blocked applicable indexers alongside healthy providers", async () => {
    const calls: string[] = [];
    const blockedUntil = Date.now() + 300_000;
    const server = Bun.serve({ port: 0, fetch(request) {
      const url = new URL(request.url);
      calls.push(url.pathname);
      if (url.pathname === "/api/v1/indexer") return Response.json([1, 2].map((id) => ({ id, name: id === 1 ? "Blocked" : "Healthy", enable: true, protocol: "torrent", capabilities: { categories: [{ id: 3030 }] } })));
      if (url.pathname === "/api/v1/indexerstatus") return Response.json([{ indexerId: 1, disabledTill: new Date(blockedUntil).toISOString() }]);
      return new Response(RSS);
    } });
    try {
      const settings = defaultSettings({ prowlarr: { url: server.url.origin, apiKey: "discovery-key" } });
      const batch = await runSearchBatch(settings, { query: "Dune", media: "audio" });
      expect(batch.results[0]?.provider).toBe("Healthy");
      expect(batch.failures[0]).toMatchObject({ provider: "Blocked", kind: "unavailable", retryAt: blockedUntil });
      expect(batch.failures[0]?.message).toContain("Prowlarr reports a cooldown");
      expect(batch.failures[0]?.message).toContain("does not identify the upstream cause");
      expect(calls).not.toContain("/1/api");
      expect(calls).toContain("/2/api");
    } finally { await server.stop(true); }
  });

  test("discovery authentication errors remain visible alongside independently configured direct results", async () => {
    let calls = 0;
    const server = Bun.serve({ port: 0, fetch(request) {
      if (new URL(request.url).pathname.startsWith("/direct")) return new Response(RSS);
      calls++;
      return new Response("secret", { status: 401 });
    } });
    try {
      const settings = defaultSettings({ prowlarr: { url: server.url.origin, apiKey: "private-key" }, torznab: [{ name: "Direct", baseUrl: server.url.origin+"/direct/api" }] });
      const batch = await runSearchBatch(settings, { query: "Dune", media: "audio" });
      expect(batch.results[0]?.provider).toBe("Direct");
      expect(batch.failures[0]).toMatchObject({ kind: "configuration", status: 401 });
      await runSearchBatch(settings, { query: "Other book", media: "ebook" });
      expect(calls).toBe(1);
      expect(JSON.stringify(batch)).not.toContain("private-key");
      expect(JSON.stringify(batch)).not.toContain(server.url.origin);
    } finally { await server.stop(true); }
  });

  test("a partial outage defers an empty pick, but allows an eligible result", async () => {
    const healthy = Bun.serve({port:0,fetch:() => new Response(RSS)});
    const busy = Bun.serve({port:0,fetch:() => new Response(null,{status:429,headers:{"Retry-After":"120"}})});
    try {
      const ctx = searchContext([healthy,busy]);
      const request = {query:"Dune",media:"audio" as const,jobId:1,bookId:1};
      const batches:boolean[] = [];
      const search = (pick:boolean) => selectWithIndexerRecovery(ctx,request,async (results,complete) => {
        batches.push(complete);
        return {selections:pick ? results : []};
      });
      await expect(search(false)).rejects.toBeInstanceOf(IndexerSearchError);
      expect((await search(true)).selections[0]?.provider).toBe("Source0");
      expect(batches).toEqual([false,false]);
    } finally {
      await healthy.stop(true);
      await busy.stop(true);
    }
  });

  test("configuration failure and cancellation never become an empty pick", async () => {
    const server = Bun.serve({port:0,fetch:() => new Response(null,{status:403})});
    try {
      const ctx = searchContext([server]);
      const search = () => selectWithIndexerRecovery(ctx,{query:"Dune",media:"audio",jobId:1,bookId:1},
        async () => { throw new Error("must not select no-results"); });
      await expect(search()).rejects.toBeInstanceOf(IndexerSearchError);
      const lost = new LostLease("fixture");
      ctx.assertOperationActive = () => {throw lost;};
      await expect(search()).rejects.toBe(lost);
    } finally { await server.stop(true); }
  });

  function searchContext(servers:{url:URL}[]): Parameters<typeof selectWithIndexerRecovery>[0] {
    const torznab = servers.map(({url},i) => ({name:"Source"+i,baseUrl:url.origin}));
    const settings = defaultSettings({torznab});
    return {
      assertOperationActive() {},
      releaseInbox: {entries() { throw Error("Unexpected inbox read"); }},
      search: query => runSearchBatch(settings, {query, media:"audio"}),
    };
  }
});
