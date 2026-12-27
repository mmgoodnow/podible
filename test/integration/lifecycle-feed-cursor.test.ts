import { expect, test } from "bun:test";
import { IndexerError, indexerFailure } from "@podible/application/providers";
import { IndexerGateway } from "../../src/media/indexer-gateway";
import { feedIdentity } from "../../src/media/release-inbox";
import { pendingFeed } from "../../src/runtime/persistence/engine-feed";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixture } from "../fixtures/pressure";

test("A wanted release on page one reaches a new owner before a later page fails, without moving the cursor", async () => {
  await using f = await fixture();
  const { db, repo } = f;
  const source = { name: "Fixture", baseUrl: "https://feed.invalid/api", apiKey: "fixture", supportsPagination: true };
  const endpoint = feedIdentity(source, "movie");
  const blocked = Promise.withResolvers<void>(), resume = Promise.withResolvers<void>();
  let initial = true;
  const title = fixtureMovie.title + " " + fixtureMovie.year + " 1080p";
  const tick = operationDispatcher({
    db, getSettings: () => f.settings, indexerFeedSources: async () => [source],
    indexerFeedGateway: {
      async page(_provider, media, offset = 0) {
        if (offset) {
          blocked.resolve();
          await resume.promise;
          throw new IndexerError(indexerFailure(source.name, 429, Date.now() + 60_000));
        }
        const guid = initial ? "prior" : "new";
        return { offset, count: 1, total: initial ? 1 : 2, results: [{
          mediaType: media, guid, title: initial ? "An unrelated film" : title,
          provider: source.name, sizeBytes: 100, url: "https://feed.invalid/" + guid,
          infoHash: null, seeders: 1, leechers: 0, raw: {},
        }] };
      },
    },
  });
  const sync = () => {
    repo.jobs.createJob({ type: "indexer_feed_sync" });
    return tick();
  };
  expect(await sync()).toBe(true);
  expect(await tick()).toBe(true);
  const before = repo.releaseInbox.feed(endpoint)!;
  expect(before.head_key).toBeString();
  repo.movies.request(f.user.id, fixtureMovie, f.settings.movies.qualityPolicy);
  expect(repo.jobs.listJobsByType("movie_acquire")).toHaveLength(0);
  initial = false;
  const delayed = sync();
  let acquisitionId: string;
  try {
    await Promise.race([blocked.promise, delayed.then(() => { throw Error("Did not fetch page two"); })]);
    expect(repo.releaseInbox.feed(endpoint)!.head_key).toBe(before.head_key);
    expect(await tick()).toBe(true);
    expect(repo.jobs.listJobsByType("movie_acquire")).toHaveLength(0);
    const acquisitions = db.query<{id:string},[]>("SELECT id FROM lifecycle_acquisitions WHERE status='open'").all();
    expect(acquisitions).toHaveLength(1);
    acquisitionId = acquisitions[0]!.id;
    expect(pendingFeed(db, acquisitionId)).toMatchObject([{ title, endpoint, via: "rss" }]);
  } finally {
    resume.resolve();
    await delayed;
  }
  const after = repo.releaseInbox.feed(endpoint)!;
  expect(after.head_key).toBe(before.head_key);
  expect(after.last_success_at).toBe(before.last_success_at);
  expect(after.retry_at).toBeString();
  await f.reopen();
  expect(f.repo.jobs.listJobsByType("movie_acquire")).toHaveLength(0);
  expect(pendingFeed(f.db, acquisitionId)).toMatchObject([{ title, endpoint, via: "rss" }]);
}, 10_000);

test("Live polling shares an indexer cooldown across formats while another endpoint stays available", async () => {
  await using f = await fixture();
  f.repo.movies.request(f.user.id, fixtureMovie, f.settings.movies.qualityPolicy);
  const blocked = { name: "Busy", baseUrl: "https://feeds.invalid/1/api", apiKey: "fixture" };
  const healthy = { ...blocked, name: "Available", baseUrl: "https://feeds.invalid/2/api" };
  const attempts: string[] = [];
  const tick = operationDispatcher({
    db: f.db, getSettings: () => f.settings,
    indexerFeedMediaSources: async () => [blocked, healthy],
    indexerFeedGateway: new IndexerGateway(async url => {
      attempts.push(url.pathname);
      return url.pathname === "/1/api"
        ? new Response("", { status: 429, headers: { "Retry-After": "300" } })
        : new Response("<rss><channel><title>Empty</title></channel></rss>");
    }),
  });
  f.repo.jobs.createJob({ type: "indexer_feed_sync" });
  expect(await tick()).toBe(true);
  expect(attempts.filter(path => path === "/1/api")).toHaveLength(1);
  for (const format of ["movie", "tv", "audio", "ebook"] as const) {
    const busy = f.repo.releaseInbox.feed(feedIdentity(blocked, format))!;
    expect(busy.last_error).toContain("HTTP 429");
    expect(Date.parse(busy.retry_at!)).toBeGreaterThan(Date.now());
    expect(f.repo.releaseInbox.feed(feedIdentity(healthy, format))!.last_success_at).toBeString();
  }
});

test("A scoped performance without a supported owner cannot broaden the base recording grant", async () => {
  await using f = await fixture();
  const { db, repo } = f;
  const { id } = repo.catalog.createBook({ title:"Atlas", author:"A" });
  repo.catalog.recordRequest(id, f.user.id, new Date().toISOString(), "dramatized");
  const source = { name:"Fixture", baseUrl:"https://feed.invalid/api", apiKey:"fixture" };
  const tick = operationDispatcher({
    db, getSettings: () => f.settings, indexerFeedMediaSources: async media => media === "audio" ? [source] : [],
    indexerFeedGateway: {
      async page(_provider, media) {
        return { offset:0, count:1, total:1, results:[{
          mediaType:media, guid:"edition", title:"Atlas M4B", provider:source.name,
          sizeBytes:100, url:"https://feed.invalid/edition", infoHash:null, seeders:1, leechers:0, raw:{},
        }] };
      },
    },
  });
  repo.jobs.createJob({ type:"indexer_feed_sync" });
  expect(await tick()).toBe(true);
  expect(await tick()).toBe(true);
  const item = "audio:" + id;
  expect(db.query(`SELECT c.value->>'$.item', c.value->>'$.reason'
    FROM lifecycle_engine_events d, json_each(d.decision,'$.changes') c
    WHERE d.acquisition_id IS NULL AND c.value->>'$.kind'='assign'`).values()).toEqual([[item,"initial"]]);
  expect(db.query(`SELECT r.value->>'$.subject', r.value->>'$.reason'
    FROM lifecycle_engine_events d, json_each(d.decision,'$.reasons') r
    WHERE d.acquisition_id IS NULL AND r.value->>'$.reason'='ineligible'`).values())
    .toEqual([[item + ":dramatized", "ineligible"]]);
  expect(db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE reserved=1").values()).toEqual([[item]]);
  expect(repo.jobs.listJobsByType("acquire")).toHaveLength(0);
  expect(db.query("SELECT id FROM lifecycle_acquisitions WHERE status='open'").all()).toHaveLength(1);
});
