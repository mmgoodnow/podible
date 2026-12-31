import { traceFixture } from "../fixtures/engine-history";
import { operationRow } from "../fixtures/operation-row";
import { forMovieRequestView } from "../fixtures/inputs";
import { pollIndexers, feedTask, discoveryTick, type FeedHost } from "../fixtures/feed-worker";
import { expect, spyOn, test } from "bun:test";
import { pendingFeed } from "../../src/runtime/persistence/engine-feed";
import { videoClock, videoProviders } from "../fixtures/video-providers";
import { Database } from "bun:sqlite";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { IndexerError, indexerFailure } from "@podible/application/providers";
import {
  IndexerGateway,
  type SearchResult,
} from "../../src/media/indexer-gateway";
import { boundedFeedBoundary, feedIdentity, feedReleaseKey } from "../../src/media/release-inbox";
import { releaseOfferFromResult, type ReleaseOffer } from "../../src/media/offers";
import { movieRequestView } from "../../src/movies/service";
import { testStores } from "../fixtures/stores";
import { runWorker } from "../../src/worker";
import { testWorker } from "../fixtures/native-worker";
import {
  createFixtureMovieServices,
  fixtureMovie,
} from "../fixtures/movie-services";

const source = {
  name: "Feed Fixture",
  baseUrl: "https://feed.invalid/1/api",
  apiKey: "private-feed-key",
  supportsPagination: true,
};
const feedId = feedIdentity(source, "movie");
function result(key: string): SearchResult<"movie"> {
  return {
    title: `Fixture ${key}`,
    provider: source.name,
    mediaType: "movie",
    sizeBytes: 100,
    url: `https://feed.invalid/download/${key}`,
    guid: key,
    infoHash: null,
    seeders: 1,
    leechers: 0,
    raw: {},
  };
}
function fromOffer(offer: ReleaseOffer): SearchResult<"movie"> {
  return {
    ...result(offer.key),
    ...offer,
    guid: offer.key,
    raw: offer.attributes,
  };
}
function xml(results: SearchResult<"movie">[], offset: number, total: number) {
  return `<rss xmlns:newznab="urn:newznab"><channel><newznab:response offset="${offset}" total="${total}"/>${results
    .map(
      (item) =>
        `<item><title>${item.title}</title><guid>${item.guid}</guid><enclosure url="${item.url}" length="${item.sizeBytes}"/>${item.infoHash ? `<newznab:attr name="infohash" value="${item.infoHash}"/>` : ""}</item>`,
    )
    .join("")}</channel></rss>`;
}

async function until(check: () => boolean | Promise<boolean>) {
  const deadline = Date.now() + 8000;
  while (!(await check())) {
    if (Date.now() > deadline) throw new Error("Feed acceptance timed out");
    await Bun.sleep(15);
  }
}

async function setup() {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "indexer-feed-")),
  );
  const db = new Database(path.join(root, "app.sqlite"));
  initializeApplication(db);
  const repo = testStores(traceFixture(db));
  const settings = repo.settings.ensureSettings();
  Object.assign(settings.movies, {
    managedRoot: root,
    plexViewPath: "/fixture/movies",
  });
  settings.prowlarr = {
    url: "https://feed.invalid",
    apiKey: "private-feed-key",
  };
  repo.settings.updateSettings(settings);
  const fixture = createFixtureMovieServices(root);
  let targetedSearches = 0;
  fixture.services.search = async () => {
    targetedSearches++;
    throw new Error("Feed acquisition must not perform targeted searches");
  };
  const user = repo.identity.upsertUser({
    provider: "local",
    providerUserId: "feeds",
    username: "feeds",
    isAdmin: false,
  });
  const context: FeedHost = {
    db: repo.db,
    getSettings: () => repo.settings.ensureSettings(),
    movieServices: fixture.services,
    indexerFeedSources: async () => [source],
    onLog() {},
  };
  let rows: SearchResult<"movie">[] = [];
  const requests: URL[] = [];
  const gateway = (respond?: (url: URL) => Response) =>
    new IndexerGateway(async (url) => {
      requests.push(new URL(url));
      expect(url.searchParams.has("q")).toBe(false);
      expect(url.searchParams.get("cat")).toBe("2000");
      expect(url.searchParams.get("t")).toBe("search");
      if (respond) return respond(url);
      const offset = Number(url.searchParams.get("offset"));
      return new Response(
        xml(rows.slice(offset, offset + 100), offset, rows.length),
      );
    });
  const setRows = (next: SearchResult<"movie">[]) => {
    rows = next;
    context.indexerFeedGateway = gateway();
  };
  setRows([]);
  let runtime:
    | Awaited<ReturnType<typeof testWorker>>
    | undefined;
  const start = async (
    options: Parameters<typeof testWorker>[1] = {},
  ) => {
    runtime = await testWorker(context, {  ...options });
    return runtime;
  };
  const stop = async () => {
    await runtime?.stop();
    runtime = undefined;
  };
  const wait = async (predicate: () => boolean | Promise<boolean>) =>
    until(async () => {
      await runtime?.reconcile();
      const failed = repo
        .jobs.listActivityJobs()
        .find((job) => job.status === "failed");
      if (failed)
        throw new Error(`Job ${failed.id} (${failed.type}): ${failed.error}`);
      return predicate();
    });
  const done = (id: number) =>
    wait(() => repo.jobs.getJob(id)?.status === "succeeded");
  const sync = async () => {
    const job = repo.jobs.schedule({ type: "indexer_feed_sync", maxAttempts: 1 });
    await done(job.id);
    await wait(() =>
      repo.jobs.listActivityJobs().every(job => job.type === "acquisition"),
    );
    return job;
  };
  const request = (tmdbId = fixtureMovie.tmdbId) =>
    repo.movies.request(
      user.id,
      { ...fixtureMovie, tmdbId },
      settings.movies.qualityPolicy,
    );
  const count = (
    table:
      | "release_inbox"
      | "operation_receipts"
      | "operations",
  ) =>
    (db.query(`SELECT COUNT(*) AS n FROM ${table}`).get() as { n: number }).n;
  return {
    root,
    db,
    repo,
    context,
    fixture,
    requests,
    gateway,
    setRows,
    start,
    stop,
    done,
    sync,
    request,
    count,
    searches: () => targetedSearches,
    close: async () => {
      await stop();
      db.close();
      await fs.rm(root, { recursive: true, force: true });
    },
  };
}

test("feed sync shares one paginated inbox, stops at the previous head, and replays without new fanout", async () => {
  const s = await setup();
  try {
    s.setRows([result("old-head")]);
    await pollIndexers(s.context);
    expect(s.count("release_inbox")).toBe(1);
    s.requests.length = 0;
    s.setRows([
      ...Array.from({ length: 101 }, (_, i) => result(`new-${i}`)),
      result("old-head"),
      result("older"),
    ]);
    await pollIndexers(s.context);
    expect(s.requests.map((url) => url.searchParams.get("offset"))).toEqual([
      "0",
      "100",
    ]);
    expect(s.count("release_inbox")).toBe(103);
    expect(s.repo.releaseInbox.feed(feedId)).toMatchObject({
      head_key: feedReleaseKey(result("new-0")),
      gap_note: null,
    });
    const jobs = s.repo.jobs.listJobsByType("movie_feed_match");
    expect(jobs).toHaveLength(3);
    expect(
      jobs
        .map((job) => JSON.parse(job.payload_json!).releaseIds.length)
        .sort((a, b) => a - b),
    ).toEqual([1, 2, 100]);
    const beforeCommands = s.count("operations");
    s.requests.length = 0;
    await pollIndexers({ ...s.context, indexerFeedGateway: s.gateway() });
    expect(s.requests.map((url) => url.searchParams.get("offset"))).toEqual([
      "0",
    ]);
    expect(s.count("release_inbox")).toBe(103);
    expect(s.repo.jobs.listJobsByType("movie_feed_match")).toHaveLength(3);
    expect(s.count("operations")).toBe(beforeCommands);
    expect(s.searches()).toBe(0);
  } finally {
    await s.close();
  }
});

test("feed catch-up follows provider-capped short pages when the reported total has more history", async () => {
  const s = await setup();
  try {
    s.setRows([result("old-head")]);
    await pollIndexers(s.context);
    const rows = [
      result("new-0"),
      result("new-1"),
      result("new-2"),
      result("old-head"),
    ];
    s.requests.length = 0;
    s.context.indexerFeedGateway = s.gateway((url) => {
      const offset = Number(url.searchParams.get("offset"));
      return new Response(
        xml(rows.slice(offset, offset + 2), offset, rows.length),
      );
    });
    await pollIndexers(s.context);
    expect(s.requests.map((url) => url.searchParams.get("offset"))).toEqual([
      "0",
      "2",
    ]);
    expect(s.count("release_inbox")).toBe(4);
    expect(s.repo.releaseInbox.feed(feedId)).toMatchObject({
      head_key: feedReleaseKey(result("new-0")),
      gap_note: null,
    });
    expect(s.searches()).toBe(0);
  } finally {
    await s.close();
  }
});

for (const deleted of [1, 4]) {
  test(`five retained boundary anchors prevent a false gap when the first ${deleted} releases are deleted`, async () => {
    const s = await setup();
    try {
      const prior = Array.from({ length: 8 }, (_, i) => result(`anchor-${i}`));
      s.setRows(prior);
      await pollIndexers(s.context);
      expect(JSON.parse(s.repo.releaseInbox.feed(feedId)!.boundary_json!)).toEqual(prior.slice(0, 5).map(feedReleaseKey));
      const fresh = Array.from({ length: 101 }, (_, i) => result(`new-${i}`));
      s.requests.length = 0;
      s.setRows([...fresh, ...prior.slice(deleted)]);
      await pollIndexers(s.context);
      expect(s.requests.map(url => url.searchParams.get("offset"))).toEqual(["0", "100"]);
      const feed = s.repo.releaseInbox.feed(feedId)!;
      expect(feed.gap_note).toBeNull();
      expect(feed.gap_since).toBeNull();
      expect(feed.head_key).toBe(feedReleaseKey(fresh[0]!));
      expect(JSON.parse(feed.boundary_json!)).toEqual(fresh.slice(0, 5).map(feedReleaseKey));
      expect(s.count("release_inbox")).toBe(109);
      const before = s.count("operations");
      await pollIndexers({ ...s.context, indexerFeedGateway: s.gateway() });
      expect(s.count("operations")).toBe(before);
      expect(s.searches()).toBe(0);
    } finally { await s.close(); }
  });
}

test("missing every retained anchor signals bounded history uncertainty and later overlap cannot clear it", async () => {
  const s = await setup();
  try {
    const prior = Array.from({ length: 8 }, (_, i) => result(`old-anchor-${i}`));
    s.setRows(prior);
    await pollIndexers(s.context);
    const fresh = Array.from({ length: 1100 }, (_, i) => result(`new-history-${i}`));
    // Older captured rows are not substitutes for the explicit five-key boundary.
    s.setRows([...fresh, ...prior.slice(5)]);
    s.requests.length = 0;
    await pollIndexers(s.context);
    expect(s.requests.map(url => Number(url.searchParams.get("offset")))).toEqual(
      Array.from({ length: 10 }, (_, i) => i * 100),
    );
    const gap = s.repo.releaseInbox.feed(feedId)!;
    expect(gap.gap_since).not.toBeNull();
    expect(gap.gap_note).toContain("previous feed boundary was not found");
    expect(s.count("release_inbox")).toBe(1008);
    expect(JSON.parse(gap.boundary_json!)).toEqual(fresh.slice(0, 5).map(feedReleaseKey));
    s.setRows([result("later-head"), ...fresh.slice(0, 10)]);
    await pollIndexers(s.context);
    const recovered = s.repo.releaseInbox.feed(feedId)!;
    expect(recovered.head_key).toBe(feedReleaseKey(result("later-head")));
    expect(recovered.gap_since).toBe(gap.gap_since);
    expect(recovered.gap_note).toBe(gap.gap_note);
    expect(s.searches()).toBe(0);
  } finally { await s.close(); }
});

test("a missing feed boundary keeps paging past same-capture rows until the known head", async () => {
  const s = await setup();
  try {
    const head = result("head"), neighbor = result("neighbor");
    s.setRows([head, neighbor]);
    await pollIndexers(s.context);
    expect(JSON.parse(s.repo.releaseInbox.feed(feedId)!.boundary_json!)).toEqual([head, neighbor].map(feedReleaseKey));
    s.db.query("UPDATE indexer_feeds SET boundary_json=NULL WHERE id=?").run(feedId);
    const fresh = Array.from({ length: 100 }, (_, i) => result(`fresh-${i}`));
    s.requests.length = 0;
    s.setRows([neighbor, ...fresh, head]);
    await pollIndexers(s.context);
    expect(s.requests.map(url => url.searchParams.get("offset"))).toEqual(["0", "100"]);
    expect(s.count("release_inbox")).toBe(102);
    const feed = s.repo.releaseInbox.feed(feedId)!;
    expect(feed.gap_note).toBeNull();
    expect(JSON.parse(feed.boundary_json!)).toEqual([neighbor, ...fresh.slice(0, 4)].map(feedReleaseKey));
  } finally { await s.close(); }
});

test.each([
  ["missing", null],
  ["invalid JSON", "{"],
  ["invalid member", JSON.stringify([feedReleaseKey(result("head")), feedReleaseKey(result("neighbor")), null])],
  ["mismatched head", JSON.stringify([feedReleaseKey(result("neighbor"))])],
] as const)("feed boundary (%s) cannot use inbox rows or provider dates to hide a gap", async (_, boundary) => {
  const s = await setup();
  try {
    const head = result("head"), neighbor = result("neighbor"), unseen = result("not-reobserved");
    s.setRows([head, neighbor, unseen]);
    await pollIndexers(s.context);
    const candidate = { ...result("unproven"), raw: { pubDate: "1999-01-01T00:00:00Z" } };
    // Captured after the recorded success, with no corresponding successful cursor commit.
    s.repo.releaseInbox.ingest(feedId, [candidate], "2099-01-01T00:00:00.000Z");
    s.db.query("UPDATE indexer_feeds SET boundary_json=? WHERE id=?").run(boundary, feedId);
    expect(s.repo.releaseInbox.boundaryKeys(s.repo.releaseInbox.feed(feedId)!)).toEqual([feedReleaseKey(head)]);
    s.context.indexerFeedGateway = { page: async (_source, media) =>
      ({ results: [candidate, neighbor].map(row => ({ ...row, mediaType: media })), count: 2, total: 2, offset: 0 }) };
    await pollIndexers(s.context);
    const feed = s.repo.releaseInbox.feed(feedId)!;
    expect(feed.gap_note).toContain("previous feed boundary was not found");
    expect(JSON.parse(feed.gap_diagnostics_json!)).toMatchObject({reason:"history-exhausted", anchorsExpected:1});
    expect(feed.head_key).toBe(feedReleaseKey(candidate));
    expect(JSON.parse(feed.boundary_json!)).toEqual([candidate, neighbor, head].map(feedReleaseKey));
    expect(s.searches()).toBe(0);
  } finally { await s.close(); }
});

test("a stale same-head success cannot replace newer anchors or invent a gap", async () => {
  const s = await setup();
  try {
    const prior = Array.from({ length: 5 }, (_, i) => result(`same-head-${i}`));
    s.setRows(prior);
    await pollIndexers(s.context);
    const before = s.repo.releaseInbox.feed(feedId)!;
    const nextKeys = [before.head_key!, feedReleaseKey(result("another-captured-release"))];
    const later = new Date(Date.parse(before.last_success_at!) + 1000).toISOString();
    s.repo.jobs.transaction(() => {
      s.repo.releaseInbox.ingest(feedId, [result("another-captured-release")], later);
      s.repo.releaseInbox.succeed(feedId, before.head_key, null, later, before.head_key, nextKeys, before.boundary_json);
    });
    const committed = s.repo.releaseInbox.feed(feedId)!;
    s.repo.releaseInbox.succeed(feedId, before.head_key, "stale false gap", before.last_success_at!,
      before.head_key, JSON.parse(before.boundary_json!), before.boundary_json);
    expect(s.repo.releaseInbox.feed(feedId)).toEqual(committed);
    expect(JSON.parse(committed.boundary_json!).slice(0, 2)).toEqual(nextKeys);
    expect(committed.gap_note).toBeNull();
  } finally { await s.close(); }
});

test("boundary normalization is bounded, distinct, and preserves a useful older capture on empty success", async () => {
  expect(boundedFeedBoundary([null, "one", "one", "two", "three", "four", "five", "six"]))
    .toEqual(["one", "two", "three", "four", "five"]);
  expect(() => boundedFeedBoundary(["x".repeat(257)])).toThrow("boundary key");
  const s = await setup();
  try {
    s.setRows(Array.from({ length: 5 }, (_, i) => result(`empty-anchor-${i}`)));
    await pollIndexers(s.context);
    const before = s.repo.releaseInbox.feed(feedId)!;
    s.setRows([]);
    await pollIndexers(s.context);
    const after = s.repo.releaseInbox.feed(feedId)!;
    expect(after.head_key).toBe(before.head_key);
    expect(after.boundary_json).toBe(before.boundary_json);
    expect(after.gap_note).not.toBeNull();
  } finally { await s.close(); }
});

test("committed anchors survive a later provider failure and restart without duplicate fanout", async () => {
  const s = await setup();
  let reopened: Database | undefined;
  let failedAfterCommit = false;
  try {
    const prior = Array.from({ length: 5 }, (_, i) => result(`restart-anchor-${i}`));
    s.setRows(prior);
    await pollIndexers(s.context);
    const fresh = Array.from({ length: 101 }, (_, i) => result(`restart-new-${i}`));
    s.setRows([...fresh, prior[4]!]);
    const gateway = s.context.indexerFeedGateway!;
    s.context.indexerFeedSources = async () => [source, { ...source, name: "Second", baseUrl: "https://second.invalid/api" }];
    s.context.indexerFeedGateway = { page: async (...args) => {
      if (args[0].name === "Second") {
        failedAfterCommit = true;
        throw new Error("second provider unavailable");
      }
      return gateway.page(...args);
    } };
    const runtime = await s.start();
    const sync = s.repo.jobs.schedule({ type: "indexer_feed_sync", maxAttempts: 1 });
    await until(async () => { await runtime.reconcile(); return s.repo.jobs.getJob(sync.id)?.status === "failed"; });
    expect(failedAfterCommit).toBe(true);
    const runId = operationRow(s.repo.db, sync.id)!.id;
    const committed = s.repo.releaseInbox.feed(feedId)!;
    expect(committed.gap_note).toBeNull();
    expect(JSON.parse(committed.boundary_json!)).toEqual(fresh.slice(0, 5).map(feedReleaseKey));
    const count = s.count("release_inbox");
    const matches = s.repo.jobs.listJobsByType("movie_feed_match").length;
    expect(count).toBe(106);
    expect(matches).toBe(3);
    await s.stop();
    reopened = new Database(path.join(s.root, "app.sqlite"));
    const repo = testStores(traceFixture(reopened));
    expect(repo.releaseInbox.feed(feedId)).toEqual(committed);
    s.context.db = repo.db;
    s.context.getSettings = () => repo.settings.ensureSettings();
    s.context.indexerFeedSources = async () => [source];
    let networkReads = 0;
    s.context.indexerFeedGateway = { page: async () => { networkReads++; throw new Error("Completed feed pages must replay locally"); } };
    await s.start();
    repo.jobs.retry(sync.id);
    await s.done(sync.id);
    expect(operationRow(repo.db, sync.id)!.id).toBe(runId);
    expect(networkReads).toBe(0);
    expect(repo.releaseInbox.feed(feedId)).toEqual(committed);
    expect(s.count("release_inbox")).toBe(count);
    expect(repo.jobs.listJobsByType("movie_feed_match")).toHaveLength(matches);
    expect(s.searches()).toBe(0);
  } finally { await s.stop(); reopened?.close(); await s.close(); }
}, 15_000);

// Compare immutable source, observation and delivery identities even if an
// earlier page has already finished processing by the time a later one fails.
function pageHistory(db:Database) {
  const rows=db.query<{id:number;title:string},[]>(
    "SELECT id,payload_json->>'$.title' AS title FROM release_inbox ORDER BY id").all();
  const pages=db.query<{event_id:string;event:string;at:string;job:number;run_id:string;ids:string},[]>(`
    SELECT e.event_id,e.event,e.at,e.source_job_id AS job,j.id AS run_id,j.input_json->'$.releaseIds' AS ids
    FROM engine_trace e LEFT JOIN operations j ON j.receipt=e.source_job_id AND j.kind='movie_feed_match'
    WHERE e.event->>'$.kind'='arrived' ORDER BY e.id`).all();
  expect(pages.every(p=>!!p.run_id && !!p.job && !!p.ids)).toBe(true);
  expect(pages.flatMap(p=>JSON.parse(p.ids) as number[])).toEqual(rows.map(r=>r.id));
  expect(db.query("SELECT receipt FROM operations WHERE kind='movie_feed_match' ORDER BY receipt").values())
    .toEqual(pages.map(p=>[p.job]));
  expect(db.query("SELECT id FROM lifecycle_acquisitions").values()).toEqual([]);
  expect(db.query("SELECT acquisition_id FROM lifecycle_engine_deliveries").values()).toEqual([]);
  return {rows,pages};
}

function expectPreserved(db:Database, earlier:ReturnType<typeof pageHistory>) {
  const current=pageHistory(db);
  expect(current.rows.slice(0,earlier.rows.length)).toEqual(earlier.rows);
  expect(current.pages.slice(0,earlier.pages.length)).toEqual(earlier.pages);
  return current;
}

for (const failureAt of ["second-fanout", "cursor"]) {
  test(`feed ${failureAt} failure preserves committed pages and rolls back the failed page and cursor before safe replay`, async () => {
    const s = await setup();
    try {
      // Initialize jobs, then hold dispatch so pending outbox rows are observable.
      await s.start();
      await s.stop();
      s.setRows([result("old-head")]);
      await pollIndexers(s.context);
      const before = s.repo.releaseInbox.feed(feedId)!;
      const original=pageHistory(s.db);
      const jobs = s.count("operation_receipts"),
        commands = s.count("operations");
      s.setRows([
        ...Array.from({ length: 200 }, (_, i) => result(`new-${i}`)),
        result("final-new"), result("old-head"),
      ]);
      s.db.exec(
        failureAt === "second-fanout"
          ? `CREATE TRIGGER reject_feed BEFORE INSERT ON operations
           WHEN NEW.kind='movie_feed_match'
             AND (SELECT COUNT(*) FROM operations WHERE kind='movie_feed_match')>=2
           BEGIN SELECT RAISE(ABORT,'injected feed commit failure'); END`
          : `CREATE TRIGGER reject_feed BEFORE UPDATE OF head_key ON indexer_feeds
           WHEN NEW.head_key != OLD.head_key
           BEGIN SELECT RAISE(ABORT,'injected feed commit failure'); END`,
      );
      await expect(pollIndexers(s.context)).rejects.toThrow(
        "injected feed commit failure",
      );
      const survived=failureAt==="second-fanout" ? 1 : 2;
      const held=expectPreserved(s.db,original);
      expect(held.rows.map(r=>r.title)).toEqual([result("old-head").title,
        ...Array.from({length:survived*100},(_,i)=>result("new-"+i).title)]);
      expect(held.pages).toHaveLength(1+survived);
      expect(s.count("operation_receipts")).toBe(jobs+survived);
      expect(s.count("operations")).toBe(commands+survived);
      expect(s.db.query("SELECT id FROM engine_trace WHERE decision IS NOT NULL").values()).toEqual([]);
      expect(s.repo.releaseInbox.feed(feedId)).toEqual(before);
      s.db.exec("DROP TRIGGER reject_feed");
      await pollIndexers(s.context);
      expect(s.count("release_inbox")).toBe(202);
      expect(s.count("operation_receipts")).toBe(jobs + 3);
      expect(s.count("operations")).toBe(commands + 3);
      const recovered=expectPreserved(s.db,held);
      expect(recovered.rows.at(-1)!.title).toBe(result("final-new").title);
      expect(recovered.pages).toHaveLength(4);
      expect(s.repo.jobs.listJobsByType("torrent_reuse_feed")).toHaveLength(0);
      expect(s.repo.releaseInbox.feed(feedId)!.head_key).toBe(
        feedReleaseKey(result("new-0")),
      );
      await pollIndexers(s.context);
      expect(s.count("operation_receipts")).toBe(jobs + 3);
      expect(s.count("release_inbox")).toBe(202);
      expect(pageHistory(s.db)).toEqual(recovered);
    } finally {
      await s.close();
    }
  });
}

test("a failed later page preserves the prior head/batch and durable cooldown survives a fresh gateway and repo", async () => {
  const s = await setup();
  let reopened: Database | undefined;
  try {
    s.setRows(Array.from({ length: 5 }, (_, i) => result(`failure-anchor-${i}`)));
    await pollIndexers(s.context);
    const before = s.repo.releaseInbox.feed(feedId)!;
    const original=pageHistory(s.db);
    const fresh = Array.from({ length: 100 }, (_, i) => result(`partial-${i}`));
    s.context.indexerFeedGateway = s.gateway((url) =>
      Number(url.searchParams.get("offset")) === 0
        ? new Response(xml(fresh, 0, 500))
        : new Response("private upstream credential details", {
            status: 429,
            headers: { "Retry-After": "300" },
          }),
    );
    await pollIndexers(s.context);
    const failed = s.repo.releaseInbox.feed(feedId)!;
    expect(failed.head_key).toBe(before.head_key);
    expect(failed.boundary_json).toBe(before.boundary_json);
    expect(failed.last_success_at).toBe(before.last_success_at);
    expect(failed.retry_at && Date.parse(failed.retry_at)).toBeGreaterThan(
      Date.now(),
    );
    expect(failed.last_error).toContain("429");
    expect(JSON.stringify(failed)).not.toContain("private upstream");
    expect(JSON.stringify(failed)).not.toContain("private-feed-key");
    const held=expectPreserved(s.db,original);
    expect(held.rows.slice(5).map(r=>r.title)).toEqual(fresh.map(r=>r.title));
    expect(held.pages).toHaveLength(2);
    reopened = new Database(path.join(s.root, "app.sqlite"));
    const repo = testStores(traceFixture(reopened));
    const requests = s.requests.length;
    await pollIndexers({
      ...s.context,
      db: repo.db,
      getSettings: () => repo.settings.ensureSettings(),
      indexerFeedGateway: s.gateway(() => {
        throw new Error("Persisted cooldown was ignored");
      }),
    });
    expect(s.requests).toHaveLength(requests);
    expect(repo.releaseInbox.feed(feedId)).toEqual(failed);
    expect(pageHistory(reopened)).toEqual(held);
    repo.releaseInbox.fail(
      feedId,
      indexerFailure(source.name, 503, Date.now() - 1),
      new Date().toISOString(),
    );
    await pollIndexers({
      ...s.context,
      db: repo.db,
      getSettings: () => repo.settings.ensureSettings(),
      indexerFeedGateway: s.gateway(url => {
        const offset=Number(url.searchParams.get("offset"));
        const recovered=[...fresh,result("last-page"),result("failure-anchor-0")];
        return new Response(xml(recovered.slice(offset,offset+100),offset,recovered.length));
      }),
    });
    expect(repo.releaseInbox.feed(feedId)).toMatchObject({
      head_key: feedReleaseKey(fresh[0]!),
      retry_at: null,
      last_error: null,
    });
    const recovered=expectPreserved(reopened,held);
    expect(recovered.rows.slice(105).map(r=>r.title)).toEqual([result("last-page").title]);
    expect(recovered.pages).toHaveLength(3);
    expect(s.searches()).toBe(0);
  } finally {
    reopened?.close();
    await s.close();
  }
});

test("one failed provider does not prevent another provider from ingesting or invent per-title fallback searches", async () => {
  const s = await setup();
  try {
    s.setRows([result("prior")]);
    await pollIndexers(s.context);
    const before = s.repo.releaseInbox.feed(feedId)!;
    const healthy = {
      ...source,
      name: "Healthy",
      baseUrl: "https://feed.invalid/2/api",
    };
    s.context.indexerFeedSources = async () => [source, healthy];
    s.context.indexerFeedGateway = s.gateway((url) =>
      url.pathname === "/1/api"
        ? new Response("private failure", { status: 503 })
        : new Response(xml([result("healthy-new")], 0, 1)),
    );
    await pollIndexers(s.context);
    expect(s.repo.releaseInbox.feed(feedId)).toMatchObject({
      head_key: before.head_key,
      last_success_at: before.last_success_at,
    });
    expect(s.repo.releaseInbox.feed(feedId)!.last_error).toContain("503");
    expect(
      s.repo.releaseInbox.feed(feedIdentity(healthy, "movie")),
    ).toMatchObject({
      head_key: feedReleaseKey(result("healthy-new")),
      last_error: null,
    });
    expect(s.count("release_inbox")).toBe(2);
    expect(s.repo.jobs.listJobsByType("movie_feed_match")).toHaveLength(2);
    expect(s.repo.jobs.listJobsByType("movie_acquire")).toHaveLength(0);
    expect(s.searches()).toBe(0);
  } finally {
    await s.close();
  }
});

for (const outage of ["cooldown", "429", "503", "403"] as const) {
  test(`real SQLite isolates a provider ${outage} while other providers and media progress`, async () => {
    const s = await setup();
    try {
      const healthy = { ...source, name: "Healthy", baseUrl: "https://feed.invalid/2/api" };
      const retryAt = Date.now() + 300_000;
      const blocked = outage === "cooldown" ? { ...source, availableAfter: retryAt } : source;
      const mediaCalls: string[] = [];
      const requests: URL[] = [];
      const logs: string[] = [];
      s.context.onLog = (line) => { logs.push(line); };
      s.context.indexerFeedMediaSources = async (media) => {
        mediaCalls.push(media);
        return [blocked, healthy];
      };
      s.context.indexerFeedGateway = new IndexerGateway(async (url) => {
        requests.push(url);
        expect(url.searchParams.has("q")).toBe(false);
        expect(url.searchParams.get("t")).toBe("search");
        return url.pathname === "/1/api"
          ? new Response("mam_id=private upstream credentials private-feed-key", {
              status: Number(outage), headers: { "Retry-After": "300" },
            })
          : new Response(xml([result(`healthy-${url.searchParams.get("cat")}`)], 0, 1));
      });
      await s.start();
      const job = s.repo.jobs.schedule({ type: "indexer_feed_sync", maxAttempts: 3 });
      await s.done(job.id);
      expect(mediaCalls).toEqual(["movie", "tv", "audio", "ebook"]);
      expect(s.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
      for (const media of ["movie", "tv", "audio", "ebook"] as const) {
        const failed = s.repo.releaseInbox.feed(feedIdentity(source, media))!;
        expect(failed.head_key).toBeNull();
        expect(failed.last_success_at).toBeNull();
        expect(failed.last_error).toContain(outage === "cooldown" ? "cooldown" : `HTTP ${outage}`);
        if (outage === "403") expect(failed.retry_at).toBeNull();
        else expect(Date.parse(failed.retry_at!)).toBeGreaterThan(Date.now());
        expect(s.repo.releaseInbox.feed(feedIdentity(healthy, media))).toMatchObject({ last_error: null, retry_at: null });
        expect(s.repo.releaseInbox.feed(feedIdentity(healthy, media))!.head_key).not.toBeNull();
      }
      expect(requests.filter((url) => url.pathname === "/1/api")).toHaveLength(outage === "cooldown" ? 0 : 1);
      expect(s.count("release_inbox")).toBe(4);
      expect(s.repo.jobs.listJobsByType("movie_feed_match")).toHaveLength(1);
      expect(s.repo.jobs.listJobsByType("tv_feed_match")).toHaveLength(1);
      expect(s.repo.jobs.listJobsByType("book_feed_match")).toHaveLength(2);
      const persisted = JSON.stringify({ run: s.repo.jobs.getJob(job.id), feeds: s.repo.releaseInbox.feeds(), logs });
      for (const secret of ["mam_id", "private upstream", "private-feed-key"]) expect(persisted).not.toContain(secret);
      if (outage === "429") expect(persisted).toContain("not rate limiting");
      expect(s.searches()).toBe(0);
    } finally { await s.close(); }
  });
}

test("real SQLite replays a later-page failure after storage repair/restart, then retries only the due feed", async () => {
  const s = await setup();
  try {
    const prior = Array.from({ length: 5 }, (_, i) => result(`prior-anchor-${i}`));
    s.setRows(prior);
    await pollIndexers(s.context);
    const before = s.repo.releaseInbox.feed(feedId)!;
    const original=pageHistory(s.db);
    const healthy = { ...source, name: "Healthy", baseUrl: "https://feed.invalid/2/api" };
    s.context.indexerFeedSources = async () => [source, healthy];
    const partial = Array.from({ length: 100 }, (_, i) => result(`early-${i}`));
    s.context.indexerFeedGateway = s.gateway((url) =>
      Number(url.searchParams.get("offset")) === 0
        ? new Response(xml(partial, 0, 500))
        : new Response("mam_id=private private-feed-key", { status: 429, headers: { "Retry-After": "300" } }),
    );
    s.db.exec(`CREATE TRIGGER reject_feed_failure BEFORE UPDATE ON indexer_feeds
      WHEN NEW.last_error IS NOT NULL
      BEGIN SELECT RAISE(ABORT,'injected failure storage outage'); END`);
    const runtime = await s.start();
    const job = s.repo.jobs.schedule({ type: "indexer_feed_sync", maxAttempts: 1 });
    await until(async () => { await runtime.reconcile(); return s.repo.jobs.getJob(job.id)?.status === "failed"; });
    const runId = operationRow(s.repo.db, job.id)!.id;
    const failed = s.repo.operations.get(runId);
    expect(failed?.status).toBe("failed");
    expect(s.repo.releaseInbox.feed(feedId)).toEqual(before);
    const held=expectPreserved(s.db,original);
    expect(held.rows.slice(5).map(r=>r.title)).toEqual(partial.map(r=>r.title));
    expect(held.pages).toHaveLength(2);
    expect(s.repo.releaseInbox.feed(feedIdentity(healthy, "movie"))).toBeNull();
    for (const secret of ["mam_id", "private-feed-key"]) expect(JSON.stringify(failed)).not.toContain(secret);

    await s.stop();
    s.db.exec("DROP TRIGGER reject_feed_failure");
    s.requests.length = 0;
    // A fresh gateway has no in-memory backoff/cache. Blocked pages must replay.
    s.context.indexerFeedGateway = s.gateway((url) => {
      if (url.pathname === "/1/api") throw new Error("Blocked page unexpectedly fetched again");
      return new Response(xml([result("healthy-first")], 0, 1));
    });
    await s.start();
    s.repo.jobs.retry(job.id);
    await s.done(job.id);
    expect(operationRow(s.repo.db, job.id)?.generation).toBe(0);
    const blocked = s.repo.releaseInbox.feed(feedId)!;
    expect(blocked.head_key).toBe(before.head_key);
    expect(blocked.boundary_json).toBe(before.boundary_json);
    expect(blocked.last_success_at).toBe(before.last_success_at);
    expect(Date.parse(blocked.retry_at!)).toBeGreaterThan(Date.now());
    expect(s.requests.map((url) => url.pathname)).toEqual(["/2/api"]);
    expect(s.count("release_inbox")).toBe(106);
    const restartedPages=expectPreserved(s.db,held);
    expect(s.repo.jobs.listJobsByType("movie_feed_match")).toHaveLength(3);

    await s.stop();
    s.requests.length = 0;
    s.context.indexerFeedGateway = s.gateway((url) => {
      if (url.pathname === "/1/api") throw new Error("Persisted provider retry was ignored");
      return new Response(xml([result("healthy-second"), result("healthy-first")], 0, 2));
    });
    await s.start();
    await s.sync();
    expect(s.requests.map((url) => url.pathname)).toEqual(["/2/api"]);
    expect(s.repo.releaseInbox.feed(feedId)).toEqual(blocked);
    expect(s.count("release_inbox")).toBe(107);
    const healthyPages=expectPreserved(s.db,restartedPages);

    await s.stop();
    s.repo.releaseInbox.fail(feedId, indexerFailure(source.name, 429, Date.now() - 1), new Date().toISOString());
    s.requests.length = 0;
    s.context.indexerFeedGateway = s.gateway((url) => {
      const rows=url.pathname==="/1/api" ? [result("recovered"),...partial,...prior] : [result("healthy-second")];
      const offset=Number(url.searchParams.get("offset"));
      return new Response(xml(rows.slice(offset,offset+100),offset,rows.length));
    });
    await s.start();
    await s.sync();
    expect(s.requests.map((url) => url.pathname)).toEqual(["/1/api", "/1/api", "/2/api"]);
    expect(s.repo.releaseInbox.feed(feedId)).toMatchObject({
      head_key: feedReleaseKey(result("recovered")), last_error: null, retry_at: null,
    });
    expect(s.count("release_inbox")).toBe(108);
    const recovered=expectPreserved(s.db,healthyPages);
    expect(recovered.rows.slice(107).map(r=>r.title)).toEqual([result("recovered").title]);
    expect(s.repo.jobs.listJobsByType("movie_feed_match")).toHaveLength(5);
    expect(s.searches()).toBe(0);
  } finally { await s.close(); }
}, 15_000);

for (const interruption of ["cancellation", "configuration", "programming"] as const) {
  test(`real SQLite keeps ${interruption} fatal/control, not provider downtime`, async () => {
    const s = await setup();
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    let entered = false;
    let calls = 0;
    try {
      const healthy = { ...source, name: "Healthy", baseUrl: "https://feed.invalid/2/api" };
      s.context.indexerFeedSources = async () => [source, healthy];
      s.context.indexerFeedGateway = { page: async () => {
        calls++;
        entered = true;
        await gate;
        if (interruption === "programming") throw new TypeError("invalid feed page implementation");
        throw new IndexerError(indexerFailure(source.name, 429, Date.now() + 300_000));
      } };
      const runtime = await s.start();
      const job = s.repo.jobs.schedule({ type: "indexer_feed_sync", maxAttempts: 1 });
      await runtime.reconcile();
      await until(() => entered);
      if (interruption === "cancellation") s.repo.jobs.cancel(job.id);
      if (interruption === "configuration") {
        const settings = s.repo.settings.ensureSettings();
        settings.prowlarr.apiKey = "repaired-key";
        s.repo.settings.updateSettings(settings);
      }
      release();
      await until(async () => {
        await runtime.reconcile();
        return s.repo.jobs.getJob(job.id)?.status === (interruption === "cancellation" ? "cancelled" : "failed");
      });
      expect(s.repo.jobs.getJobStatus(job.id)).toBe(interruption === "cancellation" ? "cancelled" : "failed");
      expect(s.repo.releaseInbox.feed(feedId)).toMatchObject({
        last_error: null, retry_at: null, last_success_at: null,
      });
      expect(s.repo.releaseInbox.feed(feedIdentity(healthy, "movie"))).toBeNull();
      expect(s.count("release_inbox")).toBe(0);
      expect(s.repo.jobs.listJobsByType("movie_feed_match")).toHaveLength(0);
      expect(calls).toBe(1);
    } finally {
      release();
      await s.close();
    }
  });
}

test("bounded history records an observable gap without falling back to a movie search", async () => {
  const s = await setup();
  try {
    s.setRows([result("unreachable-old-head")]);
    await pollIndexers(s.context);
    const unpaged = { ...source, supportsPagination: false };
    s.context.indexerFeedSources = async () => [unpaged];
    s.setRows(Array.from({ length: 200 }, (_, i) => result(`recent-${i}`)));
    s.requests.length = 0;
    await pollIndexers(s.context);
    expect(s.requests).toHaveLength(1);
    expect(s.count("release_inbox")).toBe(101);
    const feed = s.repo.releaseInbox.feed(feedId)!;
    expect(feed.head_key).toBe(feedReleaseKey(result("recent-0")));
    expect(feed.gap_since).not.toBeNull();
    expect(feed.gap_note).toContain("previous feed boundary was not found");
    expect(feed.gap_note).toContain("no per-title search was started");
    expect(s.searches()).toBe(0);
  } finally {
    await s.close();
  }
});

// Let the scheduler commit the page, assignment and transfer in distinct
// turns. Replaying a feed receipt must not make it a second acquisition.
function movieFeed(s: Awaited<ReturnType<typeof setup>>) {
  const {targetId,requestId} = s.request();
  const clock = videoClock(s.db);
  const ports = videoProviders({movie:s.fixture.services});
  const adds = spyOn(s.fixture.services.client,"ensureAdded");
  const deliveries = () => s.db.query<{owner:string; release:number; source:number},[]>(
    "SELECT acquisition_id AS owner,release_id AS release,source_job_id AS source FROM lifecycle_engine_deliveries ORDER BY release_id").all();
  return {
    target: () => s.repo.movies.target(targetId)!,
    view: () => movieRequestView(forMovieRequestView(s.repo), requestId),
    acquisitions: () => s.repo.movies.acquisitions(targetId),
    deliveries, adds,
    async page(key: string, width: number) {
      const offer = fromOffer(s.fixture.addOffer(key,width));
      s.setRows([offer]);
      await pollIndexers(s.context);
      const row = s.db.query<{release:number; source:number; event:string},[]>(`
        SELECT r.id AS release,e.source_job_id AS source,e.event_id AS event FROM release_inbox r
        JOIN engine_trace e ON e.event->>'$.kind'='arrived'
        JOIN operations o ON o.receipt=e.source_job_id
        WHERE r.id IN (SELECT value FROM json_each(o.input_json,'$.releaseIds'))
        ORDER BY r.id DESC LIMIT 1`).get()!;
      return { ...row, receipt:s.repo.jobs.getJob(row.source)!, offer };
    },
    async finish(owner: string) {
      const id = "acquisition:"+owner;
      for (let i=0;i<10 && s.repo.operations.get(id)?.status!=="done";i++) {
        clock.advance();
        expect(await discoveryTick(s.context,s.repo.jobs.acquisitionReceipt(owner))).toBe(true);
      }
      expect(s.repo.operations.get(id)?.status).toBe("done");
    },
    [Symbol.dispose]() {
      adds.mockRestore();
      ports.mockRestore();
      clock[Symbol.dispose]();
    },
  };
}

test("RSS delivery rolls back the acquisition and decision together and retries the saved page once", async () => {
  const s = await setup();
  try {
    using movie = movieFeed(s);
    const page = await movie.page("rollback",1280);
    s.db.exec(`CREATE TEMP TRIGGER reject_delivery BEFORE INSERT ON lifecycle_engine_deliveries
      BEGIN SELECT RAISE(ABORT,'injected delivery failure'); END`);
    await expect(feedTask(s.context,page.receipt)).rejects.toThrow("injected delivery failure");
    expect(movie.acquisitions()).toEqual([]);
    expect(movie.deliveries()).toEqual([]);
    expect(s.db.query("SELECT id FROM operations WHERE kind='acquisition'").values()).toEqual([]);
    expect(s.db.query("SELECT event_id,decision IS NULL FROM engine_trace WHERE source_job_id=?")
      .values(page.source)).toEqual([[page.event,1]]);
    expect(s.fixture.stats.snatches).toBe(0);
    const receipts=()=>s.db.query("SELECT event_id FROM lifecycle_engine_receipts WHERE source_job_id=? ORDER BY event_id")
      .values(page.source).flat();
    expect(receipts()).toEqual([]);
    // Only the accepted operation and inbox rows survive the rollback.
    // Retrying must succeed even if the diagnostic recorder disappears.
    s.db.exec("DROP TRIGGER reject_delivery; DROP TABLE engine_trace");
    expect(await feedTask(s.context,page.receipt)).toBe("done");
    const committed=receipts();
    expect(committed).toContain(page.event);
    const saved = movie.deliveries();
    expect(saved).toHaveLength(1);
    const {owner} = saved[0]!;
    expect(saved[0]).toMatchObject({release:page.release,source:page.source});
    const expected = releaseOfferFromResult({...page.offer,provider:source.name});
    expect(pendingFeed(s.db,owner)).toMatchObject([{key:expected.key,via:"rss"}]);
    // A retried match can re-read the source with no cached interpretation.
    expect(s.db.run("DELETE FROM lifecycle_engine_readings").changes).toBeGreaterThan(0);
    expect(await feedTask(s.context,page.receipt)).toBe("done");
    expect(receipts()).toEqual(committed);
    expect(movie.deliveries()).toEqual(saved);
    expect(movie.acquisitions()).toHaveLength(1);
    expect(s.requests).toHaveLength(1);
    await movie.finish(owner);
    expect(pendingFeed(s.db,owner)).toEqual([]);
    expect(movie.view().available).toBe(true);
    expect(movie.adds).toHaveBeenCalledTimes(1);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.searches()).toBe(0);
  } finally { await s.close(); }
});

test("replaying a promoted RSS upgrade preserves playback and never downloads or promotes it twice", async () => {
  const s = await setup();
  try {
    using movie = movieFeed(s);
    const initial = await movie.page("original",1280);
    expect(await feedTask(s.context,initial.receipt)).toBe("done");
    await movie.finish(movie.deliveries()[0]!.owner);
    const original = movie.target().active_version_id!;
    const file = path.join(s.root,"objects",s.repo.movies.version(original)!.files[0]!.relativePath);
    const bytes = await fs.readFile(file);
    const page = await movie.page("upgrade",1920);
    // Lose the acknowledgement after the assignment commits. The acquisition
    // can finish before the feed operation gets its next chance to run.
    s.db.exec(`CREATE TEMP TRIGGER lose_dispatch BEFORE UPDATE OF status ON operations
      WHEN NEW.receipt=${page.source} AND NEW.status='done'
      BEGIN SELECT RAISE(ABORT,'dispatch interrupted'); END`);
    await expect(feedTask(s.context,page.receipt)).rejects.toThrow("dispatch interrupted");
    s.db.exec("DROP TRIGGER lose_dispatch");
    const saved = movie.deliveries();
    expect(saved).toHaveLength(2);
    expect(movie.acquisitions()[0]!.reason).toBe("upgrade");
    const library = s.fixture.services.library;
    const verify = library.verify.bind(library);
    using proof = spyOn(library,"verify").mockImplementation(async (...args)=>{
      expect(movie.view()).toMatchObject({available:true,upgrading:true});
      expect(movie.target().active_version_id).toBe(original);
      expect(await fs.readFile(file)).toEqual(bytes);
      return verify(...args);
    });
    await movie.finish(saved[1]!.owner);
    expect(proof).toHaveBeenCalledTimes(1);
    const promoted = movie.target();
    expect(promoted.active_version_id).not.toBe(original);
    expect(movie.view()).toMatchObject({available:true,upgrading:false});
    expect(await feedTask(s.context,page.receipt)).toBe("done");
    await pollIndexers(s.context);
    expect(movie.target()).toMatchObject({active_version_id:promoted.active_version_id,revision:promoted.revision});
    expect(movie.deliveries()).toEqual(saved);
    expect(movie.acquisitions()).toHaveLength(2);
    expect(s.count("release_inbox")).toBe(2);
    expect(movie.adds).toHaveBeenCalledTimes(2);
    expect(s.fixture.stats).toMatchObject({snatches:2,removals:0});
    expect(s.fixture.downloads.size).toBe(2);
    expect(await fs.readFile(file)).toEqual(bytes);
    expect(s.searches()).toBe(0);
  } finally { await s.close(); }
});

test("an RSS upgrade received during publication waits for its owner then promotes without another poll", async () => {
  const s = await setup();
  try {
    using movie = movieFeed(s);
    const initial = await movie.page("busy",1280);
    expect(await feedTask(s.context,initial.receipt)).toBe("done");
    const library = s.fixture.services.library;
    const verify = library.verify.bind(library);
    let pending: Awaited<ReturnType<typeof movie.page>> | undefined;
    using hold = spyOn(library,"verify").mockImplementation(async (...args)=>{
      if (!pending) {
        pending = await movie.page("better",1920);
        expect(await feedTask(s.context,pending.receipt)).toBe("waiting");
        expect(movie.acquisitions()).toHaveLength(1);
        expect(movie.deliveries()).toHaveLength(1);
      }
      return verify(...args);
    });
    await movie.finish(movie.deliveries()[0]!.owner);
    const original = movie.target().active_version_id!;
    expect(original).toBeNumber();
    expect(pending).toBeDefined();
    const operation = operationRow(s.repo.db, pending!.source)!.id;
    s.repo.operations.wake(operation);
    expect(await feedTask(s.context,pending!.receipt)).toBe("done");
    const deliveries = movie.deliveries();
    expect(deliveries).toHaveLength(2);
    expect(deliveries[1]).toMatchObject({source:pending!.source,release:pending!.release});
    await movie.finish(deliveries[1]!.owner);
    const selected = movie.target().active_version_id!;
    expect(selected).not.toBe(original);
    expect(s.repo.movies.version(selected)!.facts.width).toBe(1920);
    expect(movie.acquisitions().map(a=>a.reason).sort()).toEqual(["initial","upgrade"]);
    expect(movie.adds).toHaveBeenCalledTimes(2);
    expect(s.fixture.stats.snatches).toBe(2);
    expect(s.requests).toHaveLength(2);
    expect(s.searches()).toBe(0);
  } finally { await s.close(); }
});

test("the periodic worker schedules one shared feed sync, never a search job per requested movie", async () => {
  const s = await setup();
  let stop = false;
  for (let id = 101; id < 106; id++) s.request(id);
  s.setRows([]);
  const worker = runWorker(
    { ...s.context, shouldStop: () => stop },
    {  },
  );
  try {
    await until(
      () =>
        s.repo.jobs.listJobsByType("indexer_feed_sync")[0]?.status === "succeeded" &&
        s.repo.jobs.listJobsByType("movie_reconcile")[0]?.status === "succeeded",
    );
    await Bun.sleep(220);
    expect(s.repo.jobs.listJobsByType("indexer_feed_sync")).toHaveLength(1);
    expect(s.repo.jobs.listJobsByType("movie_acquire")).toHaveLength(0);
    expect(s.repo.jobs.listJobsByType("movie_feed_match")).toHaveLength(0);
    expect(s.requests).toHaveLength(1);
    expect(s.searches()).toBe(0);
  } finally {
    stop = true;
    await worker;
    await s.close();
  }
}, 15_000);
