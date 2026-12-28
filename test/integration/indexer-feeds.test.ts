import { forMovieAdmission, forMovieRequestView } from "../fixtures/inputs";
import { pollIndexers, feedTask, type FeedHost } from "../fixtures/feed-worker";
import { expect, test } from "bun:test";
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
import {
  movieRequestView,
  queueMovieAcquisition,
} from "../../src/movies/service";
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
  const repo = testStores(db);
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
    movieFeedMatcher: async ({ targets, offers }) =>
      targets.map((target) => ({
        targetId: target.targetId,
        releaseIndexes: offers.map((_, index) => index),
        reason: "Fixture matches movie identity",
      })),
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
        .jobs.listExecutionJobs()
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
      repo.jobs.listExecutionJobs().every((job) => job.status === "succeeded"),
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
      | "release_considerations"
      | "operation_receipts"
      | "operations"
      | "movie_version_keys",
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
    wait,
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
    const runId = s.repo.jobs.getJobExecution(sync.id)!.run_id;
    const committed = s.repo.releaseInbox.feed(feedId)!;
    expect(committed.gap_note).toBeNull();
    expect(JSON.parse(committed.boundary_json!)).toEqual(fresh.slice(0, 5).map(feedReleaseKey));
    const count = s.count("release_inbox");
    const matches = s.repo.jobs.listJobsByType("movie_feed_match").length;
    expect(count).toBe(106);
    expect(matches).toBe(3);
    await s.stop();
    reopened = new Database(path.join(s.root, "app.sqlite"));
    const repo = testStores(reopened);
    expect(repo.releaseInbox.feed(feedId)).toEqual(committed);
    s.context.db = repo.db;
    s.context.getSettings = () => repo.settings.ensureSettings();
    s.context.indexerFeedSources = async () => [source];
    let networkReads = 0;
    s.context.indexerFeedGateway = { page: async () => { networkReads++; throw new Error("Completed feed pages must replay locally"); } };
    await s.start();
    repo.jobs.retry(sync.id);
    await s.done(sync.id);
    expect(repo.jobs.getJobExecution(sync.id)!.run_id).toBe(runId);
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
    FROM lifecycle_engine_events e LEFT JOIN operations j ON j.receipt=e.source_job_id AND j.kind='movie_feed_match'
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
      expect(s.db.query("SELECT id FROM lifecycle_engine_events WHERE decision IS NOT NULL").values()).toEqual([]);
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
    const repo = testStores(reopened);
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
    const runId = s.repo.jobs.getJobExecution(job.id)!.run_id;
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
    expect(s.repo.jobs.jobExecutionGeneration(job.id)).toBe(0);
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

test("matching dispatch rolls back acquisition/outbox with its consideration and retries saved matching safely", async () => {
  const s = await setup();
  try {
    const request = s.request();
    let matches = 0;
    s.context.movieFeedMatcher = async ({ targets }) => {
      matches++;
      return targets.map((target) => ({
        targetId: target.targetId,
        releaseIndexes: [0],
        reason: "Saved fixture match",
      }));
    };
    const runtime = await s.start();
    s.db
      .exec(`CREATE TRIGGER reject_consideration BEFORE INSERT ON release_considerations
      BEGIN SELECT RAISE(ABORT,'injected consideration failure'); END`);
    s.setRows([fromOffer(s.fixture.addOffer("atomic-recovery", 1280))]);
    const sync = s.repo.jobs.schedule({
      type: "indexer_feed_sync",
      maxAttempts: 1,
    });
    await s.done(sync.id);
    await until(async () => {
      await runtime.reconcile();
      return s.repo.jobs.listJobsByType("movie_feed_match")[0]?.status === "failed";
    });
    const match = s.repo.jobs.listJobsByType("movie_feed_match")[0]!;
    const runId = s.repo.jobs.getJobExecution(match.id)!.run_id;
    expect(match.error).toBe("movie_feed_match-failed");
    expect(matches).toBe(1);
    expect(s.repo.movies.acquisitions(request.targetId)).toHaveLength(0);
    expect(s.repo.jobs.listJobsByType("movie_acquire")).toHaveLength(0);
    expect(s.count("release_considerations")).toBe(0);
    expect(s.fixture.stats.snatches).toBe(0);
    expect(s.repo.jobs.pendingJobs()).toHaveLength(0);
    s.db.exec("DROP TRIGGER reject_consideration");
    s.repo.jobs.retry(match.id);
    await s.done(match.id);
    await s.wait(() =>
      s.repo.jobs.listExecutionJobs().every((job) => job.status === "succeeded"),
    );
    expect(s.repo.jobs.getJobExecution(match.id)!.run_id).toBe(runId);
    expect(matches).toBe(1);
    expect(s.repo.movies.acquisitions(request.targetId)).toHaveLength(1);
    expect(s.count("release_considerations")).toBe(1);
    expect(s.count("release_inbox")).toBe(1);
    expect(s.fixture.stats.snatches).toBe(1);
    expect(movieRequestView(forMovieRequestView(s.repo), request.requestId).available).toBe(true);
    expect(s.searches()).toBe(0);
  } finally {
    await s.close();
  }
}, 15_000);

test("retrying an interrupted dispatch after successful promotion uses the source receipt instead of queueing another upgrade", async () => {
  const s = await setup();
  try {
    const request = s.request();
    const original = s.fixture.addOffer("replay-original", 1280);
    const initial = queueMovieAcquisition(
      forMovieAdmission(s.repo),
      request.targetId,
      "initial",
      undefined,
      [original],
    ).acquisition;
    let matches = 0;
    s.context.movieFeedMatcher = async ({ targets }) => {
      matches++;
      return targets.map((target) => ({
        targetId: target.targetId,
        releaseIndexes: [0],
        reason: "Causally stable fixture match",
      }));
    };
    s.db.exec(`CREATE TRIGGER interrupt_dispatch BEFORE UPDATE OF status ON operations
      WHEN NEW.kind='movie_feed_match' AND NEW.status='done'
      BEGIN SELECT RAISE(ABORT,'dispatch interrupted'); END`);
    const runtime = await s.start();
    await s.done(s.repo.jobs.acquisitionReceipt("movie:"+initial.id));
    const originalVersion = s.repo.movies.target(
      request.targetId,
    )!.active_version_id!;
    s.setRows([fromOffer(s.fixture.addOffer("replay-upgrade", 1920))]);
    s.repo.jobs.schedule({ type: "indexer_feed_sync", maxAttempts: 1 });
    await until(async () => {
      await runtime.reconcile();
      return s.repo.jobs.listJobsByType("movie_feed_match")[0]?.status === "failed";
    });
    const match = s.repo.jobs.listJobsByType("movie_feed_match")[0]!;
    const sourceRunId = s.repo.jobs.getJobExecution(match.id)!.run_id;
    const upgrade = s.repo.movies.acquisitions(request.targetId)[0]!;
    await until(async () => {
      await runtime.reconcile();
      return s.repo.jobs.getJobStatus(s.repo.jobs.acquisitionReceipt("movie:"+upgrade.id)) === "succeeded";
    });
    const promoted = s.repo.movies.target(request.targetId)!;
    expect(promoted.active_version_id).not.toBe(originalVersion);
    const [releaseId] = JSON.parse(match.payload_json!).releaseIds as number[];
    expect(
      s.repo.releaseInbox.consideredForDispatch(
        releaseId!,
        "movie",
        request.targetId,
        match.id,
      ),
    ).toEqual({ job_id: s.repo.jobs.acquisitionReceipt("movie:"+upgrade.id) });
    expect(s.repo.operations.get(sourceRunId)?.status).toBe("failed");
    s.db.exec("DROP TRIGGER interrupt_dispatch");
    s.repo.jobs.retry(match.id);
    await s.done(match.id);
    await s.wait(() =>
      s.repo.jobs.listExecutionJobs().every((job) => job.status === "succeeded"),
    );
    expect(s.repo.jobs.getJobExecution(match.id)!.run_id).toBe(sourceRunId);
    expect(matches).toBe(1); // Both consumers use the same identity, even after replay.
    expect(s.repo.jobs.listJobsByType("torrent_reuse_feed")).toHaveLength(1);
    expect(s.repo.crossSeed.receipts().some(r => r.command.releaseId === releaseId && r.origin === "rss")).toBe(true);
    expect(s.repo.movies.acquisitions(request.targetId)).toHaveLength(2);
    expect(s.count("release_considerations")).toBe(1);
    expect(s.count("movie_version_keys")).toBe(2);
    expect(s.fixture.stats.snatches).toBe(2);
    expect(s.repo.movies.target(request.targetId)).toMatchObject({
      active_version_id: promoted.active_version_id,
      revision: promoted.revision,
    });
    expect(s.searches()).toBe(0);
  } finally {
    await s.close();
  }
}, 15_000);

test("RSS routes an upgrade through SQLite without searches, keeps old content until publication, and deduplicates intake", async () => {
  const s = await setup();
  let release = () => {};
  try {
    const request = s.request();
    const original = s.fixture.addOffer("original", 1280);
    const first = queueMovieAcquisition(
      forMovieAdmission(s.repo),
      request.targetId,
      "initial",
      undefined,
      [original],
    ).acquisition;
    let paused = false;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    await s.start();
    await s.done(s.repo.jobs.acquisitionReceipt("movie:"+first.id));
    const verify = s.fixture.services.library.verify;
    s.fixture.services.library.verify = async (...args) => {
      paused = true;
      await gate;
      return verify(...args);
    };
    const oldId = s.repo.movies.target(request.targetId)!.active_version_id!;
    const oldFile = path.join(
      s.root,
      "objects",
      s.repo.movies.version(oldId)!.files[0]!.relativePath,
    );
    const bytes = await fs.readFile(oldFile);
    const better = s.fixture.addOffer("better", 1920);
    s.setRows([fromOffer(better)]);
    s.repo.jobs.schedule({ type: "indexer_feed_sync", maxAttempts: 1 });
    await s.wait(() => paused);
    expect(movieRequestView(forMovieRequestView(s.repo), request.requestId)).toMatchObject({
      available: true,
      upgrading: true,
    });
    expect(s.repo.movies.target(request.targetId)!.active_version_id).toBe(
      oldId,
    );
    expect(await fs.readFile(oldFile)).toEqual(bytes);
    expect(s.repo.movies.acquisitions(request.targetId)).toHaveLength(2);
    const upgrade = s.repo.movies.acquisitions(request.targetId)[0]!;
    expect(upgrade.reason).toBe("upgrade");
    const normalized = releaseOfferFromResult({
      ...fromOffer(better),
      provider: source.name,
    });
    expect(JSON.parse(upgrade.decision_json!).feedOffers[0].key).toBe(
      normalized.key,
    );
    expect(normalized.key).not.toBe(better.key);
    release();
    await s.done(s.repo.jobs.acquisitionReceipt("movie:"+upgrade.id));
    const selected = s.repo.movies.target(request.targetId)!.active_version_id!;
    expect(selected).not.toBe(oldId);
    expect(movieRequestView(forMovieRequestView(s.repo), request.requestId)).toMatchObject({
      available: true,
      upgrading: false,
    });
    expect(s.fixture.stats.snatches).toBe(2);
    expect(s.count("release_considerations")).toBe(1);
    await s.sync();
    expect(s.repo.movies.acquisitions(request.targetId)).toHaveLength(2);
    expect(s.fixture.stats.snatches).toBe(2);
    expect(s.fixture.stats.removals).toBe(0);
    expect(s.fixture.downloads.size).toBe(2);
    expect(await fs.readFile(oldFile)).toEqual(bytes);
    const maintenance = s.repo.jobs.schedule({
      type: "movie_reconcile",
      maxAttempts: 1,
    });
    await s.done(maintenance.id);
    expect(s.repo.movies.acquisitions(request.targetId)).toHaveLength(2);
    expect(s.searches()).toBe(0);
  } finally {
    release();
    await s.close();
  }
}, 15_000);

test("redelivery of a handled release does not wait for its own movie acquisition", async () => {
  const s = await setup();
  try {
    const request = s.request();
    s.setRows([fromOffer(s.fixture.addOffer("redelivery", 1280))]);
    await pollIndexers(s.context);
    const [job] = s.repo.jobs.listJobsByType("movie_feed_match");
    await feedTask(s.context, job!);
    expect(s.repo.movies.currentAcquisition(request.targetId)).toBeTruthy();
    s.context.movieFeedMatcher = async () => { throw new Error("Already considered movie reached matcher"); };
    await feedTask(s.context, job!);
    const later = s.repo.jobs.schedule({ type: "movie_feed_match", payload: JSON.parse(job!.payload_json!) });
    await feedTask(s.context, later);
    expect(s.repo.movies.acquisitions(request.targetId)).toHaveLength(1);
    expect(s.count("release_considerations")).toBe(1);
  } finally { await s.close(); }
});

test("a busy acquisition durably waits, then consumes its retained RSS candidate instead of losing it", async () => {
  const s = await setup();
  let release = () => {};
  try {
    const request = s.request();
    const original = s.fixture.addOffer("busy-original", 1280);
    const better = s.fixture.addOffer("busy-better", 1920);
    const acquisition = queueMovieAcquisition(
      forMovieAdmission(s.repo),
      request.targetId,
      "initial",
      undefined,
      [original],
    ).acquisition;
    let paused = false;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const inspect = s.fixture.services.client.inspect;
    s.fixture.services.client.inspect = async ref => {
      const seen = await inspect(ref);
      if (!paused && seen.complete) {
        paused = true;
        await gate;
      }
      return seen;
    };
    await s.start();
    await s.wait(() => paused);
    s.setRows([fromOffer(better)]);
    s.repo.jobs.schedule({ type: "indexer_feed_sync", maxAttempts: 1 });
    await s.wait(async () => {
      const match = s.repo.jobs.listJobsByType("movie_feed_match")[0];
      const link = match && s.repo.jobs.getJobExecution(match.id);
      return Boolean(link && s.repo.operations.get(link.run_id)?.status === "waiting");
    });
    const waiting = s.repo.jobs.getJobExecution(s.repo.jobs.listJobsByType("movie_feed_match")[0]!.id)!;
    const op = s.repo.operations.get(waiting.run_id)!;
    expect(op.due_ms - op.updated_ms).toBeCloseTo(60_000, -2);
    expect(s.count("release_considerations")).toBe(0);
    expect(s.repo.movies.acquisitions(request.targetId)).toHaveLength(1);
    release();
    await s.wait(() => s.repo.jobs.getJob(s.repo.jobs.acquisitionReceipt("movie:"+acquisition.id))?.status === "succeeded");
    s.repo.operations.wake(waiting.run_id);
    await s.wait(
      () =>
        s.repo.movies.acquisitions(request.targetId).length === 2 &&
        s.repo.jobs.listExecutionJobs().every((job) => job.status === "succeeded"),
    );
    expect(s.count("release_considerations")).toBe(1);
    expect(s.repo.movies.acquisitions(request.targetId)[0]!.reason).toBe(
      "upgrade",
    );
    expect(
      s.repo.movies.version(
        s.repo.movies.target(request.targetId)!.active_version_id!,
      )!.facts.width,
    ).toBe(1920);
    expect(s.fixture.stats.snatches).toBe(2);
    expect(s.searches()).toBe(0);
  } finally {
    release();
    await s.close();
  }
}, 15_000);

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
