import { routeFeed } from "../../src/runtime/persistence/engine-feed";
import { registrationFor } from "../../src/worker/lifecycle/readers";
import { pollIndexers, feedTask, type FeedHost } from "../fixtures/feed-worker";
import { Database } from "bun:sqlite";
import { expect, spyOn, test } from "bun:test";
import { Usage, type ModelProvider } from "@openai/agents-core";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import bencode from "bencode";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { initializeApplication } from "../../src/db";
import type { MediaType } from "../../src/app-types";
import { testStores } from "../fixtures/stores";
import { defaultSettings } from "@podible/application/settings";
import {
  IndexerGateway,
  type SearchResult,
} from "../../src/media/indexer-gateway";
import { feedIdentity } from "../../src/media/release-inbox";
import { inspectMetainfo } from "../../src/media/metainfo";
import {
  type DownloadLocation,
  type TorrentClient,
  TorrentNotFoundError,
} from "../../src/media/torrent-client";
import { processAcquireJob } from "../fixtures/acquisition-plans";
import { publishFirstPart } from "../fixtures/partial-book-feed";
import { testWorker } from "../fixtures/native-worker";
import { ProwlarrDiscovery } from "../../src/media/prowlarr";

const source = {
  name: "Book feed",
  baseUrl: "https://rss.invalid/1/api",
  apiKey: "private-key",
};
function release(
  guid: string,
  mediaType: MediaType = "audio",
): SearchResult<MediaType> {
  return {
    title: `Foundation Isaac Asimov ${guid}`,
    mediaType,
    provider: source.name,
    sizeBytes: 100,
    url: "https://rss.invalid/download/" + guid,
    guid,
    infoHash: null,
    seeders: 1,
    leechers: 0,
    raw: {},
  };
}
function setup() {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const ctx: FeedHost = {
    db: repo.db,
    getSettings: () => repo.settings.ensureSettings(),
    onLog() {},
    bookFeedMatcher: async ({ targets, releases }) =>
      targets.flatMap((target) => {
        const releaseIndexes = releases.flatMap((release, index) =>
          release.mediaType === target.media ? [index] : [],
        );
        return releaseIndexes.length
          ? [
              {
                bookId: target.bookId,
                media: target.media,
                releaseIndexes,
                reason: "Title and author are plausible",
              },
            ]
          : [];
      }),
  };
  const book = (title = "Foundation") =>
    repo.catalog.createBook({ title, author: "Isaac Asimov" });
  const ingest = (items: SearchResult<MediaType>[]) => {
    const feed = feedIdentity(source, items[0].mediaType);
    repo.releaseInbox.ensureFeed(
      feed,
      source.name,
      items[0].mediaType,
      new Date().toISOString(),
    );
    return repo.releaseInbox.ingest(feed, items, new Date().toISOString());
  };
  const job = (releaseIds: number[]) =>
    repo.jobs.createJob({ type: "book_feed_match", payload: { releaseIds } });
  const ready = (bookId: number, media: MediaType) => {
    const manifestation = repo.assets.addManifestation({
      bookId,
      kind: media,
      label: "Existing edition",
    });
    const asset = repo.assets.addAsset({
      bookId,
      manifestationId: manifestation.id,
      kind: "single",
      mime: media === "ebook" ? "application/pdf" : "audio/mp4",
      totalSize: 100,
      files: [
        {
          path: `/fixture/${bookId}-${media}`,
          size: 100,
          start: 0,
          end: 100,
          durationMs: 1000,
        },
      ],
    });
    return { manifestation, asset };
  };
  const finish = (id: number) =>
    db.query("UPDATE operations SET status='done' WHERE id=(SELECT run_id FROM job_executions WHERE job_id=?)").run(id);
  return {
    db,
    repo,
    ctx,
    book,
    ingest,
    job,
    ready,
    finish,
    close: () => db.close(),
  };
}

test("shared intake polls audio and ebook category feeds without title searches, preserving movie-only fixture injection", async () => {
  const f = setup();
  try {
    f.book();
    const calls: URL[] = [];
    f.ctx.indexerFeedMediaSources = async (media) =>
      media === "audio" || media === "ebook" ? [source] : [];
    f.ctx.indexerFeedGateway = new IndexerGateway(async (url) => {
      calls.push(url);
      expect(url.searchParams.has("q")).toBe(false);
      const category = url.searchParams.get("cat");
      return new Response(
        `<rss><channel><item><title>Foundation ${category}</title><guid>${category}</guid><enclosure url="https://rss.invalid/${category}" length="100"/></item></channel></rss>`,
      );
    });
    await pollIndexers(f.ctx);
    expect(calls.map((url) => url.searchParams.get("cat"))).toEqual([
      "3030",
      "7020",
    ]);
    expect(
      f.repo.releaseInbox
        .feeds()
        .map((feed) => feed.media_type)
        .sort(),
    ).toEqual(["audio", "ebook"]);
    expect(f.repo.jobs.listJobsByType("book_feed_match")).toHaveLength(2);
    expect(f.repo.jobs.listJobsByType("movie_feed_match")).toHaveLength(0);
    await pollIndexers(f.ctx);
    expect(f.repo.jobs.listJobsByType("book_feed_match")).toHaveLength(2);
    delete f.ctx.indexerFeedMediaSources;
    f.ctx.indexerFeedSources = async () => [];
    await pollIndexers(f.ctx);
    expect(calls).toHaveLength(2); // Shared gateway coalesces/reuses the unchanged pages.
  } finally {
    f.close();
  }
});

test("category-aware RSS discovery retains audiobook/ebook sources, not search-only or movie-only indexers", async () => {
  const f = setup();
  try {
    f.book();
    const discovery = new ProwlarrDiscovery(
      { url: "https://discovery.invalid", apiKey: "key" },
      async (input) => {
        if (String(input).endsWith("indexerstatus")) return new Response("[]");
        return Response.json([
          {
            id: 1,
            name: "Audio",
            enable: true,
            protocol: "torrent",
            supportsRss: true,
            capabilities: { categories: [{ id: 3030 }] },
          },
          {
            id: 2,
            name: "Ebook",
            enable: true,
            protocol: "torrent",
            supportsRss: true,
            capabilities: { categories: [{ id: 7020 }] },
          },
          {
            id: 3,
            name: "Movie",
            enable: true,
            protocol: "torrent",
            supportsRss: true,
            capabilities: { categories: [{ id: 2000 }] },
          },
          {
            id: 4,
            name: "Search only",
            enable: true,
            protocol: "torrent",
            supportsRss: false,
            capabilities: { categories: [{ id: 3030 }, { id: 7020 }] },
          },
        ]);
      },
    );
    const requested: [string, string | null][] = [];
    f.ctx.indexerFeedMediaSources = async (media) =>
      media === "audio" || media === "ebook" ? discovery.sources(media, "rss") : [];
    f.ctx.indexerFeedGateway = new IndexerGateway(async (url) => {
      requested.push([url.pathname, url.searchParams.get("cat")]);
      return new Response("<rss><channel/></rss>");
    });
    await pollIndexers(f.ctx);
    expect(requested).toEqual([
      ["/1/api", "3030"],
      ["/2/api", "7020"],
    ]);
  } finally {
    f.close();
  }
});

test("book RSS without a quality reviewer only dispatches missing media and preserves every existing edition/container", async () => {
  const f = setup();
  try {
    const a = f.book(),
      b = f.book("Other book");
    const existing = f.ready(a.id, "audio");
    f.ready(b.id, "ebook");
    const audio = f.ingest([release("audio")]),
      ebook = f.ingest([release("ebook", "ebook")]);
    await feedTask(f.ctx, f.job([...audio, ...ebook]));
    const jobs = f.repo.jobs.listJobsByType("acquire");
    expect(jobs).toHaveLength(2);
    expect(
      jobs
        .map((job) => ({
          bookId: job.book_id,
          media: JSON.parse(job.payload_json!).media,
        }))
        .sort((x, y) => x.bookId! - y.bookId!),
    ).toEqual([
      { bookId: a.id, media: ["ebook"] },
      { bookId: b.id, media: ["audio"] },
    ]);
    expect(f.repo.assets.getManifestation(existing.manifestation.id)?.label).toBe(
      "Existing edition",
    );
    expect(f.repo.assets.listAssetsByBook(a.id)).toEqual([{ ...existing.asset, manifestation_preferred_score: 0 }]);
    const missing = () => f.repo.catalog.listAllBooks().flatMap(book => [
      ...(book.audioStatus === "imported" ? [] : ["audio:" + book.id]),
      ...(book.ebookStatus === "imported" ? [] : ["ebook:" + book.id]),
    ]).sort();
    expect(missing()).toEqual(["audio:" + b.id, "ebook:" + a.id]);
    f.ready(a.id, "ebook");
    f.ready(b.id, "audio");
    expect(missing()).toEqual([]);
  } finally {
    f.close();
  }
});

test("a matcher cannot change the catalog scope that validates its answer", async () => {
  const f = setup();
  try {
    f.book();
    const job = f.job(f.ingest([release("mutated")]));
    f.ctx.bookFeedMatcher = async ({ targets }) => {
      const item = targets[0]!;
      item.bookId += 100;
      return [{ bookId: item.bookId, media: item.media, releaseIndexes: [0], reason: "Wrong work" }];
    };
    await expect(feedTask(f.ctx, job)).rejects.toThrow("unknown scope");
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(0);
  } finally { f.db.close(); }
});

test("dispatch and consideration receipts roll back together, and lost checkpoints cannot replay after state/preferences change", async () => {
  const f = setup();
  try {
    const book = f.book();
    const ids = f.ingest([release("one")]);
    const job = f.job(ids);
    f.db.exec(
      "CREATE TRIGGER reject_consideration BEFORE INSERT ON release_considerations BEGIN SELECT RAISE(ABORT,'receipt failure'); END",
    );
    await expect(feedTask(f.ctx, job)).rejects.toThrow("receipt failure");
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(0);
    f.db.exec("DROP TRIGGER reject_consideration");
    await feedTask(f.ctx, job);
    const acquire = f.repo.jobs.listJobsByType("acquire")[0];
    expect(JSON.parse(acquire.payload_json!)).toMatchObject({
      feedCandidateIds: ids,
      forceAgent: true,
    });
    f.finish(acquire.id);
    const settings = f.repo.settings.ensureSettings();
    settings.agents.editionPreference = "A changed preference";
    f.repo.settings.updateSettings(settings);
    await feedTask(f.ctx, job);
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(1);
    expect(
      f.db
        .query(
          "SELECT target_kind, source_job_id, decision_note FROM release_considerations",
        )
        .get(),
    ).toEqual({
      target_kind: "book:audio",
      source_job_id: job.id,
      decision_note: "Title and author are plausible",
    });
    f.ready(book.id, "audio");
    await feedTask(f.ctx, job);
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(1);
  } finally {
    f.close();
  }
});

test("modern book RSS dispatch atomically rolls back its command outbox with the acquisition and receipt", async () => {
  const f = setup();
  try {


    f.book();
    const ids = f.ingest([release("one")]);
    const matching = f.job(ids);
    const before = f.repo.jobs.pendingJobs().length;
    f.db.exec(
      "CREATE TRIGGER reject_book_receipt BEFORE INSERT ON release_considerations BEGIN SELECT RAISE(ABORT,'atomic receipt failure'); END",
    );
    await expect(feedTask(f.ctx, matching)).rejects.toThrow(
      "atomic receipt failure",
    );
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(0);
    expect(f.repo.jobs.pendingJobs()).toHaveLength(before);
    f.db.exec("DROP TRIGGER reject_book_receipt");
    await feedTask(f.ctx, matching);
    const acquire = f.repo.jobs.listJobsByType("acquire")[0];
    expect(
      f.repo
        .jobs.pendingJobs()
        .filter(
          (command) =>
            command.id === acquire.id,
        ),
    ).toHaveLength(1);
    expect(
      f.db
        .query("SELECT job_id, source_job_id FROM release_considerations")
        .get(),
    ).toEqual({ job_id: acquire.id, source_job_id: matching.id });
  } finally {
    f.close();
  }
});

test("same-revision receipts deduplicate a new matching job, while a new preference revision can reconsider missing media", async () => {
  const f = setup();
  try {
    f.book();
    const ids = f.ingest([release("one")]);
    const before = f.repo.settings.ensureSettings().agents.editionPreference;
    await feedTask(f.ctx, f.job(ids));
    f.finish(f.repo.jobs.listJobsByType("acquire")[0].id);
    await feedTask(f.ctx, f.job(ids));
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(1);
    const settings = f.repo.settings.ensureSettings();
    settings.agents.editionPreference = "Prefer dramatization";
    f.repo.settings.updateSettings(settings);
    expect(f.repo.settings.ensureSettings().agents.editionPreference).not.toBe(before);
    await feedTask(f.ctx, f.job(ids));
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(2);
  } finally {
    f.close();
  }
});

test("book demand changes during matching replace the stale route before dispatch", async () => {
  const f = setup();
  try {
    f.book();
    const matcher = f.ctx.bookFeedMatcher!;
    let calls = 0;
    f.ctx.bookFeedMatcher = async input => {
      if (++calls > 1) return [];
      const settings = f.repo.settings.ensureSettings();
      settings.agents.editionPreference = "Prefer dramatization";
      f.repo.settings.updateSettings(settings);
      return matcher(input);
    };
    await feedTask(f.ctx, f.job(f.ingest([release("one")])));
    expect(calls).toBe(2);
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(0);
    expect(f.db.query("SELECT * FROM release_considerations").all()).toEqual([]);
  } finally { f.close(); }
});

test("SQLite feed dispatch preserves a paid decision when a sibling commits before a busy retry", async () => {
  const f = setup();
  try {
    const book = f.book();
    const sibling = f.book("Foundation and Empire");
    const releaseIds = f.ingest([release("one")]);
    const busy = f.repo.jobs.createJob({ type: "acquire", bookId: book.id, payload: { bookId: book.id, media: ["audio"] } });
    f.db.query("UPDATE operations SET due_ms=? WHERE id=?").run(Date.now() + 60_000, f.repo.jobs.getJobExecution(busy.id)!.run_id);
    const feed = f.repo.jobs.createJob({ type: "book_feed_match", payload: { releaseIds, shareIdentity: 1 } });
    const id = f.repo.jobs.getJobExecution(feed.id)!.run_id;
    const matcher = f.ctx.bookFeedMatcher!;
    let calls = 0;
    const step = () => operationDispatcher({ ...f.ctx, db: f.db,
      bookFeedMatcher: async input => { calls++; return matcher(input); } })();
    expect(await step()).toBe(true);
    expect(f.repo.operations.get(id)).toMatchObject({ status: "waiting", failures: 0 });
    const dispatched = f.repo.jobs.listJobsByType("acquire").find(job => job.book_id === sibling.id);
    expect(dispatched).toBeDefined();
    f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now() + 60_000, f.repo.jobs.getJobExecution(dispatched!.id)!.run_id]);
    expect(f.repo.jobs.listJobsByType("torrent_reuse_feed")).toHaveLength(1);
    f.repo.jobs.markJobCancelled(busy.id);
    f.repo.operations.wake(id);
    expect(await step()).toBe(true);
    expect(f.repo.jobs.getJobStatus(feed.id)).toBe("succeeded");
    expect(calls).toBe(1);
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(3);
    expect(f.repo.jobs.listJobsByType("torrent_reuse_feed")).toHaveLength(1);
    expect(f.repo.jobs.listExecutionJobs().every(job => f.repo.jobs.getJobExecution(job.id) !== null)).toBe(true);
  } finally { f.close(); }
});

async function resumeBusyFeed(f: ReturnType<typeof setup>, ids: number[], busy: number, ready?: () => void) {
  const started = Date.now();
  f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [started + 120_000, f.repo.jobs.getJobExecution(busy)!.run_id]);
  const feed = f.job(ids);
  const id = f.repo.jobs.getJobExecution(feed.id)!.run_id;
  const tick = () => operationDispatcher({ ...f.ctx, db: f.db })();
  expect(await tick()).toBe(true);
  const waiting = f.repo.operations.get(id)!;
  expect(waiting).toMatchObject({ status: "waiting", failures: 0 });
  expect(waiting.due_ms).toBeGreaterThanOrEqual(started + 60_000);
  expect(waiting.due_ms).toBeLessThanOrEqual(Date.now() + 60_000);
  f.finish(busy);
  ready?.();
  f.repo.operations.wake(id);
  expect(await tick()).toBe(true);
  expect(f.repo.jobs.getJobStatus(feed.id)).toBe("succeeded");
}

test("busy book acquisition waits durably and then dispatches, rather than losing feed offers", async () => {
  const f = setup();
  try {
    const book = f.book(),
      ids = f.ingest([release("one")]);
    const busy = f.repo.jobs.createJob({
      type: "acquire",
      bookId: book.id,
      payload: { bookId: book.id, media: ["audio"] },
    });
    await resumeBusyFeed(f, ids, busy.id);
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(2);
  } finally {
    f.close();
  }
});

test("a queued ebook-only acquisition does not block RSS audio for the same book", async () => {
  const f = setup();
  try {
    const book = f.book(),
      ids = f.ingest([release("audio")]);
    const ebookOutage = f.repo.jobs.createJob({
      type: "acquire",
      bookId: book.id,
      payload: {
        bookId: book.id,
        media: ["ebook"],
        failureContext: "Ebook provider unavailable",
      },
    });
    await feedTask(f.ctx, f.job(ids));
    expect(f.repo.jobs.getJob(ebookOutage.id)?.status).toBe("queued");
    const acquisitions = f.repo.jobs.listJobsByType("acquire");
    expect(acquisitions).toHaveLength(2);
    expect(JSON.parse(acquisitions[0].payload_json!)).toMatchObject({
      media: ["audio"],
      feedCandidateIds: ids,
    });
  } finally {
    f.close();
  }
});

test("an acquisition with absent or empty media still blocks both formats", async () => {
  for (const media of [undefined, []]) {
    const f = setup();
    try {
      const book = f.book(),
        ids = f.ingest([release("audio")]);
      const busy = f.repo.jobs.createJob({
        type: "acquire",
        bookId: book.id,
        payload: { bookId: book.id, media },
      });
      await resumeBusyFeed(f, ids, busy.id);
      expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(2);
    } finally {
      f.close();
    }
  }
});

test("an in-flight import waits, then a newly-ready book is skipped without another acquisition", async () => {
  const f = setup();
  try {
    const book = f.book(),
      ids = f.ingest([release("one")]);
    const released = f.repo.bookReleases.create({
      bookId: book.id,
      provider: "Old",
      title: "Old edition",
      mediaType: "audio",
      infoHash: "a".repeat(40),
      url: "https://old.invalid/torrent",
    });
    const busy = f.repo.jobs.createJob({
      type: "import",
      bookId: book.id,
      releaseId: released.id,
    });
    await resumeBusyFeed(f, ids, busy.id, () => f.ready(book.id, "audio"));
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(0);
  } finally {
    f.close();
  }
});

test("busy book feed matching survives a SQLite restart and consumes retained offers after cancellation", async () => {
  // Operation stores retain the clock supplied at startup.
  const now = Date.now.bind(Date);
  let offset = 0;
  using clock = spyOn(Date, "now").mockImplementation(() => now() + offset);
  const f = setup();
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "book-rss-restart-"));
  let runtime:
    | Awaited<ReturnType<typeof testWorker>>
    | undefined;
  const until = async (check: () => boolean | Promise<boolean>) => {
    const deadline = performance.now() + 6000;
    while (!(await check())) {
      if (performance.now() > deadline)
        throw new Error("Book RSS restart timed out");
      await Bun.sleep(15);
    }
  };
  const start = () =>
    testWorker(f.ctx);
  try {
    const book = f.book(),
      ids = f.ingest([release("one")]);
    const busy = f.repo.jobs.createJob({
      type: "acquire",
      bookId: book.id, nextRunAt: new Date(Date.now()+3600000).toISOString(),
      payload: { bookId: book.id, media: ["audio"] },
    });
    runtime = await start();
    const job = f.job(ids);
    await runtime.reconcile();
    await until(async () => {
      const execution = f.repo.jobs.getJobExecution(job.id);
      return Boolean(
        execution &&
          f.repo.operations.get(execution.run_id)?.status === "waiting",
      );
    });
    expect(f.repo.jobs.listJobsByType("acquire")).toHaveLength(1);
    await runtime.stop();
    runtime = await start();
    f.repo.jobs.markJobCancelled(busy.id, "Original acquisition was cancelled");
    await runtime.reconcile();
    await until(() => f.repo.jobs.getJob(busy.id)?.status === "cancelled");
    offset = 61_000;
    await until(() => f.repo.jobs.getJob(job.id)?.status === "succeeded");
    const acquisitions = f.repo.jobs.listJobsByType("acquire");
    expect(acquisitions).toHaveLength(2);
    expect(JSON.parse(acquisitions[0].payload_json!).feedCandidateIds).toEqual(
      ids,
    );
    expect(
      f.db.query("SELECT COUNT(*) AS n FROM release_considerations").get(),
    ).toEqual({ n: 1 });
  } finally {
    await runtime?.stop();
    f.close();
    await fs.rm(root, { recursive: true, force: true });
  }
}, 15_000);

test("book routing rejects invented targets, category crossover and missing evidence before creating work", () => {
  for (const fault of ["invented target", "wrong category", "unknown release", "missing evidence", "valid"]) {
    const f = setup();
    try {
      const book = f.book();
      const ids = f.ingest([release(fault === "missing evidence" ? "Part 1.5 M4B" : "M4B")]);
      const job = f.job(ids);
      const registration = registrationFor("audiobook");
      let reads = 0;
      // Corrupt just the reader's references, retaining the real catalog,
      // request, listing batch, decision and reservation transaction.
      const read: typeof registration.reader.readListings = input => {
        reads++;
        const reading = registration.reader.readListings(input);
        const row = reading.results[0];
        if (fault === "missing evidence") {
          expect(row.unresolved.some(issue => issue.reason === "missing-evidence")).toBe(true);
          return reading;
        }
        expect(row.prospects).toHaveLength(1);
        const item = fault === "invented target" ? "audio:" + (book.id + 5) :
          fault === "wrong category" ? "ebook:" + book.id : "audio:" + book.id;
        return { ...reading, results: [{ ...row, listing: fault === "unknown release" ? "unknown" : row.listing,
          prospects: [{ ...row.prospects[0]!, item }] }] };
      };
      const route = f.db.transaction(() => routeFeed(f.db, f.repo.jobs,
        () => ({ ...registration, reader: { ...registration.reader, readListings: read } }), job.id, ids));
      if (fault === "unknown release") expect(route).toThrow("Receipt does not match reserved action read-listings");
      else route();
      expect(reads).toBe(1);
      expect(f.db.query("SELECT item_id FROM lifecycle_acquisition_items").values())
        .toEqual(fault === "valid" ? [["audio:" + book.id]] : []);
      expect(f.db.query("SELECT id FROM lifecycle_acquisitions").all()).toHaveLength(fault === "valid" ? 1 : 0);
    } finally {
      f.close();
    }
  }
});

function model(reply: (prompt:string) => unknown): ModelProvider {
  return {
    getModel: () => ({
      getResponse: async request => ({
        usage: new Usage(),
        output: [
          {
            type: "message",
            role: "assistant",
            status: "completed",
            content: [{ type: "output_text", text: JSON.stringify(reply(JSON.stringify(request.input))) }],
          },
        ],
      }),
      getStreamedResponse: async function* () {
        throw new Error("unused");
      },
    }),
  };
}

test("later RSS parts reuse earlier incomplete candidates and preserve agent part order in one manifestation", async () => {
  const f = setup();
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "book-rss-parts-")),
  );
  const torrents = [1, 2].map(
    (part) =>
      new Uint8Array(
        bencode.encode({
          info: {
            name: `Foundation-Part-${part}.m4b`,
            length: 100,
            "piece length": 16384,
            pieces: new Uint8Array(20),
          },
        }),
      ),
  );
  const locations = new Map<string, DownloadLocation>();
  const added: string[] = [];
  const server = Bun.serve({
    port: 0,
    fetch(request) {
      const part = Number(new URL(request.url).pathname.slice(1));
      return torrents[part - 1]
        ? new Response(torrents[part - 1])
        : new Response("Unexpected search", { status: 500 });
    },
  });
  const client: TorrentClient = {
    id: "rss-parts-fixture",
    capabilities: {
      pausedAdd: true,
      recheck: true,
      derivedLayouts: false,
      metainfoVersions: [1],
    },
    ensureAdded: async ({ metainfo, location }) => {
      const hash = inspectMetainfo(metainfo).infoHash;
      added.push(hash);
      locations.set(hash, location);
      return { clientId: client.id, nativeId: hash };
    },
    inspect: async (ref) => ({
      ref,
      location: locations.get(ref.nativeId)!,
      state: "downloading",
      complete: false,
      bytesDone: 50,
      sizeBytes: 100,
      downloadBytesPerSecond: 0,
      message: null,
      observedAt: new Date().toISOString(),
    }),
    files: async () => [],
    resume: async () => {},
    quiesce: async () => {},
    recheck: async () => {},
    removeRecord: async () => {
      throw new Error("Must preserve existing torrents");
    },
  };
  try {
    const book = f.book();
    f.repo.settings.updateSettings(
      defaultSettings({
        libraryRoot: root,
        agents: { ...defaultSettings().agents, apiKey: "test-key" },
        torznab: [],
      }),
    );
    const offer = (part: number) => ({
      ...release(`Part ${part}`),
      title: `Foundation Isaac Asimov Part ${part} [M4B]`,
      seeders: part,
      url: server.url.origin + "/" + part,
      infoHash: inspectMetainfo(torrents[part - 1]).infoHash,
    });
    const firstIds = f.ingest([offer(1)]);
    f.ctx.bookTorrentClient = client;
    let selections = 0;
    f.ctx.modelProvider = model(() =>
      ++selections === 1
        ? {
            selections: [],
            confidence: 0.95,
            reason: "Part 1 alone is incomplete; wait for the second release",
          }
        : {
            selections: [
              {
                manifestation: {
                  label: "Two-part narration",
                  editionNote: "Ordered complete edition",
                },
                parts: [1, 0],
              },
            ],
            confidence: 0.95,
            reason:
              "The two releases jointly contain the full requested book, ordered part 1 then part 2",
          },
    );
    await feedTask(f.ctx, f.job(firstIds));
    const incomplete = f.repo.jobs.listJobsByType("acquire")[0];
    await processAcquireJob(f.ctx, incomplete);
    expect(f.repo.jobs.getJobStatus(incomplete.id)).toBe("succeeded");
    expect(added).toHaveLength(0);
    expect(f.repo.releaseInbox.releaseFeedPage({ pickedOnly: true, limit: 10 }).items).toEqual([]);
    const secondIds = f.ingest([offer(2)]);
    await feedTask(f.ctx, f.job(secondIds));
    const acquisition = f.repo.jobs.listJobsByType("acquire")[0];
    expect(
      JSON.parse(acquisition.payload_json!).feedCandidateIds.sort(),
    ).toEqual([...firstIds, ...secondIds].sort());
    await processAcquireJob(f.ctx, acquisition);
    expect(selections).toBe(2);
    expect(added).toEqual(
      torrents.map((torrent) => inspectMetainfo(torrent).infoHash),
    );
    const picks = f.repo.releaseInbox.releaseFeedPage({ pickedOnly: true, limit: 10 }).items;
    expect(picks.map(item => item.id)).toEqual([secondIds[0], firstIds[0]]);
    expect(picks.every(item => item.actions.some(action =>
      action.status === "picked" && action.purpose === "initial" && action.href === `/book/${book.id}`))).toBe(true);
    const manifestations = f.repo.assets.listManifestationsByBook(book.id);
    expect(manifestations).toHaveLength(1);
    expect(manifestations[0].label).toBe("Two-part narration");
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    expect(f.repo.operations.get(f.repo.jobs.getJobExecution(acquisition.id)!.run_id))
      .toMatchObject({status:"waiting",stage:"observe-transfer"});
    const downloads = added.map(hash =>
      f.repo.jobs.acquisitionParts.source(acquisition,f.repo.bookReleases.byInfoHash(hash)!.id)!);
    expect(downloads.map((payload) => payload.manifestationId)).toEqual([
      manifestations[0].id,
      manifestations[0].id,
    ]);
    expect(downloads.map((payload) => payload.sequenceInManifestation)).toEqual(
      [0, 1],
    );
    expect(
      f.db
        .query(
          "SELECT release_id, job_id FROM release_considerations ORDER BY release_id",
        )
        .all(),
    ).toEqual([
      { release_id: firstIds[0], job_id: incomplete.id },
      { release_id: secondIds[0], job_id: acquisition.id },
    ]);
    expect(
      f.repo.releaseInbox.consideredEntries("book:audio", book.id),
    ).toHaveLength(2);
    expect(
      f.repo.releaseInbox.consideredEntries("book:ebook", book.id),
    ).toHaveLength(0);
    expect(
      f.repo.releaseInbox.consideredEntries("book:audio", book.id + 1),
    ).toHaveLength(0);
  } finally {
    await server.stop(true);
    f.close();
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("multipart RSS replay completes remaining parts after its first part has already imported", async () => {
  const f = setup();
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "book-rss-part-replay-")),
  );
  const audio = Bun.spawnSync(["ffmpeg","-loglevel","error","-f","lavfi","-i","sine=duration=0.3",
    "-c:a","aac","-movflags","frag_keyframe+empty_moov","-f","mp4","pipe:1"]);
  expect(audio.exitCode).toBe(0);
  const bytes = audio.stdout;
  const torrents = [1, 2].map(
    (part) =>
      new Uint8Array(
        bencode.encode({
          info: {
            name: `Foundation-Part-${part}.m4b`,
            length: bytes.length,
            "piece length": 16384,
            pieces: new Uint8Array(20),
          },
        }),
      ),
  );
  const hashes = torrents.map((torrent) => inspectMetainfo(torrent).infoHash);
  const locations = new Map<string, DownloadLocation>();
  const attempts: string[] = [];
  const file = (hash:string) => path.join(root,".podible","downloads",locations.get(hash)!.relativePath,
    `Foundation-Part-${hashes.indexOf(hash)+1}.m4b`);
  let failSecond = true,
    selections = 0;
  const server = Bun.serve({
    port: 0,
    fetch(request) {
      const part = Number(new URL(request.url).pathname.slice(1));
      return torrents[part - 1]
        ? new Response(torrents[part - 1])
        : new Response("Unexpected search", { status: 500 });
    },
  });
  const client: TorrentClient = {
    id: "rss-replay-fixture",
    capabilities: {
      pausedAdd: true,
      recheck: true,
      derivedLayouts: false,
      metainfoVersions: [1],
    },
    ensureAdded: async ({ metainfo, location }) => {
      const hash = inspectMetainfo(metainfo).infoHash;
      attempts.push(hash);
      if (hash === hashes[1] && failSecond)
        throw new Error("Second-part transport interrupted");
      locations.set(hash, location);
      await fs.mkdir(path.dirname(file(hash)),{recursive:true});
      await fs.writeFile(file(hash),bytes);
      return { clientId: client.id, nativeId: hash };
    },
    inspect: async (ref) => {
      const location = locations.get(ref.nativeId);
      if (!location) throw new TorrentNotFoundError();
      return {
      ref, location,
      state: "seeding",
      complete: true,
      bytesDone: bytes.length,
      sizeBytes: bytes.length,
      downloadBytesPerSecond: 0,
      message: null,
      observedAt: new Date().toISOString(),
      };
    },
    files: async ref => [{index:0,path:file(ref.nativeId)}],
    resume: async () => {},
    quiesce: async () => {},
    recheck: async () => {},
    removeRecord: async () => {
      throw new Error("Must not remove an existing torrent");
    },
  };
  try {
    const book = f.book();
    f.repo.settings.updateSettings(
      defaultSettings({
        libraryRoot: root,
        agents: { ...defaultSettings().agents, apiKey: "test-key" },
        torznab: [],
      }),
    );
    const failed = f.repo.bookReleases.create({
      bookId: book.id,
      provider: source.name,
      providerGuid: "Part 1",
      title: "Previously failed content at a reused download URL",
      mediaType: "audio",
      infoHash: "a".repeat(40),
      url: server.url.origin + "/1",
    });
    f.repo.bookReleases.setStatus(
      failed.id,
      "failed",
      "Wrong earlier torrent contents",
    );
    const ids = f.ingest(
      [1, 2].map((part) => ({
        ...release(`Part ${part}`),
        title: `Foundation Isaac Asimov Part ${part} [M4B]`,
        url: server.url.origin + "/" + part,
        sizeBytes:bytes.length,
        infoHash: hashes[part - 1],
      })),
    );
    f.ctx.bookTorrentClient = client;
    f.ctx.modelProvider = model(prompt => {
      if (prompt.includes("Files [index, path, size]"))
        return {selectedIndices:[0],confidence:1,reason:"Sole audio file for the second part"};
      selections++;
      return {
        selections: [
          {
            manifestation: { label: "Complete edition", editionNote: null },
            parts: [0, 1],
          },
        ],
        confidence: 0.95,
        reason: "Both ordered parts form the complete book",
      };
    });
    const feed = f.job(ids);
    await feedTask(f.ctx, feed);
    expect(f.repo.jobs.getJobStatus(feed.id)).toBe("succeeded");
    const acquire = f.repo.jobs.listJobsByType("acquire")[0];
    const id = f.repo.jobs.getJobExecution(acquire.id)!.run_id;
    const run = () => processAcquireJob(f.ctx, acquire);
    await expect(run()).rejects.toThrow(
      "Second-part transport interrupted",
    );
    const firstRelease = f.repo.bookReleases.byInfoHash(hashes[0])!;
    const firstPayload = f.repo.jobs.acquisitionParts.source(acquire,firstRelease.id)!;
    if (firstPayload.manifestationId == null) throw new Error("Expected a multipart selection");
    const edition = firstPayload.manifestationId;
    await publishFirstPart(f.repo, client, acquire, firstRelease);
    const firstAsset = f.repo.assets.findAssetByProducer(acquire.id,firstPayload.part)!;
    expect(firstAsset).toMatchObject({manifestation_id:edition,sequence_in_manifestation:0});
    expect(f.repo.bookReleases.get(firstRelease.id)?.status).toBe("imported");
    expect(f.repo.catalog.getBook(book.id)?.audioStatus).toBe("wanted");
    expect(f.repo.assets.editions(book.id).options).toHaveLength(0);
    failSecond = false;
    f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
    await run();
    expect(f.repo.jobs.getJobStatus(acquire.id)).toBe("succeeded");
    expect(attempts).toEqual([hashes[0], hashes[1], hashes[1]]);
    expect(selections).toBe(1);
    expect(f.repo.assets.listManifestationsByBook(book.id)).toHaveLength(1);
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    expect(f.repo.assets.editions(book.id).audio?.manifestation.id).toBe(edition);
    const assets = f.repo.assets.listAssetsByManifestation(edition);
    expect(assets[0]?.id).toBe(firstAsset.id);
    expect(assets.map(asset=>[asset.sequence_in_manifestation,asset.source_release_id,f.repo.assets.producerForAsset(asset.id)]))
      .toEqual(hashes.map((hash,i)=>[i,f.repo.bookReleases.byInfoHash(hash)!.id,acquire.id]));
    expect(f.repo.catalog.getBook(book.id)?.audioStatus).toBe("imported");
    expect(
      f.repo
        .bookReleases.forBook(book.id)
        .map((release) => release.info_hash)
        .sort(),
    ).toEqual([...hashes, failed.info_hash].sort());
    expect(f.repo.bookReleases.get(failed.id)?.status).toBe("failed");
    expect(f.repo.bookReleases.byInfoHash(hashes[0])?.url).toBe(failed.url);
    expect(f.repo.bookReleases.byInfoHash(hashes[0])?.provider_guid).toBe(
      failed.provider_guid,
    );
  } finally {
    await server.stop(true);
    f.close();
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("feed evidence rejects unrelated releases without a per-title search, and a ready book skips stale inbox work", async () => {
  const f = setup();
  try {
    const book = f.book(),
      ids = f.ingest([release("wrong")]);
    const settings = defaultSettings({
      agents: { ...defaultSettings().agents, apiKey: "test-key" },
      torznab: [],
    });
    f.repo.settings.updateSettings(settings);
    f.ctx.modelProvider = model(() => ({
      selections: [],
      confidence: 0.9,
      reason: "This is another book, not Foundation",
    }));
    await feedTask(f.ctx, f.job(ids));
    const acquire = f.repo.jobs.listJobsByType("acquire")[0];
    await processAcquireJob(f.ctx, acquire,"before-completion");
    expect(f.repo.bookReleases.forBook(book.id)).toHaveLength(0);
    expect(f.repo.assets.listManifestationsByBook(book.id)).toHaveLength(0);
    f.ready(book.id, "audio");
    f.ctx.modelProvider = model(() => {
      throw new Error("Ready media must not invoke model");
    });
    await processAcquireJob(f.ctx, acquire);
    expect(f.repo.assets.listManifestationsByBook(book.id)).toHaveLength(1);
  } finally {
    f.close();
  }
});

test("feed acquisition refuses missing, wrong-media and client-shaped candidate references", async () => {
  const f = setup();
  try {
    const book = f.book(),
      ids = f.ingest([release("one", "ebook")]);
    for (const payload of [
      { bookId: book.id, media: ["audio"], feedCandidateIds: ids },
      { bookId: book.id, media: ["audio"], feedCandidateIds: [9999] },
      {
        bookId: book.id,
        media: ["audio"],
        feedCandidateIds: ["https://arbitrary.invalid/torrent"],
      },
      { bookId: book.id, media: ["audio", "ebook"], feedCandidateIds: ids },
    ])
      await expect(
        processAcquireJob(
          f.ctx,
          f.repo.jobs.createJob({ type: "acquire", bookId: book.id, payload }),
        ),
      ).rejects.toThrow();
    expect(f.repo.bookReleases.forBook(book.id)).toHaveLength(0);
  } finally {
    f.close();
  }
});

test("RSS ebook proceeds through selection, private-client snatch and import with fresh inbox URL and zero searches", async () => {
  const f = setup();
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "book-rss-import-")),
  );
  const bytes = Buffer.from("%PDF-1.4\nsynthetic ebook fixture\n%%EOF");
  const metainfo = new Uint8Array(
    bencode.encode({
      info: {
        name: "Foundation.pdf",
        length: bytes.length,
        "piece length": 16384,
        pieces: new Uint8Array(20),
      },
    }),
  );
  const hash = inspectMetainfo(metainfo).infoHash;
  let searches = 0,
    expiredFetches = 0,
    freshFetches = 0;
  const server = Bun.serve({
    port: 0,
    fetch(request) {
      const pathname = new URL(request.url).pathname;
      if (pathname === "/fresh") {
        freshFetches++;
        return new Response(metainfo);
      }
      if (pathname === "/expired") {
        expiredFetches++;
        return new Response("Expired", { status: 403 });
      }
      searches++;
      return new Response("RSS must not search", { status: 500 });
    },
  });
  const downloads = new Map<string, DownloadLocation>();
  const added: string[] = [];
  const client: TorrentClient = {
    id: "rss-private-fixture",
    capabilities: {
      pausedAdd: true,
      recheck: true,
      derivedLayouts: false,
      metainfoVersions: [1],
    },
    ensureAdded: async ({ metainfo: torrent, location }) => {
      const metadata = inspectMetainfo(torrent);
      added.push(metadata.infoHash);
      downloads.set(metadata.infoHash, location);
      const directory = path.join(
        root,
        ".podible",
        "downloads",
        location.relativePath,
      );
      await fs.mkdir(directory, { recursive: true });
      await fs.writeFile(path.join(directory, "Foundation.pdf"), bytes);
      return { clientId: client.id, nativeId: metadata.infoHash };
    },
    inspect: async (ref) => ({
      ref,
      location: downloads.get(ref.nativeId)!,
      state: "seeding",
      complete: true,
      sizeBytes: bytes.length,
      bytesDone: bytes.length,
      downloadBytesPerSecond: 0,
      message: null,
      observedAt: new Date().toISOString(),
    }),
    files: async (ref) => [
      {
        index: 0,
        path: path.join(
          root,
          ".podible",
          "downloads",
          ref.nativeId,
          "Foundation.pdf",
        ),
      },
    ],
    resume: async () => {},
    quiesce: async () => {},
    recheck: async () => {},
    removeRecord: async () => {
      throw new Error("Existing torrents must never be removed");
    },
  };
  try {
    const book = f.book();
    const settings = defaultSettings({
      libraryRoot: root,
      agents: { ...defaultSettings().agents, apiKey: "test-key" },
      torznab: [
        { name: "Must not search", baseUrl: server.url.origin, apiKey: "test" },
      ],
    });
    f.repo.settings.updateSettings(settings);
    const offer = {
      ...release("one", "ebook"),
      title: "Foundation Isaac Asimov [PDF]",
      url: server.url.origin + "/expired",
      infoHash: hash,
    };
    const ids = f.ingest([offer]);
    f.ctx.bookTorrentClient = client;
    let selected = false;
    f.ctx.modelProvider = model(() => {
      if (!selected) {
        selected = true;
        // URL rotation during selection must be observed before the snatch.
        expect(
          f.ingest([{ ...offer, url: server.url.origin + "/fresh" }]),
        ).toEqual([]);
        return {
          selections: [
            {
              manifestation: { label: "PDF edition", editionNote: "Full text" },
              parts: [0],
            },
          ],
          confidence: 0.95,
          reason: "Correct title and author, PDF content",
        };
      }
      return {
        selectedIndices: [0],
        confidence: 0.95,
        reason: "The sole PDF is the requested book",
      };
    });
    await feedTask(f.ctx, f.job(ids));
    const acquire = f.repo.jobs.listJobsByType("acquire")[0];
    await processAcquireJob(f.ctx, acquire,"before-completion");
    expect(f.repo.jobs.listJobsByType("download")).toEqual([]);
    expect(f.repo.jobs.listJobsByType("import")).toEqual([]);
    expect(f.repo.catalog.getBook(book.id)?.ebookStatus).toBe("imported");
    const asset = f.repo.assets.listAssetsByBook(book.id)[0];
    expect(f.repo.assets.producerForAsset(asset.id)).toBe(acquire.id);
    expect(await fs.readFile(f.repo.assets.getAssetFiles(asset.id)[0].path)).toEqual(
      bytes,
    );
    expect(
      f.repo.assets.listManifestationsByBook(book.id)[0].selection_note,
    ).toContain("Title and author are plausible");
    expect(
      f.repo.assets.listManifestationsByBook(book.id)[0].selection_note,
    ).toContain("Correct title and author");
    expect(added).toEqual([hash]);
    expect({ searches, expiredFetches, freshFetches }).toEqual({
      searches: 0,
      expiredFetches: 0,
      freshFetches: 1,
    });
    await processAcquireJob(f.ctx, acquire);
    expect(f.repo.jobs.getJobStatus(acquire.id)).toBe("succeeded");
    expect(f.repo.assets.listAssetsByBook(book.id).map(row=>row.id)).toEqual([asset.id]);
    expect(added).toHaveLength(1);
  } finally {
    await server.stop(true);
    f.close();
    await fs.rm(root, { recursive: true, force: true });
  }
});
