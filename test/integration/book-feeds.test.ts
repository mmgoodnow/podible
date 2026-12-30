import { routeFeed } from "../../src/runtime/persistence/engine-feed";
import { registrationFor } from "../../src/runtime/lifecycle-readers";
import { pollIndexers, type FeedHost } from "../fixtures/feed-worker";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { initializeApplication } from "../../src/db";
import type { MediaType } from "../../src/app-types";
import { testStores } from "../fixtures/stores";
import {
  IndexerGateway,
  type SearchResult,
} from "../../src/media/indexer-gateway";
import { feedIdentity } from "../../src/media/release-inbox";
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
    repo.jobs.schedule({ type: "book_feed_match", payload: { releaseIds } });
  return {
    db,
    repo,
    ctx,
    book,
    ingest,
    job,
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
