import { expect, spyOn } from "bun:test";
import { NoopTrace, withTrace } from "@openai/agents-core";
import type { LibraryFormat } from "@podible/application/formats";
import { join } from "node:path";
import { SESSION_COOKIE_NAME } from "../../src/auth";
import { createPodibleFetchHandler } from "../../src/http";
import * as openLibrary from "../../src/library/openlibrary";
import { linkFamilies, orderedRegistration, productionFamilies } from "../../src/media/formats";
import { indexerGateway } from "../../src/media/indexer-gateway";
import { releaseOfferFromResult, type ReleaseOffer } from "../../src/media/release-offer";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { bindWorkerFamilies } from "../../src/runtime/family-host";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { album, albumIntegrations, offer, tracks, recentPage } from "../fixtures/album";
import { orderedAlbumPolicy } from "../fixtures/album-family";
import { model } from "../fixtures/model";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixtureServices } from "../fixtures/tv-services";
import { bookTorrentMetainfo, FakeBookTorrentClient, silentMp3 } from "../mocks/book-torrent";
import { novel, pdf } from "./application-mixed-host";

type Host = Awaited<ReturnType<typeof fixture>>;
const tracker = { name: "Fixture", baseUrl: "https://tracker.invalid/api" };

function videoRelease(mediaType: "movie" | "tv", offer: ReleaseOffer) {
  const { key: guid, title, provider, url, infoHash, sizeBytes, seeders, attributes: raw } = offer;
  return { mediaType, guid, title, provider, url, infoHash, sizeBytes, seeders, raw, leechers: 0 };
}

function prepare(f: Host, feedOnly: boolean) {
  const { settings, root, repo } = f;
  settings.torznab = [tracker];
  settings.libraryRoot = join(root, "books");
  Object.assign(settings.tv, { managedRoot: join(root, "tv"), plexSectionId: "9", plexViewPath: "/fixture/tv" });
  settings.movies.tmdbAccessToken = "fixture";
  if (feedOnly) settings.agents.apiKey = "fixture";
  repo.settings.updateSettings(settings);

  const reviewer = model(({ outputType }) => {
    const schema = JSON.stringify(outputType);
    if (schema.includes("primaryQuery")) return { primaryQuery: "Low Tide Reed", alternateQuery: null };
    if (schema.includes("selections")) return { selections: [{ parts: [0] }], confidence: 1, reason: "Complete edition" };
    if (schema.includes("selectedIndices")) return { selectedIndices: [0], confidence: 1, reason: "Complete volume" };
    throw Error("Unexpected book review");
  });
  const contents: Record<string, Record<string, Buffer>> = {};
  function edition(mediaType: "audio" | "ebook", extension: string, bytes: Buffer) {
    const name = "Tide." + extension;
    const torrentBytes = bookTorrentMetainfo(name, bytes);
    const infoHash = infoHashFromTorrentBytes(torrentBytes);
    const source = { provider: tracker.name, providerGuid: mediaType, url: tracker.baseUrl + "/" + name, infoHash };
    repo.registrationCache.put({ ...source, torrentBytes, key: torrentCacheKeyFor(source) });
    contents[infoHash] = { [name]: bytes };
    return { ...source, mediaType, guid: mediaType, title: "Low Tide Reed English " + extension.toUpperCase(),
      sizeBytes: bytes.length, seeders: 4, leechers: 0, raw: {} };
  }
  const releases = [edition("audio", "mp3", silentMp3()), edition("ebook", "pdf", pdf)];
  const books = new FakeBookTorrentClient(settings.libraryRoot, { contents, completeAfterPolls: 1 });
  const movie = createFixtureMovieServices(settings.movies.managedRoot);
  const film = movie.addOffer("feature", 1920);
  const tv = fixtureServices(settings.tv.managedRoot);
  const episode = feedOnly ? tv.addPack("premiere", ["tvdb:7001"]) : tv.addRelease("premiere", ["tvdb:7001"]);
  const premiere = videoRelease("tv", episode);
  const listings = [...releases, videoRelease("movie", film), premiere];
  if (feedOnly) {
    // The TV fixture inspects by offer key. Give the pack its server-derived
    // feed identity, then keep the payloads but remove all search results.
    episode.key = releaseOfferFromResult(premiere).key;
    movie.clearOffers();
    tv.clearOffers();
  }
  const disc = albumIntegrations(root, () => true, orderedAlbumPolicy);
  const [book, ...video] = productionFamilies;
  const families = linkFamilies([book, orderedRegistration(disc.policy), ...video], disc.clients);
  const token = rpcToken(repo, f.user.id);
  const polled: string[] = [];
  const server = () => createPodibleFetchHandler(f.db, Date.now(), null, {
    families, movieServices: movie.services, rpcProviders: { tv: fixtureTvCatalog() },
  });
  function browser() {
    const handler = server();
    return async (method: string, params: object) => {
      const url = new URL("/api/trpc/" + method, "https://podible.invalid");
      url.searchParams.set("input", JSON.stringify(params));
      const response = await handler(new Request(url.href, { headers: { cookie: SESSION_COOKIE_NAME + "=" + token } }));
      return { status: response.status, body: await response.json() };
    };
  }
  function serve() {
    const handler = server();
    return async function rpc<T = unknown>(method: string, params: object = {}) {
      const response = await handler(new Request("https://podible.invalid/rpc", {
        method: "POST", headers: { authorization: "Bearer " + token, "content-type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
      }));
      const body = await response.json() as { result: T; error?: { code: number; message: string } };
      if (body.error) {
        expect(body).not.toHaveProperty("result");
        throw Error(method + ": " + JSON.stringify(body.error));
      }
      expect(response.status).toBe(200);
      return body.result;
    };
  }
  function worker(match = feedOnly) {
    return operationDispatcher({
      ...f.context, ...bindWorkerFamilies(families), bookTorrentClient: books,
      ...(feedOnly && { modelProvider: reviewer.provider }),
      movieServices: movie.services, tvServices: tv.services, downloadNetworkAvailable: async () => true,
      bookFeedMatcher: async ({ targets }) => !match ? [] : targets.map(({ bookId, media }) =>
        ({ bookId, media, releaseIndexes: [0], reason: "Same book" })),
      movieFeedMatcher: async ({ targets }) => !match ? [] : targets.map(({ targetId }) =>
        ({ targetId, releaseIndexes: [0], reason: "Same film" })),
      tvFeedMatcher: async ({ targets }) => !match ? [] : targets.map(({ targetId }) =>
        ({ targetId, releaseIndexes: [0], reason: "Same show" })),
      indexerFeedGateway: {
        async page(source, mediaType, offset = 0) {
          polled.push(mediaType);
          if (feedOnly) {
            const listing = listings.find(row => row.mediaType === mediaType)!;
            return { offset, total: 1, count: 1, results: [{ ...listing, mediaType }] };
          }
          const title = "New " + mediaType;
          return { offset, total: 1, count: 1, results: [{
            title, mediaType, guid: title, provider: source.name, url: tracker.baseUrl + "/" + mediaType,
            leechers: 0, seeders: 1, sizeBytes: 4096, infoHash: null, raw: {},
          }] };
        },
      },
    });
  }
  function retained(mediaType: LibraryFormat) {
    const now = new Date().toISOString();
    const feed = "mirror-" + mediaType;
    f.repo.releaseInbox.ensureFeed(feed, tracker.name, mediaType, now);
    const releaseIds = f.repo.releaseInbox.ingest(feed, [{
      title: feed, provider: tracker.name, mediaType, guid: feed, url: tracker.baseUrl + "/" + feed,
      infoHash: null, sizeBytes: 4096, seeders: 1, leechers: 0, raw: {},
    }], now);
    return f.repo.jobs.schedule({ type: mediaType === "movie" ? "movie_feed_match" : mediaType === "tv" ? "tv_feed_match" : "book_feed_match", payload: { releaseIds } }).id;
  }
  async function drain() {
    const tick = worker();
    for (let n = 0; n < 40; n++) {
      f.repo.operations.signalTransfers();
      // Feed matching can also admit seed-only work for other targets. Keep
      // the receipts, but never ask a real daemon to start those transfers.
      if (feedOnly) f.db.run("UPDATE operations SET due_ms=? WHERE kind='reuse'", [Date.now() + 86_400_000]);
      if (!await tick()) return;
    }
    throw Error("Integration work did not drain");
  }
  async function request() {
    const rpc = serve();
    const { book } = await rpc<{ book: { id: number } }>("library.create", { openLibraryKey: novel.openLibraryKey });
    const { request: filmRequest } = await rpc<{ request: { id: number; targetId: number } }>("movies.request", { tmdbId: fixtureMovie.tmdbId });
    const { request: show } = await rpc<{ request: { targetId: number; requestId: number } }>(
      "tv.request", { tmdbId: 70, seasonNumbers: [1] });
    const ordered = await rpc<{ requestId: string; acquisitionId: string | null }>("items.request", album);
    const episodes = f.repo.tv.requestedEpisodeIds(show.requestId);
    const items = [
      ...releases.map(r => ({ family: "book", itemId: r.mediaType + ":" + book.id, hash: r.infoHash })),
      { family: "movie", itemId: "movie:" + filmRequest.targetId, hash: film.infoHash! },
      { family: "tv", itemId: "tv:" + show.targetId + ":" + episodes[0], hash: episode.infoHash! },
      ...tracks.map(t => ({ family: album.family, itemId: t.id, hash: offer("original").transfer.nativeId })),
    ];
    const targets = [
      { namespace: "item", id: "audio:" + book.id },
      { namespace: "item", id: "ebook:" + book.id },
      { namespace: "movie-target", id: String(filmRequest.targetId) },
      { namespace: "tv-target", id: String(show.targetId) },
      { namespace: "item", id: tracks[0]!.id },
    ] as const;
    return { items, book, filmRequest, show, ordered, targets, episodes };
  }
  return { f, families, books, movie, tv, disc, releases, polled, worker, serve, browser, drain, request, retained };
}

export type LibraryRequests = Awaited<ReturnType<ReturnType<typeof prepare>["request"]>>;
type Library = ReturnType<typeof prepare>;

export async function withLibrary(run: (app: Library) => Promise<void>, { feedOnly = false } = {}) {
  await using f = await fixture();
  using network = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected external request"));
  using lookup = spyOn(openLibrary, "resolveOpenLibraryCandidate").mockResolvedValue({
    ...novel, identifiers: { openlibrary: novel.openLibraryKey }, series: [],
  });
  using metadata = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockResolvedValue(null);
  const app = prepare(f, feedOnly);
  using searches = spyOn(indexerGateway, "search").mockImplementation(async (_, _query, media) => ({
    results: feedOnly ? [] : app.releases.filter(r => r.mediaType === media).map(r => ({ ...r, mediaType: media })), failures: [],
  }));
  await withTrace(new NoopTrace(), () => run(app));
  expect(network).not.toHaveBeenCalled();
}

type MatchJob = { id: number; type: string };

export async function withPendingFeed(run: (app: Library, items: LibraryRequests["items"], queue: MatchJob[]) => Promise<void>) {
  await withLibrary(async app => {
    const { f, disc, movie, tv } = app;
    using search = spyOn(disc.clients.indexer, "search").mockResolvedValue([]);
    using recent = spyOn(disc.clients.indexer, "recent").mockResolvedValue(recentPage([offer("original")]));
    const { items } = await app.request();
    await app.drain();
    const searches = () => [search.mock.calls.length, movie.stats.searches, tv.stats.searches];
    const initial = searches();
    expect(initial.every(n => n > 0)).toBe(true);
    const { jobId } = await app.serve()<{ jobId: number }>("indexerFeeds.sync");
    expect(await app.worker()()).toBe(true);
    expect(f.repo.jobs.getJobStatus(jobId)).toBe("succeeded");
    expect(recent.mock.calls).toEqual([[album.family]]);
    expect(f.db.query("SELECT id FROM lifecycle_transfers").values()).toEqual([]);
    expect(f.db.query("SELECT item_id FROM lifecycle_publications").values()).toEqual([]);
    const queue = f.db.query<MatchJob, [number]>("SELECT receipt AS id,kind AS type FROM operations WHERE receipt>? ORDER BY receipt").all(jobId);
    const [book, ordered, film, show] = app.families.descriptors;
    expect(queue.map(j => j.type).sort()).toEqual([book, book, ordered, film, show].map(e => e.jobs.feed).sort());
    for (const job of queue) expect(f.repo.jobs.getJobStatus(job.id)).toBe("queued");
    await f.reopen();
    await run(app, items, queue);
    expect(searches()).toEqual(initial);
    expect(recent.mock.calls).toEqual(app.polled.filter(kind => kind === "movie").map(() => [album.family]));
  }, { feedOnly: true });
}
