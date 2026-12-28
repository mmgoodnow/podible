import { videoProviders } from "../fixtures/video-providers";
import { expect, spyOn, test } from "bun:test";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { createPodibleFetchHandler } from "../../src/http";
import * as openLibrary from "../../src/library/openlibrary";
import { linkFamilies, linkedFamilies, orderedRegistration, productionFamilies } from "../../src/media/formats";
import { indexerGateway } from "../../src/media/indexer-gateway";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { bindWorkerFamilies } from "../../src/runtime/family-host";
import { rpcInvoker } from "../../src/runtime/rpc/invoker";
import { workerInvoker } from "../../src/worker/invoker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { album, albumIntegrations, itemIds, offer, workId, recentPage } from "../fixtures/album";
import { orderedAlbumPolicy } from "../fixtures/album-family";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixtureServices } from "../fixtures/tv-services";
import { bookTorrentMetainfo, FakeBookTorrentClient } from "../mocks/book-torrent";
import { readFamilies, denyUnavailable } from "./application-catalog";
import { rankFamilies, protectItems } from "./application-pressure";

test("A4.2 read verified items for all four families through product endpoints", async () => {
  await readFamilies();
}, 30_000);

test("A4.2 hide unverified items and reject album access in the ordinary build", async () => {
  await denyUnavailable();
}, 30_000);

test("A4.3 rank four families by observed usage and reclaim eligible bytes once", async () => {
  await rankFamilies();
}, 30_000);

test("A4.3 protect returning demand shared files and seeds without automatic reacquisition", async () => {
  await protectItems();
}, 30_000);

function call(handler: ReturnType<typeof createPodibleFetchHandler>, token: string) {
  return async <T>(method: string, params: object) => {
    const response = await handler(new Request("https://podible.invalid/rpc", {
      method: "POST", headers: { authorization: "Bearer " + token, "content-type": "application/json" },
      body: JSON.stringify({jsonrpc: "2.0", id: 1, method, params}),
    }));
    const body = await response.json() as {result: T; error?: {code: number}};
    if (body.error) throw Error(method + ": " + JSON.stringify(body.error));
    expect(response.status).toBe(200);
    return body.result;
  };
}

test("A4.1 drive four registered families from ingress and discovery through host dispatch", async () => {
  await using f = await fixture();
  const {repo, settings, root, db} = f;
  const tracker = {name: "Fixture", baseUrl: "https://tracker.invalid/api"};
  settings.torznab = [tracker];
  settings.libraryRoot = join(root, "books");
  Object.assign(settings.tv, {managedRoot: join(root, "tv"), plexSectionId: "9", plexViewPath: "/fixture/tv"});
  settings.movies.tmdbAccessToken = "fixture";
  repo.settings.updateSettings(settings);
  using network = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected external request"));
  const openLibraryKey = "/works/OL42W";
  using lookup = spyOn(openLibrary, "resolveOpenLibraryCandidate").mockResolvedValue({
    title: "Tide", author: "Aster", openLibraryKey, identifiers: {openlibrary: openLibraryKey}, series: [],
  });
  using metadata = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockResolvedValue(null);
  const pdf = Buffer.from("%PDF-1.4\nTide by Aster");
  const torrentBytes = bookTorrentMetainfo("Tide.pdf", pdf);
  const infoHash = infoHashFromTorrentBytes(torrentBytes);
  const source = {provider: tracker.name, providerGuid: "book", url: tracker.baseUrl + "/book", infoHash};
  repo.registrationCache.put({...source, torrentBytes, key: torrentCacheKeyFor(source)});
  const bookTorrentClient = new FakeBookTorrentClient(settings.libraryRoot, {
    contents: {[infoHash]: {"Tide.pdf": pdf}}, completeAfterPolls: 1,
  });
  using searches = spyOn(indexerGateway, "search").mockImplementation(async (_sources, _query, mediaType) => ({
    results: mediaType === "ebook" ? [{...source, mediaType, guid: source.providerGuid, title: "Tide Aster English PDF",
      sizeBytes: pdf.length, seeders: 4, leechers: 0, raw: {}}] : [], failures: [],
  }));
  const movie = createFixtureMovieServices(settings.movies.managedRoot);
  const film = movie.addOffer("film", 1280);
  const tv = fixtureServices(settings.tv.managedRoot, undefined, fixtureTvCatalog().entry());
  using ports = videoProviders({ movie: movie.services, tv: tv.services, entry: () => repo.tv.entries()[0]! });
  const episode = tv.addRelease("S01E01", ["tvdb:7001"]);
  using films = spyOn(movie.services, "search");
  using shows = spyOn(tv.services, "search");
  const disc = albumIntegrations(root, () => true, orderedAlbumPolicy);
  using search = spyOn(disc.clients.indexer, "search").mockResolvedValueOnce([]);
  using recent = spyOn(disc.clients.indexer, "recent").mockResolvedValue(recentPage([offer("original")]));
  const families = linkFamilies([...productionFamilies, orderedRegistration(disc.policy)], disc.clients);
  const [books, movies, series, catalog] = families.descriptors;
  using editions = spyOn(books.policy, "catalog");
  using targets = spyOn(movies.policy, "catalog");
  using episodes = spyOn(series.policy, "catalog");
  using works = spyOn(catalog!.policy, "catalog");
  const handler = createPodibleFetchHandler(db, Date.now(), null, {
    families, movieServices: movie.services, rpcProviders: {tv: fixtureTvCatalog()},
  });
  const viewer = rpcToken(repo, "reader");
  const rpc = call(handler, viewer);
  const admin = call(handler, rpcToken(repo, f.user.id));
  using ingress = spyOn(rpcInvoker, "invoke");
  using dispatch = spyOn(workerInvoker, "invoke");
  const polled: string[] = [];
  const tick = operationDispatcher({
    ...f.context, ...bindWorkerFamilies(families), bookTorrentClient, movieServices: movie.services, tvServices: tv.services,
    downloadNetworkAvailable: async () => true,
    bookFeedMatcher: async () => [], movieFeedMatcher: async () => [], tvFeedMatcher: async () => [],
    indexerFeedGateway: {
      async page(source, mediaType, offset = 0) {
        polled.push(mediaType);
        const title = "New " + mediaType;
        return {offset, total: 1, count: 1, results: [{
          title, mediaType, guid: title, provider: source.name, url: tracker.baseUrl + "/" + mediaType,
          leechers: 0, seeders: 1, sizeBytes: 4096, infoHash: null, raw: {},
        }]};
      },
    },
  });
  async function drain() {
    for (let i = 0; i < 40; i++) {
      repo.operations.signalTransfers();
      if (!await tick()) return;
    }
    throw Error("Worker did not drain");
  }
  const book = await rpc<{book: {id: number}; acquisition_job_ids: number[]}>("library.create", {openLibraryKey});
  const {request: movieRequest} = await rpc<{request: {targetId: number; job: {id: number}}}>("movies.request", {tmdbId: fixtureMovie.tmdbId});
  const {request: tvRequest} = await rpc<{request: {targetId: number; requestId: number}}>("tv.request", {tmdbId: 70, seasonNumbers: [1]});
  const ordered = await rpc<{requestId: string; jobId: number}>("items.request", album);
  expect(ingress.mock.calls.map(([name]) => name)).toEqual(["library.create", "movies.request", "tv.request", "items.request"]);
  await drain();
  expect(searches.mock.calls.map(([,query,media]) => [query, media])).toEqual([
    [expect.stringContaining("Tide"), "audio"], [expect.stringContaining("Tide"), "ebook"],
  ]);
  for (const id of book.acquisition_job_ids)
    expect(repo.jobs.getJob(id)).toMatchObject({type: "acquire", book_id: book.book.id, status: "succeeded"});
  expect(bookTorrentClient.adds).toEqual([infoHash]);
  expect(films.mock.calls.map(([movie]) => movie.tmdbId)).toEqual([fixtureMovie.tmdbId]);
  expect(shows.mock.calls.map(([entry]) => entry.tmdbId)).toEqual([70]);
  expect(repo.jobs.getJob(movieRequest.job.id)).toMatchObject({type: "movie_acquire", status: "succeeded"});
  const aired = repo.tv.requestedEpisodeIds(tvRequest.requestId)[0]!;
  expect(editions).toHaveBeenCalledWith(book.book.id, ["ebook"]);
  expect(editions).toHaveBeenCalledWith(book.book.id, ["audio"]);
  const policyKey = (id: string) => f.db.query<{policy_key: string}, [string]>(
    "SELECT policy_key FROM lifecycle_items WHERE id=?").get(id)!.policy_key;
  expect(targets).toHaveBeenCalledWith(expect.any(Number), {
    targetId: movieRequest.targetId, policyKey: policyKey("movie:" + movieRequest.targetId),
  });
  expect(episodes).toHaveBeenCalledWith(expect.any(Number), {
    targetId: tvRequest.targetId, episodeIds: [aired], policyKey: policyKey(`tv:${tvRequest.targetId}:${aired}`),
  });
  expect(works).toHaveBeenCalledWith(album.catalogId, expect.objectContaining({workId}));
  expect(repo.tv.requestedEpisodes(tvRequest.requestId).find(ep => ep.id === aired)?.key).toBe("tvdb:7001");
  expect(repo.tv.activeEpisodes(tvRequest.targetId).map(row => row.episode_id)).toEqual([aired]);
  const active = () => f.db.query("SELECT p.item_id, t.native_id FROM lifecycle_publications p " +
    "JOIN lifecycle_version_origins o USING(version_id) JOIN lifecycle_transfers t ON t.id=o.transfer_id " +
    "WHERE p.status='active' ORDER BY p.item_id").values();
  const copies = [["ebook:" + book.book.id, infoHash], ["movie:" + movieRequest.targetId, film.infoHash!],
    ["tv:" + tvRequest.targetId + ":" + aired, episode.infoHash!]];
  expect(active()).toEqual(copies);
  expect(repo.jobs.getJob(ordered.jobId)).toMatchObject({type: "item_lifecycle", status: "succeeded"});
  expect(search.mock.calls.map(([scope]) => [scope.workId, scope.items.map(i => i.id)])).toEqual([[workId, [...itemIds].reverse()]]);
  expect(disc.registrations).toEqual([]);
  await expect(rpc("indexerFeeds.sync", {})).rejects.toThrow("-32003");
  expect(repo.jobs.listJobsByType("indexer_feed_sync")).toEqual([]);
  const writers = () => families.descriptors.flatMap(({jobs}) => repo.jobs.listJobsByType(jobs.acquire).map(job => job.id));
  const beforeSync = writers();
  const sync = await admin<{jobId: number}>("indexerFeeds.sync", {});
  expect(await tick()).toBe(true);
  expect(repo.jobs.getJobStatus(sync.jobId)).toBe("succeeded");
  expect(polled).toEqual(["movie", "tv", "audio", "ebook"]);
  expect(writers()).toEqual(beforeSync);
  for (const {jobs} of families.descriptors) {
    const matches = repo.jobs.listJobsByType(jobs.feed).filter(job => job.id > sync.jobId);
    expect(matches.length).toBeGreaterThan(0);
    for (const match of matches) expect(match.status).toBe("queued");
  }
  const workMatch = repo.jobs.latestJobByType(catalog.jobs.feed)!;
  const { releaseIds } = JSON.parse(workMatch.payload_json!);
  expect(JSON.parse(workMatch.payload_json!)).toEqual({ family: album.family, workId, itemIds, releaseIds: [expect.any(Number)] });
  expect(disc.registrations).toEqual([]);
  await drain();
  for (const kind of ["movie_feed_match", "tv_feed_match", "book_feed_match"] as const) {
    const rows = repo.jobs.listJobsByType(kind).flatMap(job => {
      expect(job.status).toBe("succeeded");
      return repo.releaseInbox.entries(JSON.parse(job.payload_json!).releaseIds).map(row => row.result.guid);
    });
    expect(rows.sort()).toEqual(kind === "book_feed_match" ? ["New audio", "New ebook"] : ["New " + kind.split("_")[0]]);
  }
  expect(recent.mock.calls).toEqual([[album.family]]);
  expect(search).toHaveBeenCalledTimes(1);
  expect(disc.registrations).toEqual(["original"]);
  const resumed = repo.jobs.latestJobByType("item_lifecycle")!;
  expect(JSON.parse(resumed.payload_json!)).toMatchObject({workId, feed: {family: album.family, releaseIds}});
  expect(repo.jobs.getJobStatus(workMatch.id)).toBe("succeeded");
  expect(db.query("SELECT release_id,job_id FROM release_considerations WHERE source_job_id=?").values(workMatch.id))
    .toEqual(itemIds.map(() => [releaseIds[0], resumed.id]));
  const reuse = await rpc<{jobId: number}>("items.reuse", {requestId: ordered.requestId});
  await drain();
  expect(search.mock.calls.map(([scope]) => [scope.workId, scope.action])).toEqual([
    [workId, "initial"], [workId, "reuse"],
  ]);
  expect(repo.jobs.getJob(reuse.jobId)).toMatchObject({type: "torrent_reuse", status: "succeeded"});
  expect(disc.registrations).toEqual(["original", "mirror-a"]);
  expect(dispatch.mock.calls.map(([kind]) => kind)).toEqual(expect.arrayContaining([
    "acquire", "movie_acquire", "tv_acquire", "item_lifecycle", "indexer_feed_sync",
    "movie_feed_match", "tv_feed_match", "book_feed_match", "torrent_reuse_feed", "torrent_reuse",
  ]));
  await f.reopen();
  expect(f.db.query("SELECT transfer_id, file_id FROM lifecycle_seed_files WHERE seeded_at IS NOT NULL").values())
    .toEqual([[offer("mirror-a").transfer.id, disc.disc("original").id]]);
  expect(active()).toEqual([...itemIds.map(id => [id, offer("original").transfer.nativeId]), ...copies]);
  expect(network).not.toHaveBeenCalled();
}, 15000);

test("A4.1 reject absent duplicate and mismatched family bindings before effects", async () => {
  await using f = await fixture();
  const {db, root, repo} = f;
  const {clients, policy, registrations, published} = albumIntegrations(root);
  using lookup = spyOn(policy.sources, "lookup");
  using search = spyOn(clients.indexer, "search");
  using recent = spyOn(clients.indexer, "recent");
  using identity = spyOn(clients.transmission, "readIdentity");
  const valid = linkFamilies([...productionFamilies, orderedRegistration(policy)], clients);
  const changes = () => db.query("SELECT total_changes()").values();
  const before = changes();
  for (const [families, reason] of [
    [{...valid, clients: undefined}, /linked together/],
    [{...valid, descriptors: valid.descriptors.slice(1)}, /built-in/],
    [{...valid, descriptors: [...valid.descriptors, valid.descriptors.at(-1)!]}, /ambiguous/],
    [{...valid}, /Unlinked/],
    [{...valid, clients: {...clients, indexer: {...clients.indexer, families: ["other"]}}}, /Mismatched/],
    [{...valid, clients: {...clients, indexer: {...clients.indexer, recent: null}}}, /Missing/],
  ] as const) {
    const linked = families as typeof linkedFamilies;
    expect(() => createPodibleFetchHandler(db, Date.now(), null, {families: linked})).toThrow(reason);
    expect(() => operationDispatcher({...f.context, ...bindWorkerFamilies(linked)})).toThrow(reason);
  }
  expect(changes()).toEqual(before);
  expect(existsSync(join(root, "item-content"))).toBe(false);
  expect(identity).not.toHaveBeenCalled();
  const worker = bindWorkerFamilies(valid);
  const forged = {...worker.itemServices!, families: [policy, policy]};
  expect(() => operationDispatcher({...f.context, itemServices: forged})).toThrow("Unregistered");
  expect(() => createPodibleFetchHandler(db, Date.now(), null, {families: valid, ...worker})).toThrow("static family");
  const handler = createPodibleFetchHandler(db, Date.now(), null, {families: valid});
  await expect(call(handler, "invalid")("items.request", album)).rejects.toThrow("-32001");
  const reader = call(handler, rpcToken(repo, "reader"));
  await expect(reader("items.request", {...album, family: "other"})).rejects.toThrow();
  expect(await operationDispatcher({...f.context, ...worker})()).toBe(false);
  expect(db.query("SELECT id FROM lifecycle_requests").values()).toEqual([]);
  expect(db.query("SELECT id FROM operations").values()).toEqual([]);
  for (const probe of [lookup, search, recent]) expect(probe).not.toHaveBeenCalled();
  expect(registrations).toEqual([]);
  expect([...published]).toEqual([]);

  const {jobId} = await reader<{jobId: number}>("items.request", album);
  const run = repo.jobs.getJobExecution(jobId)!.run_id;
  const pending = repo.operations.get(run);
  expect(pending).toMatchObject({status: "ready", stage: "discover"});
  const committed = changes();
  expect(() => operationDispatcher({...f.context, ...bindWorkerFamilies(linkedFamilies)})).toThrow("Unsupported");
  expect(changes()).toEqual(committed);
  expect(repo.operations.get(run)).toEqual(pending);
  expect(repo.jobs.getJob(jobId)).toMatchObject({status: "queued", attempt_count: 0});
  expect(search).not.toHaveBeenCalled();
  expect(recent).not.toHaveBeenCalled();
  expect(registrations).toEqual([]);
});
