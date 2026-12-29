import { bookPort } from "./upgrade";
import { videoProviders } from "../fixtures/video-providers";
import { expect, spyOn } from "bun:test";
import bencode from "bencode";
import { createHash } from "node:crypto";
import { writeFileSync, mkdirSync } from "node:fs";
import { join } from "node:path";
import { createPodibleFetchHandler } from "../../src/http";
import * as openLibrary from "../../src/library/openlibrary";
import { linkFamilies, orderedRegistration, productionFamilies } from "../../src/media/formats";
import { indexerGateway } from "../../src/media/indexer-gateway";
import { inspectMetainfo } from "../../src/media/metainfo";
import { unknownTvRetentionWatch } from "../../src/media/tv-retention-plex";
import { bindWorkerFamilies } from "../../src/runtime/family-host";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { albumIntegrations, tracks, workId } from "../fixtures/album";
import { model } from "../fixtures/model";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { clientId, fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixtureServices } from "../fixtures/tv-services";
import { MockBookTorrentClient } from "../mocks/book-torrents";

export const novel = { title: "Low Tide", author: "Reed", openLibraryKey: "/works/OL42W" };
export const pdf = Buffer.from("%PDF-1.4\nLow Tide by Reed");
const torrent = bencode.encode({ info: { name: "tide.pdf", length: pdf.length, "piece length": 16384,
  pieces: createHash("sha1").update(pdf).digest() } });
const infoHash = inspectMetainfo(torrent).infoHash;
const url = "https://tracker.invalid/tide.torrent";

function providers(f: Awaited<ReturnType<typeof fixture>>) {
  const { settings, root, repo } = f;
  settings.libraryRoot = join(root, "books");
  mkdirSync(settings.libraryRoot, { recursive:true });
  settings.torznab = [{ name: "Tracker", baseUrl: "https://tracker.invalid/api" }];
  settings.movies.tmdbAccessToken = "fixture";
  settings.agents.apiKey = "fixture";
  Object.assign(settings.tv, { managedRoot: join(root, "tv"), plexViewPath: "/fixture/tv", plexSectionId: "9" });
  repo.settings.updateSettings(settings);
  const books = new MockBookTorrentClient(join(settings.libraryRoot, ".podible", "downloads"));
  const plan = { primaryQuery: "Low Tide Reed", alternateQuery: null };
  const reviewer = model([plan, plan,
    { selections: [{ parts: [0] }], confidence: 1, reason: "Complete edition" },
    { selectedIndices: [0], confidence: 1, reason: "Single PDF" },
  ]);
  const movie = createFixtureMovieServices(settings.movies.managedRoot, clientId);
  const film = movie.addOffer("feature", 1920);
  const tv = fixtureServices(settings.tv.managedRoot, clientId);
  const episode = tv.addRelease("premiere", ["tvdb:7001"]);
  const catalog = fixtureTvCatalog();
  const disc = albumIntegrations(root);
  const { lookup } = disc.policy.sources;
  disc.policy.sources.lookup = async id => id === "single" ? { workId, items: [tracks[0]!] } : lookup(id);
  f.watches.set(fixtureMovie.tmdbId, { state: "unwatched", coverage: "global-all-users",
    playCount: 0, lastViewedAt: null, activePlayback: "none" });
  const pressure = { disks: [] as string[], onFirstRead: async () => {} };
  const observeDisk = async (path: string) => {
    if (pressure.disks.push(path) === 1) await pressure.onFirstRead();
    return f.adapters.observeDisk!(path);
  };
  return {
    movie, film, tv, episode, books, disc, pressure, infoHash,
    completeBook() {
      const { files, snapshot } = books.records.get(infoHash)!;
      expect(snapshot.state).toBe("downloading");
      writeFileSync(files[0]!.path, pdf);
      Object.assign(snapshot, { state: "seeding", complete: true, bytesDone: pdf.length });
    },
    start() {
      const { db, repo } = f;
      const families = linkFamilies([...productionFamilies, orderedRegistration(disc.policy)], disc.clients);
      const handler = createPodibleFetchHandler(db, Date.now(), null, {
        families, movieServices: movie.services, rpcProviders: { tv: catalog },
      });
      const tick = operationDispatcher({
        db, getSettings: () => repo.settings.ensureSettings(), ...bindWorkerFamilies(families),
        bookTorrentClient: books, modelProvider: reviewer.provider, downloadNetworkAvailable: async () => true,
        movieServices: movie.services, tvServices: tv.services, retentionAdapters: { ...f.adapters, observeDisk },
        tvRetentionAdapters: { observeDisk, transmission: f.adapters.transmission, catalog: catalog.catalog,
          watchHistory: async input => unknownTvRetentionWatch(input) },
      });
      return { db, repo, handler, tick };
    },
  };
}

function session(handler: ReturnType<typeof createPodibleFetchHandler>, token: string, foreignName: string) {
  return async <T = object>(method: string, params: object = {}) => {
    const response = await handler(new Request("https://podible.invalid/rpc", {
      method: "POST", headers: { authorization: "Bearer " + token, "content-type": "application/json" },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
    }));
    const wire = await response.text();
    expect(wire).not.toContain(foreignName);
    expect(wire).not.toContain(url);
    const body = JSON.parse(wire) as { result: T; error?: { code: number; message: string } };
    if (body.error) {
      expect(body).not.toHaveProperty("result");
      throw Error(method + ": " + JSON.stringify(body.error));
    }
    expect(response.status).toBe(200);
    return body.result;
  };
}

function connect(f: Awaited<ReturnType<typeof fixture>>, external: ReturnType<typeof providers>) {
  function viewer(username: string) {
    const { id } = f.repo.identity.upsertUser({ provider: "local", providerUserId: username, username, isAdmin: false });
    return { id, username, token: rpcToken(f.repo, id) };
  }
  const first = viewer("first-viewer"), second = viewer("second-viewer");
  function start() {
    const app = external.start();
    return { ...app, first: session(app.handler, first.token, second.username),
      second: session(app.handler, second.token, first.username),
      acquisition: (id: string) => app.repo.operations.get("acquisition:" + id)!,
      operation: (job: number) => app.repo.operations.get(app.repo.jobs.getJobExecution(job)!.run_id)! };
  }
  let app = start();
  return { ...external, first, second, root: f.root, get app() { return app; },
    async restart() { await f.reopen(); app = start(); } };
}

export type Mixed = ReturnType<typeof connect>;
export async function withMixed(run: (mixed: Mixed) => Promise<void>) {
  await using f = await fixture();
  const external = providers(f);
  using ports = videoProviders({movie:external.movie.services,tv:external.tv.services,
    entry:()=>f.repo.tv.entries()[0]!},bookPort(f,external.books));
  using lookup = spyOn(openLibrary, "resolveOpenLibraryCandidate").mockResolvedValue({
    ...novel, identifiers: { openlibrary: novel.openLibraryKey }, series: [],
  });
  using metadata = spyOn(openLibrary, "fetchOpenLibraryMetadata").mockResolvedValue(null);
  using index = spyOn(indexerGateway, "search").mockImplementation(async (_, query, mediaType) => ({
    results: mediaType !== "ebook" ? [] : [{
      title: query + " English PDF", provider: "Tracker", guid: "tide", url, mediaType, infoHash,
      raw: {}, sizeBytes: pdf.length, seeders: 4, leechers: 0,
    }], failures: [],
  }));
  using network = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected external request"))
    .mockResolvedValueOnce(new Response(torrent));
  using bookAdd = spyOn(external.books, "ensureAdded");
  using movieAdd = spyOn(external.movie.services.client, "ensureAdded");
  using publish = spyOn(external.disc.clients.publisher, "publish");
  await run(connect(f, external));
  expect(index.mock.calls.map(([, , media]) => media).sort()).toEqual(["audio", "ebook"]);
  expect(network.mock.calls.map(([input]) => String(input))).toEqual([url]);
  expect(bookAdd).toHaveBeenCalledTimes(1);
  expect(movieAdd).toHaveBeenCalledTimes(1);
  expect(publish).toHaveBeenCalledTimes(1);
}
