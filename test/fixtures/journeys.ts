import { forBuildManifestationChapters, forQueueBookSelection } from "./inputs";
import { rpcContext, type RpcOptions } from "./rpc";
import { expect, spyOn } from "bun:test";
import { ProviderFailure } from "@podible/application/providers";
import { readFile } from "node:fs/promises";
import { join, relative } from "node:path";
import { hashSessionToken } from "../../src/auth";
import { streamAudioManifestation } from "../../src/library/media";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import type { TorrentClient } from "../../src/media/torrent-client";
import { bookWebRouter } from "../../src/rpc/book-web-router";
import { queueBookSelection } from "../../src/media/book-selection";
import { itemsRouter } from "../../src/rpc/items-router";
import { movieRequestsRouter, moviesRouter } from "../../src/rpc/movies-router";
import { tvRouter } from "../../src/rpc/tv-router";
import type { WorkerHost } from "./native-worker";
import { LostLease } from "../../src/runtime/lease";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { bookTorrentMetainfo, FakeBookTorrentClient } from "../mocks/book-torrent";
import { startMockTorznab } from "../mocks/torznab";
import { album, albumClients, itemIds, offer } from "./album";
import { matching, query, releases } from "./audio-editions";
import { model } from "./model";
import { createFixtureMovieServices, fixtureMovie } from "./movie-services";
import type { fixture } from "./pressure";
import { fixtureTvCatalog } from "./tv-catalog";
import { fixtureServices } from "./tv-services";

type Host = Awaited<ReturnType<typeof fixture>>;

export function journeyClient(services: Partial<WorkerHost>): Pick<TorrentClient,"id" | "inspect" | "ensureAdded"> {
  const client = services.bookTorrentClient ?? services.movieServices?.client ?? services.tvServices?.client ?? services.itemServices?.client;
  if (!client) throw Error("Missing transfer client");
  return client;
}

export async function recoveryOffers(f: Host, family: "book" | "movie" | "TV pack" | "synthetic album", outage?:()=>void) {
  const { repo, settings } = f;
  let searches = 0;
  const late = !!outage;
  const available = <T>(offers:T[]) => {
    searches++;
    if (late && searches === 1) return offers.slice(0,1);
    if (outage && searches === 2) {
      outage();
      throw new ProviderFailure("Indexer offline",1000,true);
    }
    return offers;
  };
  switch (family) {
    case "movie": {
      const movie = createFixtureMovieServices(settings.movies.managedRoot);
      const failed = movie.addOffer("stalled", 1920, true).infoHash!;
      const alternate = movie.addOffer("backup", 1280).infoHash!;
      const search = movie.services.search;
      movie.services.search = async (...args) => {
        const batch = await search(...args);
        return {...batch,offers:available(batch.offers)};
      };
      const services = { movieServices:movie.services };
      const { request } = await caller(f, services).execute(moviesRouter.routes.request, { tmdbId:fixtureMovie.tmdbId });
      return { services, failed, alternate, items:["movie:" + request.targetId], root:f.contentRoot,
        bytes:[Buffer.from("synthetic movie bytes backup")] };
    }
    case "TV pack": {
      const root = settings.tv.managedRoot = join(f.root, "tv");
      settings.tv.plexViewPath = "/fixture/tv";
      repo.settings.updateSettings(settings);
      const catalog = fixtureTvCatalog();
      const entry = catalog.entry();
      entry.episodes = entry.episodes.filter(ep => ["tvdb:7001","tvdb:7002"].includes(ep.key)).map(ep => ({ ...ep, airDate:"2020-01-01" }));
      catalog.setEntry(entry);
      const keys = entry.episodes.map(ep => ep.key);
      const tv = fixtureServices(root);
      const failed = tv.addRelease("stalled", keys, { stalled:true }).infoHash!;
      const bytes = keys.map(key => Buffer.from("backup episode " + key));
      const alternate = tv.addPack("backup", keys, { bytes }).infoHash;
      const search = tv.services.search;
      tv.services.search = async (...args) => {
        const batch = await search(...args);
        return {...batch,offers:available(batch.offers)};
      };
      const { request } = await caller(f, { providers: { tv: catalog } }).execute(tvRouter.routes.request, { tmdbId:70, seasonNumbers:[1] });
      const items = repo.tv.wantedEpisodeIds(request.requestId).map(id => "tv:" + request.targetId + ":" + id);
      expect(items).toHaveLength(2);
      return { services:{ tvServices:tv.services }, failed, alternate, items, root:join(root,"objects"), bytes };
    }
    case "synthetic album": {
      const disc = albumClients(f.root);
      const first = offer("stalled");
      first.release.externalId = "original";
      first.release.provider = "other";
      disc.services.discover = async () => available([first, offer("original")]);
      const services = { itemServices:disc.services };
      await caller(f, services).execute(itemsRouter.routes.request, album);
      return { services, failed:first.transfer.nativeId, alternate:offer("original").transfer.nativeId, items:itemIds, root:f.root,
        bytes:itemIds.map(() => Buffer.alloc(disc.disc("original").sizeBytes,"original")) };
    }
    case "book": {
      settings.libraryRoot = join(f.root,"books");
      settings.agents.apiKey = "fixture";
      repo.settings.updateSettings(settings);
      const bookId = repo.catalog.createBook({ title:"Piranesi", author:"Susanna Clarke", addedByUserId:f.user.id }).id;
      const contents: Record<string, Record<string, Buffer>> = {};
      const now = new Date().toISOString();
      repo.releaseInbox.ensureFeed("books","Fixture","ebook",now);
      const offers = ["first","backup"].map((guid,i) => {
        const name = guid + ".pdf";
        const bytes = Buffer.from("%PDF-1.4\nPiranesi " + guid);
        const torrentBytes = bookTorrentMetainfo(name, bytes);
        const infoHash = infoHashFromTorrentBytes(torrentBytes);
        contents[infoHash] = { [name]:bytes };
        const source = { provider:"Fixture", providerGuid:guid, url:"https://fixture.invalid/" + guid, infoHash };
        repo.registrationCache.put({ ...source, key:torrentCacheKeyFor(source), torrentBytes });
        const offer = { ...source, guid, title:"Piranesi Susanna Clarke English " + guid + " PDF",
          mediaType:"ebook" as const, sizeBytes:bytes.length, seeders:5-i, leechers:0, raw:{} };
        return { infoHash, bytes, offer, ids:repo.releaseInbox.ingest("books",[offer],now) };
      });
      const services = { bookTorrentClient:new FakeBookTorrentClient(settings.libraryRoot,{ contents, completeAfterPolls:1 }),
        modelProvider:model([...(late ? [
          { selections:[{parts:[0]}], confidence:1, reason:"First edition" },
          { primaryQuery:"Piranesi Susanna Clarke", alternateQuery:null },
          { selections:[{parts:[0]}], confidence:1, reason:"New edition" },
        ] : [{ selections:[{ parts:[0] },{ parts:[1] }], confidence:1, reason:"Complete editions" }]),
          { selectedIndices:[0], confidence:1, reason:"Complete PDF" }]).provider };
      repo.jobs.schedule({type:"book_feed_match", payload:{releaseIds:available(offers).flatMap(o => o.ids)}});
      return { services, listings:offers.map(o=>o.offer), failed:offers[0]!.infoHash, alternate:offers[1]!.infoHash, items:["ebook:"+bookId],
        root:settings.libraryRoot, bytes:[offers[1]!.bytes] };
    }
  }
}

function caller(f: Host, options: RpcOptions = {}) {
  const token = hashSessionToken("journey");
  if (!f.repo.identity.getSessionByTokenHash(token))
    f.repo.identity.createSession(f.user.id, token, null, "browser");
  return rpcContext(f.repo, "journey", options);
}

// Keep the external clients alive, but discard every worker and repository
// reference after the client accepted the add and the reply was lost.
async function recover(f: Host, job: number, services: Partial<WorkerHost>, items: string[],
  client: Pick<TorrentClient, "ensureAdded">) {
  const sent: string[] = [];
  const add = client.ensureAdded.bind(client);
  client.ensureAdded = async input => {
    const ref = await add(input);
    expect(infoHashFromTorrentBytes(input.metainfo)).toBe(ref.nativeId);
    expect(input.seedOnly).not.toBe(true);
    sent.push(ref.nativeId);
    if (sent.length === 1) throw new Error("Lost register response");
    return ref;
  };
  const active = () => f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id").values().flat();
  async function run() {
    const tick = operationDispatcher({ ...f.context, ...services, downloadNetworkAvailable:async () => true });
    for (let turn = 0; turn < 40; turn++) {
      f.repo.operations.signalTransfers();
      f.db.run("UPDATE operations SET due_ms=0 WHERE status IN ('ready','waiting')");
      if (f.repo.jobs.getJobStatus(job) === "succeeded" && active().length === items.length) return;
      expect(await tick()).toBe(true);
    }
    throw new Error("Worker did not publish " + items.join(", "));
  }
  await expect(run()).rejects.toThrow("Lost register response");
  expect(active()).toEqual([]);
  await f.reopen();
  await expect(run()).rejects.toBeInstanceOf(LostLease);
  expect(active()).toEqual([]);
  // A delegated import may own publication instead of the request job.
  const expired = f.db.query<{ id:string }, []>("SELECT id FROM operations WHERE status='running' AND due_ms=0").all();
  expect(expired).toHaveLength(1);
  const owner = expired[0]!.id;
  await f.reopen();
  expect(f.repo.operations.get(owner)).toMatchObject({ status:"running", due_ms:0 });
  expect(active()).toEqual([]);
  await run();
  expect(active()).toEqual([...items].sort());
  return sent;
}

export async function bookJourney(f: Host) {
  const { stdout:bytes, exitCode } = Bun.spawnSync(["ffmpeg", "-loglevel", "error", "-f", "lavfi",
    "-i", "sine=frequency=220:duration=0.3", "-c:a", "libmp3lame", "-f", "mp3", "pipe:1"]);
  expect(exitCode).toBe(0);
  const { name, title, id } = releases[2]!;
  const torrent = bookTorrentMetainfo(name, bytes);
  const nativeId = infoHashFromTorrentBytes(torrent);
  const indexer = startMockTorznab({ results:[{ title, torrentId:id, size:bytes.length }], torrents:{ [id]:torrent } });
  try {
    f.settings.libraryRoot = join(f.root, "books");
    f.settings.agents.apiKey = "fixture";
    f.settings.torznab = [{ name:"fixture", baseUrl:indexer.baseUrl, apiKey:"fixture" }];
    f.repo.settings.updateSettings(f.settings);
    const client = new FakeBookTorrentClient(f.settings.libraryRoot, {
      contents:{ [nativeId]:{ [name]:bytes } }, completeAfterPolls:1,
    });
    const { provider } = model(request => {
      const prompt = JSON.stringify(request.input).replaceAll("\\n", "\n");
      return prompt.includes("Required audiobook performance") ? matching(prompt, "narrated", [title])
        : { primaryQuery:query, alternateQuery:null };
    });
    const bookId = f.repo.catalog.createBook({ title:"Piranesi", author:"Susanna Clarke" }).id;
    const routes = bookWebRouter.routes;
    const request = await caller(f).execute(routes.requestAudioEdition, { bookId, edition:"narrated" });
    const items = ["audio:" + bookId, `audio:${bookId}:narrated`];
    const sent = await recover(f, request.jobId!, { bookTorrentClient:client, modelProvider:provider }, items, client);
    expect(sent).toEqual([nativeId]);
    const result = await caller(f).execute(routes.audioEditionRequests, { bookId });
    const reading = result.requests.find(row => row.edition === "narrated")!;
    expect(reading.status).toBe("ready");
    const ready = f.repo.assets.getManifestationWithContainers(reading.manifestationId!)!;
    const stream = await streamAudioManifestation(new Request("http://localhost/stream/m/" + reading.manifestationId + ".mp3",
      { headers:{ range:"bytes=0-31" } }), forBuildManifestationChapters(f.repo), ready.manifestation, ready.containers);
    expect(stream.status).toBe(206);
    expect(Buffer.from(await stream.arrayBuffer())).toEqual(Buffer.from(bytes.subarray(0, 32)));
    return { nativeId, items };
  } finally { indexer.stop(); }
}

function plexFile(root: string, section: string, serverPath: string) {
  const path = relative("/fixture/" + section, serverPath);
  expect(path.startsWith("..")).toBe(false);
  return readFile(join(root, "views", "plex", section, path), "utf8");
}

export async function testBookJourney(f:Host,clientId:string) {
  f.settings.libraryRoot = join(f.root,"books");
  f.repo.settings.updateSettings(f.settings);
  const bookId = f.repo.jobs.transaction(() => {
    const {id} = f.repo.catalog.createBook({title:"Piranesi",author:"Susanna Clarke",addedByUserId:f.user.id});
    f.repo.testRequests.mark("book",id,id,f.user.id);
    return id;
  });
  const name = "Piranesi.pdf", bytes = Buffer.from("%PDF-1.4\nPiranesi");
  const torrentBytes = bookTorrentMetainfo(name,bytes);
  const nativeId = infoHashFromTorrentBytes(torrentBytes);
  const source = {provider:"Fixture",providerGuid:"edition",url:"https://fixture.invalid/edition",infoHash:nativeId};
  f.repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
  const client = new FakeBookTorrentClient(f.settings.libraryRoot,{contents:{[nativeId]:{[name]:bytes}},completeAfterPolls:1});
  Object.assign(client,{id:clientId});
  const {acquisitionId} = queueBookSelection(forQueueBookSelection(f.repo),{bookId,mediaType:"ebook",
    parts:[{...source,guid:source.providerGuid,title:"Piranesi",mediaType:"ebook"}]});
  const items = ["ebook:"+bookId];
  expect(await recover(f,f.repo.jobs.acquisitionReceipt(acquisitionId),{bookTorrentClient:client},items,client)).toEqual([nativeId]);
  return {client,nativeId,items};
}

export async function movieJourney(f: Host, testClientId?:string) {
  const root = f.settings.movies.managedRoot;
  const movie = createFixtureMovieServices(root,testClientId);
  const nativeId = movie.addOffer("film", 1920).infoHash!;
  const services = { movieServices:movie.services };
  using scans = spyOn(movie.services.library, "scan");
  using verified = spyOn(movie.services.library, "verify");
  const { request } = await caller(f, services).execute(moviesRouter.routes.request, { tmdbId:fixtureMovie.tmdbId });
  if (testClientId) f.repo.jobs.transaction(()=>f.repo.testRequests.mark("movie",request.targetId,request.id,f.user.id));
  const items = ["movie:" + request.targetId];
  expect(await recover(f, f.repo.jobs.acquisitionReceipt("movie:"+request.acquisition!.id), services, items, movie.services.client)).toEqual([nativeId]);
  expect(scans).toHaveBeenCalledTimes(1);
  const result = await caller(f).execute(movieRequestsRouter.routes.get, { requestId:request.id });
  expect(result.request).toMatchObject({ available:true, movie:{ tmdbId:fixtureMovie.tmdbId } });
  const [film, paths] = verified.mock.calls.at(-1)!;
  expect(film.tmdbId).toBe(fixtureMovie.tmdbId);
  expect(paths).toHaveLength(1);
  expect(await plexFile(root, "movies", paths[0]!)).toBe("synthetic movie bytes film");
  return { nativeId, items, client:movie.services.client };
}

export async function tvJourney(f: Host, testClientId?:string) {
  const root = f.settings.tv.managedRoot = join(f.root, "tv");
  f.settings.tv.plexViewPath = "/fixture/tv";
  f.repo.settings.updateSettings(f.settings);
  const catalog = fixtureTvCatalog();
  const entry = catalog.entry();
  const keys = ["tvdb:7001", "tvdb:7002"];
  entry.episodes = entry.episodes.filter(ep => keys.includes(ep.key)).map(ep => ({ ...ep, airDate:"2020-01-01" }));
  catalog.setEntry(entry);
  const routes = tvRouter.routes;
  const tv = fixtureServices(root,testClientId);
  const nativeId = tv.addPack("season", keys).infoHash;
  using scans = spyOn(tv.services.library, "scan");
  using verified = spyOn(tv.services.library, "verify");
  const { request } = await caller(f, { providers: { tv: catalog } }).execute(routes.request, { tmdbId:70, seasonNumbers:[1] });
  if (testClientId) f.repo.jobs.transaction(()=>f.repo.testRequests.mark("tv",request.targetId,request.requestId,f.user.id));
  const items = f.repo.tv.wantedEpisodeIds(request.requestId).map(id => "tv:" + request.targetId + ":" + id);
  expect(items).toHaveLength(2);
  expect(await recover(f, request.acquisitions[0]!.jobId!, { tvServices:tv.services }, items, tv.services.client)).toEqual([nativeId]);
  expect(scans).toHaveBeenCalledTimes(1);
  const result = await caller(f).execute(routes.myRequest, { requestId:request.requestId });
  expect(result.request).toMatchObject({ requestedEpisodes:2, availableEpisodes:2 });
  const [, files] = verified.mock.calls.at(-1)!;
  expect(files.flatMap(file => file.episodes.map(ep => ep.key)).sort()).toEqual(keys);
  for (const file of files)
    expect(await plexFile(root, "tv", file.serverPath)).toBe("synthetic whole episode " + file.episodes[0]!.key);
  return { nativeId, items, client:tv.services.client };
}

export async function albumJourney(f: Host) {
  const disc = albumClients(f.root);
  using published = spyOn(disc.services, "publish");
  const services = { itemServices:disc.services };
  const request = await caller(f, services).execute(itemsRouter.routes.request, album);
  const sent = await recover(f, f.repo.jobs.acquisitionReceipt(request.acquisitionId!), services, itemIds, disc.services.client);
  expect(published).toHaveBeenCalledTimes(1);
  const { nativeId } = offer("original").transfer;
  expect(sent).toEqual([nativeId]);
  expect(disc.registrations).toEqual(["original"]);
  const file = disc.disc("original");
  expect([...disc.published.values()].flat()).toEqual(itemIds.map(itemId => ({ itemId, files:[file] })));
  expect(await readFile(file.path)).toEqual(Buffer.alloc(file.sizeBytes, "original"));
  return { nativeId, items:itemIds, client:disc.services.client, disc, requestId:request.requestId };
}
