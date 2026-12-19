import { join } from "node:path";
import type { WorkerContext } from "../../src/worker/context";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { itemsRouter } from "../../src/rpc/items-router";
import { releaseOfferFromResult } from "../../src/media/offers";
import { torrentCacheKeyFor } from "../../src/media/torrent-cache";
import { infoHashFromTorrentBytes } from "../../src/media/torrent";
import { TV_SEASON_PACK_PROMOTION_PILOT } from "../../src/tv/season-promotion-pilot";
import { fixtureServices, fixturePieceBytes, catalog } from "../fixtures/tv-services";
import { bookTorrentMetainfo, FakeBookTorrentClient } from "../mocks/book-torrent";
import { model } from "../fixtures/model";
import { movieRequestsRouter, moviesRouter } from "../../src/rpc/movies-router";
import { executeMethod } from "../../src/rpc/framework";
import { hashSessionToken } from "../../src/auth";
import { queueTvAcquisition } from "../../src/tv/acquisition-input";
import { album, albumClients, itemIds, offer } from "../fixtures/album";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import * as pressure from "../fixtures/pressure";

type Host = Awaited<ReturnType<typeof pressure.fixture>>;
export type Family = "book" | "movie" | "TV pack" | "synthetic album";

export async function dispatchUntil(f: Host, services: Partial<WorkerContext>, done: () => boolean) {
  const tick = operationDispatcher({ ...f.context, ...services, downloadNetworkAvailable:async () => true });
  for (let turn = 0; turn < 40; turn++) {
    if (done()) return;
    f.repo.operations.signalTransfers();
    f.db.run("UPDATE operations SET due_ms=0 WHERE status IN ('ready','waiting')");
    if (!await tick()) break;
  }
  if (!done()) throw Error(JSON.stringify(f.db.query("SELECT * FROM jobs").all()));
}

export async function prepareUpgrade(f: Host, family: Family, interruptPublication = true) {
  const { repo, settings } = f;
  const token = hashSessionToken(crypto.randomUUID());
  repo.identity.createSession(f.user.id, token, null, "browser");
  const caller = { repo, request:new Request("http://localhost/rpc"), startTime:Date.now(),
    session:repo.identity.getSessionByTokenHash(token) };
  const finish = (services: Partial<WorkerContext>, job: number) =>
    dispatchUntil(f, services, () => repo.getJobStatus(job) === "succeeded");
  switch (family) {
    case "synthetic album": {
      const disc = albumClients(f.root);
      const services = { itemServices:disc.services };
      const ctx = { ...caller, ...services };
      const request = await executeMethod(itemsRouter.routes.request, ctx, album);
      await finish(services, request.jobId!);
      const upgrade = await executeMethod(itemsRouter.routes.upgrade, ctx, { requestId:request.requestId });
      return { services, records:disc.records, requestId:request.requestId, job:upgrade.jobId!, items:itemIds, nativeId:offer("remaster").transfer.nativeId, root:f.root,
        replacement:itemIds.map(() => Buffer.alloc(disc.disc("remaster").sizeBytes,"remaster")) };
    }
    case "movie": {
      const movie = createFixtureMovieServices(settings.movies.managedRoot);
      const services = { movieServices:movie.services };
      const ctx = { ...caller, ...services };
      movie.addOffer("original", 1280);
      const { request } = await executeMethod(moviesRouter.routes.request, ctx, { tmdbId:fixtureMovie.tmdbId });
      await finish(services, request.job!.id);
      const nativeId = movie.addOffer("replacement", 1920).infoHash!;
      const upgrade = await executeMethod(movieRequestsRouter.routes.checkUpgrade, ctx, { requestId:request.id });
      return { services, job:upgrade.request.job!.id, items:["movie:" + request.targetId], nativeId, root:f.contentRoot,
        replacement:[Buffer.from("synthetic movie bytes replacement")] };
    }
    case "TV pack": {
      const root = settings.tv.managedRoot = join(f.root, "tv");
      settings.tv.plexViewPath = "/fixture/tv";
      repo.updateSettings(settings);
      const entry = { ...catalog(), key:"tvdb:307375", tmdbId:4294 };
      entry.episodes = entry.episodes.slice(0, 2).map((ep,i) => ({ ...ep, airDate:"2019-01-01",
        numbering:[{ scheme:"tvdb:aired", season:2, episode:i+1, absolute:i+13, source:"explicit-fixture" }] }));
      const request = repo.tv.requestSeasons(f.user.id, entry, settings.movies.qualityPolicy, [2]);
      const tv = fixtureServices(root);
      const services: Partial<WorkerContext> = { tvServices:tv.services,
        tvFeedMatcher:async () => [{ targetId:request.targetId, releaseIndexes:[0], reason:"Whole season" }] };
      const bytes = [Buffer.alloc(2 * fixturePieceBytes, 49), Buffer.alloc(fixturePieceBytes, 50)];
      for (const [i,ep] of entry.episodes.entries()) {
        tv.clearOffers();
        tv.addPack("single-" + i, [ep.key], { bytes:[bytes[i]!] });
        const work = queueTvAcquisition(repo, request.requestId, "initial", [request.episodeIds[i]!]);
        await finish(services, work.acquisition.job_id!);
      }
      repo.setJsonState(TV_SEASON_PACK_PROMOTION_PILOT, [request.targetId]);
      tv.services.seasonCatalog = { resolve:async () => structuredClone(entry) };
      Object.assign(tv.services.client.capabilities, { canonicalDownloads:true, recheck:true });
      const replacement = [bytes[0]!, Buffer.alloc(fixturePieceBytes, 66)];
      const pack = tv.addPack("replacement", entry.episodes.map(ep => ep.key), { bytes:replacement, reuse:true });
      const probe = tv.services.probe;
      tv.services.probe = async file => {
        const result = await probe(file);
        for (const stream of result.streams)
          if (stream.codec_type === "video" && file.endsWith("episode-2.mkv"))
            Object.assign(stream, { width:1920, height:1080 });
        return result;
      };
      const offer = { mediaType:"tv" as const, provider:pack.provider, guid:"replacement",
        title:"Anime Work Two S02 WEB", url:pack.url, infoHash:pack.infoHash, sizeBytes:pack.sizeBytes,
        seeders:3, leechers:null, raw:{} };
      Object.assign(pack, releaseOfferFromResult(offer));
      const now = new Date().toISOString();
      repo.releaseInbox.ensureFeed("season", pack.provider, "tv", now);
      const releaseIds = repo.releaseInbox.ingest("season", [offer], now);
      await finish(services, repo.createJob({ type:"tv_feed_match", payload:{ releaseIds } }).id);
      const upgrade = repo.tv.acquisitions(request.targetId).find(a => a.reason === "upgrade")!;
      return { services, job:upgrade.job_id!, items:request.episodeIds.map(id => "tv:" + request.targetId + ":" + id),
        nativeId:pack.infoHash!, root:join(root,"objects"), replacement };
    }
    case "book": {
      settings.libraryRoot = join(f.root,"books");
      settings.agents.apiKey = "fixture";
      repo.updateSettings(settings);
      const bookId = repo.catalog.createBook({ title:"Piranesi", author:"Susanna Clarke", addedByUserId:f.user.id }).id;
      const contents: Record<string, Record<string, Buffer>> = {};
      const now = new Date().toISOString();
      repo.releaseInbox.ensureFeed("books","Fixture","ebook",now);
      const releases = ["original","illustrated"].map(guid => {
        const name = guid + ".pdf";
        const bytes = Buffer.from("%PDF-1.4\nPiranesi " + guid);
        const torrentBytes = bookTorrentMetainfo(name, bytes);
        const infoHash = infoHashFromTorrentBytes(torrentBytes);
        contents[infoHash] = { [name]:bytes };
        const source = { provider:"Fixture", providerGuid:guid, url:"https://fixture.invalid/" + guid, infoHash };
        repo.registrationCache.put({ ...source, key:torrentCacheKeyFor(source), torrentBytes });
        const offer = { ...source, guid, title:"Piranesi Susanna Clarke English " + guid + " PDF",
          mediaType:"ebook" as const, sizeBytes:bytes.length, seeders:5, leechers:0, raw:{} };
        return { infoHash, bytes, ids:repo.releaseInbox.ingest("books",[offer],now) };
      });
      const selection = { selections:[{ parts:[0] }], confidence:1, reason:"Complete English edition" };
      const inspect = { selectedIndices:[0], confidence:1, reason:"Complete PDF" };
      const better = { requirements:{ work:"compatible", language:"compatible", translation:"compatible",
        narration:"compatible", abridgement:"compatible", edition:"compatible" },
        improvement:"better", reason:"Same text with illustrations" };
      const services = { bookTorrentClient:new FakeBookTorrentClient(settings.libraryRoot,{ contents, completeAfterPolls:1 }),
        modelProvider:model([selection,inspect,selection,better,inspect,...(interruptPublication ? [inspect] : []),better]).provider };
      const enqueue = (index:number) => repo.createJob({ type:"acquire", bookId, payload:{ bookId,
        media:["ebook"], feedCandidateIds:releases[index]!.ids, considerUpgrade:index === 1 } }).id;
      const first = enqueue(0);
      await dispatchUntil(f, services, () => repo.getJobStatus(first) === "succeeded" && !!repo.assets.editions(bookId).ebook);
      return { services, job:enqueue(1), items:["ebook:" + bookId], nativeId:releases[1]!.infoHash,
        root:settings.libraryRoot, replacement:[releases[1]!.bytes] };
    }
  }
}
