import { expect, spyOn } from "bun:test";
import { join } from "node:path";
import { ProviderFailure } from "@podible/application/providers";
import { admitBookFormats } from "../../src/library/service";
import { moviesRouter } from "../../src/rpc/movies-router";
import { tvRouter } from "../../src/rpc/tv-router";
import * as lifecycle from "../../src/worker/lifecycle/providers";
import { bookProviders, bookTorrent } from "./book-providers";
import { forBookAdmission } from "./inputs";
import { bookClient } from "./journeys";
import { createFixtureMovieServices, fixtureMovie } from "./movie-services";
import { orderedAudio, tone } from "./ordered-journey";
import type { fixture } from "./pressure";
import { rpcContext, rpcToken } from "./rpc";
import { fixtureTvCatalog } from "./tv-catalog";
import { fixtureServices } from "./tv-services";

type Host = Awaited<ReturnType<typeof fixture>>;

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
  const bind = (io: ReturnType<typeof bookProviders>) => () =>
    spyOn(lifecycle,"providers").mockImplementation((...args) => {
      const provider = io.provider(...args);
      return {...provider,search:async (...args) => {
        const batch=await provider.search(...args);
        return {...batch,offers:available(batch.offers)};
      }};
    });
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
      const { request } = await rpcContext(repo, rpcToken(repo,f.user.id), services).execute(moviesRouter.routes.request, { tmdbId:fixtureMovie.tmdbId });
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
      const tv = fixtureServices(root, undefined, entry);
      const failed = tv.addRelease("stalled", keys, { stalled:true }).infoHash!;
      const bytes = keys.map(key => Buffer.from("backup episode " + key));
      const alternate = tv.addPack("backup", keys, { bytes }).infoHash;
      const search = tv.services.search;
      tv.services.search = async (...args) => {
        const batch = await search(...args);
        return {...batch,offers:available(batch.offers)};
      };
      const { request } = await rpcContext(repo, rpcToken(repo,f.user.id), { providers: { tv: catalog } }).execute(tvRouter.routes.request, { tmdbId:70, seasonNumbers:[1] });
      const items = repo.tv.wantedEpisodeIds(request.requestId).map(id => "tv:" + request.targetId + ":" + id);
      expect(items).toHaveLength(2);
      return { services:{ tvServices:tv.services }, failed, alternate, items, root:join(root,"objects"), bytes };
    }
    case "synthetic album": {
      const bytes = tone(2);
      const offers = [tone(1),bytes].map((payload,i) => {
        const title = "Sunburst Tracks 1-3 of 3 " + (i ? "backup" : "first");
        return bookTorrent(title+" M4B",title+".m4b",payload);
      });
      const { request, contents, io, services, items, root } = orderedAudio(f,() => offers);
      const failed = offers[0]!.infoHash, alternate = offers[1]!.infoHash;
      contents[alternate] = bytes;
      await request();
      return { services, failed, alternate, items, root, bytes:[bytes], bind:bind(io), io };
    }
    case "book": {
      settings.libraryRoot = join(f.root,"books");
      repo.settings.updateSettings(settings);
      const bookId = repo.catalog.createBook({ title:"Piranesi", author:"Susanna Clarke", addedByUserId:f.user.id }).id;
      repo.catalog.recordRequest(bookId,f.user.id);
      const payload = (name:string) => Buffer.from("%PDF-1.4\nPiranesi " + name);
      const offers = ["first","backup"].map(name => bookTorrent("Piranesi Susanna Clarke English " + name + " PDF",
        "Piranesi Susanna Clarke " + name + ".pdf",payload(name)));
      const failed = offers[0]!.infoHash, alternate = offers[1]!.infoHash;
      const client = bookClient(settings.libraryRoot,{[alternate]:payload("backup")});
      const io = bookProviders(client,() => offers);
      const { acquisitionId } = admitBookFormats(forBookAdmission(repo),bookId,["ebook"]);
      if (!acquisitionId) throw Error("No book acquisition admitted");
      return {services:{bookTorrentClient:client}, bind:bind(io), io,
        failed, alternate, items:["ebook:"+bookId], root:settings.libraryRoot, bytes:[payload("backup")] };
    }
  }
}
