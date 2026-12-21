import { forTvAdmission } from "../fixtures/inputs";
import { test, expect } from "bun:test";
import { promises as fs } from "node:fs";
import { join } from "node:path";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { queueTvSeasons } from "../../src/tv/acquisition-input";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { movieLibrary } from "../fixtures/movie-library";
import { catalog, fixtureServices } from "../fixtures/tv-services";
import { threeVolumes } from "../fixtures/three-volumes";
import { album, albumClients } from "../fixtures/album";

test("a completed torrent with a short file or substituted path cannot publish in any family", async () => {
  for (const problem of ["short","symlink"]) {
    const damage = async (file:string) => {
      if (problem === "short") return fs.truncate(file,1);
      await fs.rename(file,file+".outside");
      await fs.symlink(file+".outside",file);
    };
    const movie = await movieLibrary();
    try {
      const offer = movie.fixture.addOffer("initial",1920);
      const client = movie.fixture.services.client;
      const files = client.files.bind(client);
      let changed = false;
      client.files = async ref => {
        const list = await files(ref);
        if (!changed) { await damage(list[0]!.path); changed = true; }
        return list;
      };
      movie.enqueue();
      const tick = operationDispatcher(movie.context);
      await tick();
      movie.repo.operations.signalTransfers("torrent:"+offer.infoHash);
      await expect(tick()).rejects.toThrow("declared canonical regular object");
      expect(changed).toBe(true);
      expect(movie.repo.movies.target(movie.request.targetId)?.active_version_id).toBeNull();
    } finally { await movie.close(); }

    using f = threeVolumes();
    await f.one(0,"manual");
    f.complete(0);
    await damage(f.client.records.get(f.hashes[0]!)!.files[0]!.path);
    f.reopen();
    await expect(f.tick()).rejects.toThrow("declared canonical regular object");
    expect(f.db.query("SELECT * FROM lifecycle_version_files").all()).toEqual([]);
    expect(f.db.query("SELECT * FROM lifecycle_publications").all()).toEqual([]);

    using series = threeVolumes();
    const root = join(series.root,"tv");
    const tv = fixtureServices(root);
    series.settings.tv = {...series.settings.tv,managedRoot:root,plexViewPath:"/data/views/plex/tv"};
    series.repo.settings.updateSettings(series.settings);
    const entry = catalog(), keys = entry.episodes.slice(0,2).map(e=>e.key);
    tv.addPack("season",keys);
    const files = tv.services.client.files.bind(tv.services.client);
    let changed = false;
    tv.services.client.files = async ref => {
      const members = await files(ref);
      if (!changed) { await damage(members[0]!.path); changed = true; }
      return members;
    };
    const request = series.repo.tv.request(series.reader.id,entry,defaultVideoQualityPolicy,keys);
    queueTvSeasons(forTvAdmission(series.repo),request.requestId);
    const tick = operationDispatcher({db: series.repo.db,getSettings:()=>series.settings,tvServices:tv.services});
    await expect(tick()).rejects.toThrow("declared canonical regular object");
    expect(changed).toBe(true);
    expect(series.db.query("SELECT id FROM lifecycle_versions").all()).toEqual([]);

    using music = threeVolumes();
    const disc = albumClients(music.root);
    const family = disc.services.families[0]!;
    music.repo.itemJobs.request(music.reader.id,album.family,await family.resolve(album.catalogId));
    const members = disc.services.client.files;
    let damaged = false;
    disc.services.client.files = async ref => {
      const list = await members(ref);
      if (!damaged) { await damage(await fs.realpath(list[0]!.path)); damaged = true; }
      return list;
    };
    const acquire = operationDispatcher({db: music.repo.db,getSettings:()=>music.settings,itemServices:disc.services});
    await expect(acquire()).rejects.toThrow("declared canonical regular object");
    expect(damaged).toBe(true);
    expect(disc.published.size).toBe(0);
    expect(music.db.query("SELECT id FROM lifecycle_files").all()).toEqual([]);
    expect(music.db.query("SELECT id FROM lifecycle_versions").all()).toEqual([]);
  }
});
