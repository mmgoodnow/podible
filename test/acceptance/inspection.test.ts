import { videoClock, videoProviders } from "../fixtures/video-providers";
import { test, expect } from "bun:test";
import { promises as fs } from "node:fs";
import { join } from "node:path";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { movieLibrary } from "../fixtures/movie-library";
import { catalog, fixtureServices } from "../fixtures/tv-services";
import { threeVolumes } from "../fixtures/three-volumes";
import { albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { fixture } from "../fixtures/pressure";
import { scenario } from "../architecture/lifecycle-library";
import { external } from "../architecture/lifecycle-client";
import { managedPaths } from "../../src/media/managed-storage";

test("a completed torrent with a short file or substituted path cannot publish in any family", async () => {
  for (const problem of ["short","symlink"]) {
    const damage = async (file:string) => {
      if (problem === "short") return fs.truncate(file,1);
      await fs.rename(file,file+".outside");
      await fs.symlink(file+".outside",file);
    };
    const movie = await movieLibrary();
    try {
      using ports = movie.providers();
      using clock = videoClock(movie.db);
      movie.fixture.addOffer("initial",1920);
      const client = movie.fixture.services.client;
      const inspect = client.inspect;
      let changed = false;
      client.inspect = async (...args) => {
        const row = await inspect(...args);
        if (row.complete && !changed) { await damage((await client.files(row.ref))[0]!.path); changed = true; }
        return row;
      };
      movie.enqueue();
      const tick = operationDispatcher(movie.context);
      await tick();
      clock.advance();
      await expect(tick()).rejects.toThrow("File does not match approved path and size");
      expect(changed).toBe(true);
      expect(movie.repo.movies.target(movie.request.targetId)?.active_version_id).toBeNull();
    } finally { await movie.close(); }

    using f = threeVolumes();
    await f.one(0,"manual");
    f.complete(0);
    await damage(f.client.records.get(f.hashes[0]!)!.files[0]!.path);
    f.reopen();
    f.due(0);
    await expect(f.tick()).rejects.toThrow("File does not match approved path and size");
    expect(f.db.query("SELECT * FROM lifecycle_version_files").all()).toEqual([]);
    expect(f.db.query("SELECT * FROM lifecycle_publications").all()).toEqual([]);

    {
      using series = threeVolumes();
      const root = join(series.root,"tv");
      const tv = fixtureServices(root);
      using tvPorts = videoProviders({tv:tv.services,entry: () => series.repo.tv.entries()[0]!});
      series.settings.tv = {...series.settings.tv,managedRoot:root,plexViewPath:"/data/views/plex/tv"};
      series.repo.settings.updateSettings(series.settings);
      const entry = catalog(), keys = entry.episodes.slice(0,2).map(e=>e.key);
      tv.addPack("season",keys);
      const inspect = tv.services.client.inspect;
      let changed = false;
      tv.services.client.inspect = async (...args) => {
        const row = await inspect(...args);
        if (row.complete && !changed) { await damage((await tv.services.client.files(row.ref))[0]!.path); changed = true; }
        return row;
      };
      const request = series.repo.tv.request(series.reader.id,entry,defaultVideoQualityPolicy,keys);
      series.repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", seasons: true });
      const tick = operationDispatcher({db: series.repo.db,getSettings:()=>series.settings,tvServices:tv.services});
      await expect(tick()).rejects.toThrow("File does not match approved path and size");
      expect(changed).toBe(true);
      expect(series.db.query("SELECT id FROM lifecycle_versions").all()).toEqual([]);
    }

    await using music = await fixture();
    const app = await scenario(music, "damaged-ordered-file", true);
    await app.tones(1);
    const title = "Sunburst Live Tracks 1-3 of 3";
    const path = title + ".m4b";
    await app.present([{ media:"audio", title:title+" M4B", path, file:"part1.m4b" }]);
    await app.rpc("items.request",albumRequest);
    const {downloadRoot} = managedPaths("books",music.settings.libraryRoot);
    let damaged = false;
    using ports = external(music.root,"finish",client=>{
      const inspect = client.inspect.bind(client);
      client.inspect = async (...args) => {
        const row = await inspect(...args);
        if (row.complete && !damaged) {
          await damage(join(downloadRoot,row.location.relativePath,path));
          damaged = true;
        }
        return row;
      };
      return client;
    });
    const acquire = operationDispatcher({db:music.db,getSettings:()=>music.settings,lifecycleReaders:[albumRegistration]});
    await expect(acquire()).rejects.toThrow("File does not match approved path and size");
    expect(damaged).toBe(true);
    expect(app.count("accepted")).toBe(1);
    expect(app.active()).toEqual([]);
    expect(app.sql("SELECT id FROM lifecycle_files")).toEqual([]);
    expect(app.sql("SELECT id FROM lifecycle_versions")).toEqual([]);
  }
}, 20_000);
