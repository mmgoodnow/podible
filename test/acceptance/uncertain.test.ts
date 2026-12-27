import { storedTvAttempt } from "../fixtures/jobs";
import { expect, test } from "bun:test";
import { join } from "node:path";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { movieLibrary } from "../fixtures/movie-library";
import { catalog, fixtureServices } from "../fixtures/tv-services";

test("a lost movie or season add waits for the original folder across restarts", async () => {
  for (const kind of ["movie","tv"]) {
    const s = await movieLibrary();
    try {
      const root = join(s.root,"tv");
      const tv = fixtureServices(root);
      const settings = s.repo.settings.ensureSettings();
      settings.tv = {...settings.tv,managedRoot:root,plexViewPath:"/data/views/plex/tv"};
      s.repo.settings.updateSettings(settings);
      const keys = ["tvdb:201","tvdb:202"];
      const offer = kind === "movie" ? s.fixture.addOffer("film",1280) : tv.addPack("season",keys);
      const job = kind === "movie" ? s.enqueue("initial",4).job_id! :
        storedTvAttempt(s.repo, s.repo.jobs.admit({
          kind: "tv", requestId: s.repo.tv.request(s.user.id, catalog(), defaultVideoQualityPolicy, keys).requestId,
          reason: "initial", seasons: true,
        }).all[0]!).acquisition.job_id!;
      const run = s.repo.jobs.getJobExecution(job)!.run_id;
      const {services,stats} = kind === "movie" ? s.fixture : tv;
      const {client} = services;
      const {ensureAdded,inspect} = client;
      let adds = 0;
      client.ensureAdded = async input => {
        adds++;
        expect((await ensureAdded(input)).nativeId).toBe(offer.infoHash!);
        throw new Error("Lost add reply");
      };
      const tick = async () => {
        using db = openDatabase(join(s.root,"app.sqlite"));
        const repo = testStores(db);
        db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
        return await operationDispatcher({...s.context,db: repo.db,getSettings:()=>repo.settings.ensureSettings(),tvServices:tv.services})();
      };
      await expect(tick()).rejects.toThrow("Lost add reply");
      const searches = stats.searches;
      const observed:string[] = [];
      client.inspect = async (ref,files) => {
        observed.push(ref.nativeId);
        const seen = await inspect(ref,files);
        return {...seen,location:{...seen.location,relativePath:"unrelated"}};
      };
      await expect(tick()).rejects.toThrow("Interrupted registration changed identity or layout");
      expect(observed).toEqual([offer.infoHash!]);
      expect(adds).toBe(1);
      client.inspect = inspect;
      for (let i=0;i<10 && s.repo.jobs.getJobStatus(job)!=="succeeded";i++) {
        s.repo.operations.signalTransfers();
        expect(await tick()).toBe(true);
      }
      expect(s.repo.jobs.getJobStatus(job)).toBe("succeeded");
      expect(stats.searches).toBe(searches);
      expect(adds).toBe(1);
    } finally { await s.close(); }
  }
});
