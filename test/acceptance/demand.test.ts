import { operationRow } from "../fixtures/operation-row";
import { forRequestTvSelection, forScreenWithdrawal } from "../fixtures/inputs";
import { expect, spyOn, test } from "bun:test";
import { requesterCount } from "@podible/engine/demand";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import type { SeerrTvRequest } from "../../src/tv/upstream";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { requestTvSelection } from "../../src/tv/service";
import { join } from "node:path";
import { stat } from "node:fs/promises";
import { movieLibrary } from "../fixtures/movie-library";
import { fixtureMovie } from "../fixtures/movie-services";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { moviesRouter } from "../../src/rpc/movies-router";
import { pendingDeliveries, addressFor } from "../fixtures/notifications";

test("last withdrawal leaves a running download to finish silently across restart", async () => {
  const s = await movieLibrary();
  try {
    using ports = s.providers();
    const settings = s.repo.settings.ensureSettings();
    settings.notifications.delivery = "live";
    settings.notifications.email = {...settings.notifications.email,host:"smtp.example.test",
      from:"podible@example.test",recipients:s.user.id+"="+addressFor(s.user)};
    s.repo.settings.updateSettings(settings);
    const offer = s.fixture.addOffer("in-progress",1920,true);
    const {client} = s.fixture.services;
    s.enqueue();
    expect(await operationDispatcher(s.context)()).toBe(true);
    const ref = s.fixture.downloads.get(offer.infoHash!)!.ref;
    expect((await client.inspect(ref)).state).toBe("downloading");
    withdrawMediaRequest(forScreenWithdrawal(s.repo),"movies",s.request.requestId);
    using db = openDatabase(join(s.root,"app.sqlite"));
    const repo = testStores(db);
    const step = operationDispatcher({...s.context,db: repo.db,getSettings:()=>repo.settings.ensureSettings()});
    expect(await step()).toBe(true);
    expect((await client.inspect(ref)).state).toBe("downloading");
    s.fixture.addOffer("in-progress",1920,false);
    expect((await client.inspect(ref)).state).toBe("seeding");
    const file = (await client.files(ref))[0]!.path;
    repo.operations.signalTransfers();
    repo.jobs.schedule({type:"movie_reconcile"});
    expect(await step()).toBe(true);
    expect((await stat(file)).size).toBeGreaterThan(0);
    expect(repo.movies.torrent(ref.clientId,ref.nativeId)).not.toBeNull();
    expect(repo.movies.target(s.request.targetId)?.active_version_id).toBeNull();
    expect(pendingDeliveries(db)).toEqual([]);
    expect(s.fixture.stats).toMatchObject({searches:1,snatches:1,removals:0,quiesces:0});
  } finally {await s.close();}
});

test("a new viewer inherits a running download after final withdrawal and restart without another search or client command", async () => {
  const s = await movieLibrary();
  try {
    using ports = s.providers();
    const { client } = s.fixture.services;
    using add = spyOn(client, "ensureAdded");
    using resume = spyOn(client, "resume");
    const offer = s.fixture.addOffer("in-progress", 1920, true);
    s.enqueue();
    expect(await operationDispatcher(s.context)()).toBe(true);
    const { ref } = s.fixture.downloads.get(offer.infoHash!)!;
    expect((await client.inspect(ref)).state).toBe("downloading");
    withdrawMediaRequest(forScreenWithdrawal(s.repo), "movies", s.request.requestId);
    s.fixture.clearOffers();

    using db = openDatabase(join(s.root, "app.sqlite"));
    const repo = testStores(db);
    const tick = operationDispatcher({ ...s.context, db, getSettings: () => repo.settings.ensureSettings() });
    const viewer = rpcContext(repo, rpcToken(repo, "reader"), { movieServices: s.fixture.services });
    const { request } = await viewer.execute(moviesRouter.routes.request, { tmdbId: fixtureMovie.tmdbId });
    expect(request.targetId).toBe(s.request.targetId);
    expect(request.id).not.toBe(s.request.requestId);
    const before = s.fixture.downloads.get(ref.nativeId)!.polls;
    for (let i = 0; i < 5 && s.fixture.downloads.get(ref.nativeId)!.polls === before; i++)
      if (!await tick()) break;
    expect(s.fixture.downloads.get(ref.nativeId)!.polls).toBeGreaterThan(before);
    expect(repo.movies.target(request.targetId)?.active_version_id).toBeNull();

    // Finish the original transfer. The indexer no longer lists it.
    s.fixture.addOffer("in-progress", 1920, false);
    s.fixture.clearOffers();
    repo.operations.signalTransfers();
    for (let i = 0; i < 5 && !repo.movies.target(request.targetId)?.active_version_id; i++)
      if (!await tick()) break;
    expect(repo.movies.target(request.targetId)?.active_version_id).toBeNumber();
    expect(repo.movies.requestById(s.request.requestId)?.withdrawn_at).toBeString();
    expect(repo.movies.requestById(request.id)?.withdrawn_at).toBeNull();
    expect(s.fixture.stats).toMatchObject({ searches: 1, snatches: 1, removals: 0, quiesces: 0, scans: 1 });
    expect(add).toHaveBeenCalledTimes(1);
    expect(resume).toHaveBeenCalledTimes(1);
  } finally { await s.close(); }
});

test("Direct and synced seasons survive a partial sync and either withdrawal counts the viewer once", async () => {
  for (const remove of ["direct","seerr"]) {
    using db = openDatabase(":memory:");
    const repo = testStores(db);
    const settings = repo.settings.ensureSettings();
    settings.movies.seerr = {url:"https://fixture.invalid",apiKey:"fixture",pollIntervalMinutes:1};
    repo.settings.updateSettings(settings);
    const user = repo.identity.upsertUser({provider:"plex",providerUserId:"42",username:"viewer"});
    const fixture = fixtureTvCatalog();
    const entry = fixture.entry();
    // Keep the work upcoming so the real dispatcher only needs the sync adapter.
    for (const episode of entry.episodes) episode.airDate = "2099-01-01";
    fixture.setEntry(entry);
    const direct = await requestTvSelection(forRequestTvSelection(repo),fixture.catalog,user.id,{tmdbId:70,seasonNumbers:[1]});
    const date = new Date().toISOString();
    const source = (id:number):SeerrTvRequest => ({
      id,type:"tv",status:2,is4k:false,createdAt:date,updatedAt:date,
      media:{tmdbId:70,tvdbId:700},requestedBy:{id:7,plexId:42},seasons:[{seasonNumber:1,status:2}],
    });
    let outage = true;
    const tick = operationDispatcher({db: repo.db,getSettings:()=>repo.settings.ensureSettings(),onLog(){},tvSyncServices:{
      source:{latest:async()=>null,changes:async()=>({requests:[source(1),source(2)],through:date}),
        request:async id=>source(id)},
      catalog:{async resolveSeerr(request) {
        if (request.id === 2 && outage) throw new Error("Catalog interrupted");
        return entry;
      }},
      async enrich(){throw new Error("Unexpected enrichment");},
    }});
    const job = repo.jobs.schedule({type:"tv_sync",payload:{backfillRequestIds:[1,2]},maxAttempts:2});
    await expect(tick()).rejects.toThrow("Catalog interrupted");
    const claims = () => repo.tv.episodeClaims(direct.targetId,direct.episodeIds);
    expect(claims().map(c => c.source).sort()).toEqual(["direct","seerr"]);
    expect(requesterCount(claims())).toBe(1);
    expect(repo.tv.activeRequestCount(direct.targetId)).toBe(1);
    withdrawMediaRequest(forScreenWithdrawal(repo),"tv",claims().find(c => c.source === remove)!.requestId!);
    expect(claims().map(c => c.source)).toEqual([remove === "direct" ? "seerr" : "direct"]);
    outage = false;
    db.run("UPDATE operations SET due_ms=0 WHERE id=?",[operationRow(repo.db, job.id)!.id]);
    expect(await tick()).toBe(true);
    expect(repo.jobs.getJobStatus(job.id)).toBe("succeeded");
    expect(claims()).toHaveLength(2);
    expect(requesterCount(claims())).toBe(1);
    for (const id of direct.episodeIds) expect(repo.tv.episodeClaims(direct.targetId,[id])).toEqual(claims());
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  }
});
