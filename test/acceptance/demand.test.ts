import { expect, test } from "bun:test";
import { requesterCount } from "@podible/engine/demand";
import { openDatabase } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import type { SeerrTvRequest } from "../../src/tv/upstream";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { requestTvSelection } from "../../src/tv/service";

test("Direct and synced seasons survive a partial sync and either withdrawal counts the viewer once", async () => {
  for (const remove of ["direct","seerr"]) {
    using db = openDatabase(":memory:");
    const repo = new BooksRepo(db);
    const settings = repo.ensureSettings();
    settings.movies.seerr = {url:"https://fixture.invalid",apiKey:"fixture",pollIntervalMinutes:1};
    repo.updateSettings(settings);
    const user = repo.identity.upsertUser({provider:"plex",providerUserId:"42",username:"viewer"});
    const fixture = fixtureTvCatalog();
    const entry = fixture.entry();
    // Keep the work upcoming so the real dispatcher only needs the sync adapter.
    for (const episode of entry.episodes) episode.airDate = "2099-01-01";
    fixture.setEntry(entry);
    const direct = await requestTvSelection(repo,fixture.catalog,user.id,{tmdbId:70,seasonNumbers:[1]});
    const date = new Date().toISOString();
    const source = (id:number):SeerrTvRequest => ({
      id,type:"tv",status:2,is4k:false,createdAt:date,updatedAt:date,
      media:{tmdbId:70,tvdbId:700},requestedBy:{id:7,plexId:42},seasons:[{seasonNumber:1,status:2}],
    });
    let outage = true;
    const tick = operationDispatcher({repo,getSettings:()=>repo.getSettings(),onLog(){},tvSyncServices:{
      source:{latest:async()=>null,changes:async()=>({requests:[source(1),source(2)],through:date}),
        request:async id=>source(id)},
      catalog:{async resolveSeerr(request) {
        if (request.id === 2 && outage) throw new Error("Catalog interrupted");
        return entry;
      }},
      async enrich(){throw new Error("Unexpected enrichment");},
    }});
    const job = repo.createJob({type:"tv_sync",payload:{backfillRequestIds:[1,2]},maxAttempts:2});
    await expect(tick()).rejects.toThrow("Catalog interrupted");
    const claims = () => repo.tv.episodeClaims(direct.targetId,direct.episodeIds);
    expect(claims().map(c => c.source).sort()).toEqual(["direct","seerr"]);
    expect(requesterCount(claims())).toBe(1);
    expect(repo.tv.activeRequestCount(direct.targetId)).toBe(1);
    withdrawMediaRequest(repo,"tv",claims().find(c => c.source === remove)!.requestId!);
    expect(claims().map(c => c.source)).toEqual([remove === "direct" ? "seerr" : "direct"]);
    outage = false;
    db.run("UPDATE operations SET due_ms=0 WHERE id=?",[repo.getJobExecution(job.id)!.run_id]);
    expect(await tick()).toBe(true);
    expect(repo.getJobStatus(job.id)).toBe("succeeded");
    expect(claims()).toHaveLength(2);
    expect(requesterCount(claims())).toBe(1);
    for (const id of direct.episodeIds) expect(repo.tv.episodeClaims(direct.targetId,[id])).toEqual(claims());
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  }
});
