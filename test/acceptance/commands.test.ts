import { expect, spyOn, test } from "bun:test";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { mkdtemp,rm } from "node:fs/promises";
import { application } from "../fixtures/application";
import { openDatabase } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { hashSessionToken } from "../../src/auth";
import { executeMethod } from "../../src/rpc/framework";
import { moviesRouter } from "../../src/rpc/movies-router";
import { createTvRouter } from "../../src/rpc/tv-router";
import { libraryRouter } from "../../src/rpc/library-router";
import { itemsRouter } from "../../src/rpc/items-router";
import * as openlibrary from "../../src/library/openlibrary";
import * as hydration from "../../src/library/hydration";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { createFixtureMovieServices,fixtureMovie } from "../fixtures/movie-services";
import { orderedAlbum } from "../fixtures/ordered-album";
import { album } from "../fixtures/album";

test("fresh and converted libraries roll back unscheduled requests and replay committed requests once",async()=>{
  const openLibraryKey="/works/OL123W";
  using resolve=spyOn(openlibrary,"resolveOpenLibraryCandidate").mockResolvedValue({
    title:"Lost acknowledgement",author:"Reader",openLibraryKey,identifiers:{openlibrary:openLibraryKey},series:[],
  });
  using enrich=spyOn(hydration,"hydrateBookFromOpenLibrary").mockResolvedValue(false);
  for(const layout of ["fresh","converted"] as const) {
    const root=await mkdtemp(join(tmpdir(),"retry-command-"));
    const path=join(root,"store.sqlite");
    let db=application(path,layout);
    try {
      let repo=new BooksRepo(db);
      const settings=repo.getSettings();
      settings.movies.managedRoot=join(root,"movies");
      settings.tv.managedRoot=join(root,"tv");
      repo.updateSettings(settings);
      const key=hashSessionToken("reader");
      const user=repo.identity.upsertUser({provider:"local",providerUserId:"reader",username:"reader",isAdmin:false});
      repo.identity.createSession(user.id,key);
      const ctx=()=>({repo,startTime:Date.now(),session:repo.identity.getSessionByTokenHash(key),
        request:new Request("https://library.invalid/rpc"),movieServices:createFixtureMovieServices(root).services,
        itemServices:orderedAlbum(root)});
      const restart=()=>{
        db.close();
        db=openDatabase(path);
        repo=new BooksRepo(db);
      };
      const snapshot=()=>["lifecycle_requests","lifecycle_request_items","lifecycle_acquisitions","jobs","job_executions","operations"]
        .map(table=>db.query("SELECT count(*) FROM "+table).values()[0]![0]);
      const tv=createTvRouter(fixtureTvCatalog()).routes.request;
      const commands=[
        async()=>{const r=await executeMethod(libraryRouter.routes.create,ctx(),{openLibraryKey});expect(new Set(r.acquisition_job_ids).size).toBe(2);expect(r.acquisition_job_ids).toContain(r.acquisition_job_id);return [r.book!.id,...r.acquisition_job_ids.sort()];},
        async()=>{const {request:r}=await executeMethod(moviesRouter.routes.request,ctx(),{tmdbId:fixtureMovie.tmdbId});return [r.id,r.job!.id];},
        async()=>{const {request:r}=await executeMethod(tv,ctx(),{tmdbId:70,seasonNumbers:[1]});return [r.requestId];},
        async()=>{const r=await executeMethod(itemsRouter.routes.request,ctx(),album);return [r.requestId,r.jobId];},
      ];
      for(const command of commands){
        const before=snapshot();
        db.exec(`CREATE TEMP TRIGGER lost_job BEFORE INSERT ON job_executions
          BEGIN SELECT RAISE(ABORT,'lost job'); END`);
        await expect(command()).rejects.toThrow("lost job");
        restart();
        expect(snapshot()).toEqual(before);
        const ids=await command();
        const committed=snapshot();
        expect(committed[3]).toBe(Number(before[3])+(command===commands[0]?2:1));
        restart();
        expect(await command()).toEqual(ids);
        expect(snapshot()).toEqual(committed);
      }
      expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    } finally {
      db.close();
      await rm(root,{recursive:true,force:true});
    }
  }
});
