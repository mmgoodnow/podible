import { rpcContext } from "../fixtures/rpc";
import { expect, spyOn, test } from "bun:test";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { mkdtemp,rm } from "node:fs/promises";
import { application } from "../fixtures/application";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { hashSessionToken } from "../../src/auth";
import { moviesRouter } from "../../src/rpc/movies-router";
import { tvRouter } from "../../src/rpc/tv-router";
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
      let repo=testStores(db);
      const settings=repo.settings.ensureSettings();
      settings.movies.managedRoot=join(root,"movies");
      settings.tv.managedRoot=join(root,"tv");
      repo.settings.updateSettings(settings);
      const key=hashSessionToken("reader");
      const user=repo.identity.upsertUser({provider:"local",providerUserId:"reader",username:"reader",isAdmin:false});
      repo.identity.createSession(user.id,key);
      const catalog = fixtureTvCatalog();
      const ctx = () => rpcContext(repo, "reader", {
        movieServices: createFixtureMovieServices(root).services, itemServices: orderedAlbum(root), providers: { tv: catalog },
      });
      const restart=()=>{
        db.close();
        db=openDatabase(path);
        repo=testStores(db);
      };
      const snapshot=()=>["lifecycle_requests","lifecycle_request_items","lifecycle_acquisitions","jobs","job_executions","operations"]
        .map(table=>db.query("SELECT count(*) FROM "+table).values()[0]![0]);
      const tv = tvRouter.routes.request;
      const commands=[
        async()=>{const r=await ctx().execute(libraryRouter.routes.create, {openLibraryKey});expect(new Set(r.acquisition_ids).size).toBe(2);expect(r.acquisition_ids).toContain(r.acquisition_id);return [r.book!.id,...r.acquisition_ids.sort()];},
        async()=>{const {request:r}=await ctx().execute(moviesRouter.routes.request, {tmdbId:fixtureMovie.tmdbId});return [r.id,r.acquisition!.id];},
        async()=>{const {request:r}=await ctx().execute(tv, {tmdbId:70,seasonNumbers:[1]});return [r.requestId];},
        async()=>{const r=await ctx().execute(itemsRouter.routes.request, album);return [r.requestId,r.acquisitionId];},
      ];
      for(const command of commands){
        const before=snapshot();
        db.exec(`CREATE TEMP TRIGGER lost_schedule BEFORE INSERT ON operations WHEN NEW.kind='acquisition'
          BEGIN SELECT RAISE(ABORT,'lost operation'); END`);
        await expect(command()).rejects.toThrow("lost operation");
        restart();
        expect(snapshot()).toEqual(before);
        const ids=await command();
        const committed=snapshot();
        const expected=command===commands[0]?2:1;
        expect(committed[2]).toBe(Number(before[2])+expected);
        expect(committed.slice(3,5)).toEqual(before.slice(3,5));
        expect(committed[5]).toBe(Number(before[5])+expected);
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
