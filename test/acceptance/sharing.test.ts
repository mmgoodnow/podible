import { expect, spyOn, test } from "bun:test";
import { join } from "node:path";
import { hashSessionToken } from "../../src/auth";
import type { BooksRepo } from "../../src/repo";
import { executeMethod } from "../../src/rpc/framework";
import { moviesRouter } from "../../src/rpc/movies-router";
import { createTvRouter } from "../../src/rpc/tv-router";
import { bookWebRouter } from "../../src/rpc/book-web-router";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie,createFixtureMovieServices } from "../fixtures/movie-services";
import { fixtureServices } from "../fixtures/tv-services";
import { fixtureTvCatalog } from "../fixtures/tv-catalog";
import { fixture as audio, matching, releases } from "../fixtures/audio-editions";
import { addressFor, drainDeliveries } from "../fixtures/notifications";
import { threeVolumes } from "../fixtures/three-volumes";
import { promises as fs } from "node:fs";

function viewers(repo:BooksRepo) {
  const users=["alice","bob"].map(name=>repo.identity.upsertUser({provider:"local",providerUserId:name,username:name}));
  const settings=repo.getSettings();
  settings.notifications.delivery="live";
  settings.notifications.email={...settings.notifications.email,host:"smtp.example.test",from:"podible@example.test",
    recipients:users.map(u=>u.id+"="+addressFor(u)).join("\n")};
  repo.updateSettings(settings);
  const callers=users.map(user=>{
    const key=hashSessionToken(user.username);
    repo.identity.createSession(user.id,key,null,"browser");
    return {repo,request:new Request("https://fixture.invalid/rpc"),startTime:Date.now(),
      session:repo.identity.getSessionByTokenHash(key)};
  });
  return {requests:[...callers,callers[0]!],async verify(store:BooksRepo){
    const {emails}=await drainDeliveries(store,2);
    expect(emails.flatMap(e=>e.to).sort()).toEqual(users.map(addressFor).sort());
  }};
}

test("two readers and a simultaneous repeat share one recording and receive one notice each",async()=>{
  const f=await audio(prompt=>matching(prompt,"narrated",[releases[2]!.title]));
  try {
    const {requests,verify}=viewers(f.repo);
    const result=await Promise.all(requests.map(ctx=>executeMethod(bookWebRouter.routes.requestAudioEdition,
      ctx,{...f.params,edition:"narrated"})));
    expect(new Set(result.map(r=>r.jobId)).size).toBe(1);
    await f.observing(result[0]!.jobId!);
    await f.complete("reading");
    await f.until(async()=> (await f.status("narrated")).status==="ready");
    await f.until(()=>f.repo.getJobStatus(result[0]!.jobId!)==="succeeded");
    expect(f.torrentClient.adds).toHaveLength(1);
    expect(f.repo.catalog.claims(f.repo.catalog.getBook(f.book.id)!)).toHaveLength(2);
    await verify(f.repo);
  } finally {await f.close();}
},15000);

test("reader restart before and after publishing keeps one playable file and version",async()=>{
  using f=threeVolumes();
  await f.one(0,"manual");
  f.complete(0);
  const tick=()=>{
    f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[f.op(0).id]);
    return f.tick();
  };
  const access=fs.access.bind(fs);
  const interrupt=spyOn(fs,"access").mockImplementation(async(file,mode)=>{
    if(String(file).startsWith(f.root) && mode===fs.constants.R_OK) throw new Error("lost reader verification");
    return access(file,mode);
  });
  try {await expect(tick()).rejects.toThrow("lost reader verification");}
  finally {interrupt.mockRestore();}
  expect(f.repo.assets.editions(f.book.id).ebook).toBeFalsy();
  f.reopen();
  f.db.run(`CREATE TEMP TRIGGER lost_finish BEFORE UPDATE OF status ON operations
    WHEN NEW.status='done' AND NEW.kind='download' BEGIN SELECT RAISE(ABORT,'lost finish'); END`);
  await expect(tick()).rejects.toThrow("lost finish");
  const selected=()=>f.repo.assets.editions(f.book.id).ebook;
  const copy=selected();
  expect(copy).toBeTruthy();
  f.reopen();
  await tick();
  expect(f.op(0).status).toBe("done");
  expect(selected()).toEqual(copy);
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(1);
  expect(f.client.adds).toHaveLength(1);
});

for (const media of ["movie","tv"] as const) test(media+" viewers share a download and notices survive a lost completion",async()=>{
  await using f=await fixture();
  const root=join(f.root,"tv");
  f.settings.tv.managedRoot=root;
  f.settings.tv.plexViewPath="/fixture/tv";
  f.repo.updateSettings(f.settings);
  const {requests,verify}=viewers(f.repo);
  const tv=fixtureServices(root),movie=createFixtureMovieServices(f.settings.movies.managedRoot);
  const route=createTvRouter(fixtureTvCatalog()).routes.request;
  const hash=media==="movie"?movie.addOffer("film",1920).infoHash:tv.addRelease("pilot",["tvdb:7001"]).infoHash;
  const ids=await Promise.all(requests.map(async ctx=>media==="movie"
    ? (await executeMethod(moviesRouter.routes.request,{...ctx,movieServices:movie.services},{tmdbId:fixtureMovie.tmdbId})).request.id
    : (await executeMethod(route,ctx,{tmdbId:70,seasonNumbers:[1]})).request.requestId));
  expect(new Set(ids).size).toBe(2);
  expect(ids[0]).toBe(ids[2]);
  const jobs=f.repo.listJobsByType(media==="movie"?"movie_acquire":"tv_acquire");
  expect(jobs).toHaveLength(1);
  const job=jobs[0]!.id;
  const run=f.repo.getJobExecution(job)!.run_id;
  const tick=async()=>{
    f.repo.operations.signalTransfers("torrent:"+hash);
    f.db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
    return operationDispatcher({...f.context,movieServices:movie.services,tvServices:tv.services})();
  };
  const selected=()=>f.db.query("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active'").values();
  const library=media==="movie"?movie.services.library:tv.services.library;
  const confirm=library.verify;
  library.verify=async()=>{throw new Error("lost Plex verification");};
  const drive=async()=>{for(let i=0;i<12;i++) await tick();};
  await expect(drive()).rejects.toThrow("lost Plex verification");
  expect(selected()).toEqual([]);
  await drainDeliveries(f.repo,0);
  library.verify=confirm;
  await f.reopen();
  f.db.run(`CREATE TEMP TRIGGER lost_finish BEFORE UPDATE OF status ON operations
    WHEN NEW.status='done' AND NEW.kind='${jobs[0]!.type}' BEGIN SELECT RAISE(ABORT,'lost finish'); END`);
  await expect(drive()).rejects.toThrow("lost finish");
  const before=selected();
  expect(before).toHaveLength(1);
  await f.reopen();
  await tick();
  expect(f.repo.getJobStatus(job)).toBe("succeeded");
  expect(selected()).toEqual(before);
  expect(media==="movie"?movie.stats.snatches:tv.sourceAdds).toBe(1);
  await verify(f.repo);
});
