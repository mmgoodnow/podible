import { admitBookFormats } from "../../src/library/service";
import { forBookAdmission, forScreenWithdrawal } from "../fixtures/inputs";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { expect,test } from "bun:test";
import { link,unlink } from "node:fs/promises";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { addEdition,fixture } from "../fixtures/pressure";
import { moviesRouter } from "../../src/rpc/movies-router";
import { videoProviders, videoClock } from "../fixtures/video-providers";
import { createFixtureMovieServices } from "../fixtures/movie-services";
import { movieViewEntries } from "../../src/movies/publication";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { join } from "node:path";

test("withdrawal, hiding and deleting a movie leave the seed alone",async()=>{
  await using f = await fixture();
  const movie = await f.add(1);
  const view = join(f.roots.viewRoot,movieViewEntries(f.repo.movies,f.roots)[0]!.relativePath);
  const seed = await Bun.file(movie.seed).text();
  const {services:movieServices}=createFixtureMovieServices(f.settings.movies.managedRoot);
  const tick = ()=>operationDispatcher({...f.context,retentionAdapters:f.adapters,movieServices})();
  withdrawMediaRequest(forScreenWithdrawal(f.repo),"movies",movie.requested.requestId);
  await tick(); // reconcile the library after withdrawal
  expect(f.repo.movies.requestById(movie.requested.requestId)?.withdrawn_at).toBeTruthy();
  expect(await Bun.file(view).text()).toBe(seed);
  expect(await Bun.file(movie.canonical).text()).toBe(seed);
  const job=f.repo.jobs.schedule({type:"retention_cleanup",maxAttempts:1});
  f.adapters.afterCheckpoint=name=>{if(name==="view-retired") throw new Error("after hiding");};
  await expect(tick()).rejects.toThrow("after hiding");
  expect(await Bun.file(view).exists()).toBe(false);
  expect(await Bun.file(movie.canonical).text()).toBe(seed);
  expect(await Bun.file(movie.seed).text()).toBe(seed);
  await f.reopen();
  delete f.adapters.afterCheckpoint;
  f.repo.jobs.retry(job.id);
  await tick();
  expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  expect(await Bun.file(movie.canonical).exists()).toBe(false);
  expect(await Bun.file(movie.seed).text()).toBe(seed);
  expect(f.torrents.has(movie.hash)).toBe(true);
  expect(new Set(f.rpcCalls)).toEqual(new Set(["torrent-get"]));
});

test("repeated requests through the app restore a staged movie or acquire one missing copy",async()=>{
  for (const boundary of ["file-staged","file-unlinked","finished"]) {
    await using f = await fixture();
    const movie = await f.add(101);
    const services = createFixtureMovieServices(f.settings.movies.managedRoot);
    services.addOffer("replacement",1920,false,undefined,[movie.movie.title,movie.movie.year,"1080p WEB"].join(" "));
    using providers = videoProviders({ movie: services.services });
    using clock = videoClock(f.db);
    const tick = ()=>operationDispatcher({...f.context,retentionAdapters:f.adapters,movieServices:services.services})();
    let writer:number|undefined;
    async function request() {
      const token = rpcToken(f.repo, f.user.id);
      const rpc = () => rpcContext(f.repo, token, { movieServices: services.services })
        .execute(moviesRouter.routes.request, { tmdbId: 101 });
      const [a,b] = await Promise.all([rpc(),rpc()]);
      expect(a.request.id).toBe(movie.requested.requestId);
      writer=a.request.acquisition!.id;
      expect(b.request.acquisition!.id).toBe(writer);
    }
    f.adapters.afterCheckpoint=async name=>{if(name===boundary) await request();};
    const cleanup=f.repo.jobs.schedule({type:"retention_cleanup",maxAttempts:1});
    await tick();
    expect(f.repo.jobs.getJob(cleanup.id)?.status).toBe("succeeded");
    if(boundary==="finished") await request();
    await f.reopen();
    expect(writer).toBeDefined();
    const run = "acquisition:movie:" + writer;
    const operation = () => f.repo.operations.get(run);
    for(let i=0;i<10 && operation()?.status!=="done";i++) {
      clock.advance(f.db);
      await tick();
    }
    expect(operation()?.status,boundary+": "+operation()?.failure).toBe("done");
    const active=f.repo.movies.target(movie.requested.targetId)!.active_version_id;
    expect(active).not.toBeNull();
    expect(active===movie.versionId).toBe(boundary==="file-staged");
    expect(services.stats.snatches).toBe(boundary==="file-staged"?0:1);
    if (boundary === "file-staged") {
      expect(services.stats.searches).toBe(0);
      expect(f.db.query(`SELECT event ->> '$.restored[0].version', decision ->> '$.changes[#-1].acquisition.phase'
        FROM lifecycle_engine_events WHERE acquisition_id=? AND turn=0`).values("movie:" + writer))
        .toEqual([["movie:" + movie.versionId, "satisfied"]]);
    }
    expect(await Bun.file(movie.seed).exists()).toBe(true);
  }
});

test("pressure compares a book and a watched movie without dropping requests or seed files",async()=>{
  await using f = await fixture();
  const movie = await f.add(1,4,100);
  const {item,book,file,link:reader} = await addEdition(f);
  const run = async()=>{
    const job = f.repo.jobs.schedule({type:"retention_cleanup",maxAttempts:1});
    await operationDispatcher({...f.context,retentionAdapters:f.adapters})();
    expect(f.repo.jobs.getJob(job.id)?.status).toBe("succeeded");
  };
  const observe = f.adapters.observeDisk!;
  f.adapters.observeDisk = async root=>({...await observe(root),state:"unknown",availableBytes:null});
  await run();
  expect(await Bun.file(file).exists()).toBe(true);
  expect(await Bun.file(movie.canonical).exists()).toBe(true);
  f.adapters.observeDisk = observe;
  await run();
  expect(await Bun.file(file).exists()).toBe(false);
  expect(await Bun.file(reader).exists()).toBe(false);
  expect(await Bun.file(movie.canonical).exists()).toBe(true);
  expect(await Bun.file(movie.seed).exists()).toBe(true);
  const key = {namespace:"item",id:item};
  expect(f.repo.retention.get(key)?.desiredPresence).toBe("evicted");
  expect(f.repo.catalog.claims({id:book.id,addedAt:book.added_at})).toHaveLength(1);
  f.repo.catalog.recordRequest(book.id,f.user.id);
  expect(f.repo.retention.get(key)?.desiredPresence).toBe("present");
  expect(f.repo.retention.journal.selection(item)).toBeNull();
});

test("book grace, shared links and active work prevent cleanup",async()=>{
  await using f = await fixture();
  const {item,book,file} = await addEdition(f);
  const run = async()=>{
    const job = f.repo.jobs.schedule({type:"retention_cleanup",maxAttempts:1});
    await operationDispatcher({...f.context,retentionAdapters:f.adapters})();
    expect(f.repo.jobs.getJob(job.id)?.status).toBe("succeeded");
    expect(f.repo.retention.journal.selection(item)).not.toBeNull();
    expect(await Bun.file(file).exists()).toBe(true);
  };
  const later = f.adapters.now;
  f.adapters.now = Date.now;
  await run();
  f.adapters.now = later;
  await link(file,file+".shared");
  await run();
  await unlink(file+".shared");
  const job = f.repo.jobs.schedule({type:"retention_cleanup",maxAttempts:1});
  const observe = f.adapters.observeDisk!;
  let started = false;
  f.adapters.observeDisk = async root=>{
    if (!started) {
      const { acquisitionId } = admitBookFormats(forBookAdmission(f.repo),book.id,["ebook"],{priorFailure:true});
      expect(acquisitionId).toBeString();
      expect(f.repo.operations.get("acquisition:"+acquisitionId)).toMatchObject({kind:"acquisition",status:"ready"});
      expect(f.db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=? AND reserved=1")
        .values(acquisitionId)).toEqual([[item]]);
      started = true;
    }
    return observe(root);
  };
  await operationDispatcher({...f.context,retentionAdapters:f.adapters})();
  expect(started).toBe(true);
  expect(f.repo.jobs.getJob(job.id)?.status).toBe("succeeded");
  expect(await Bun.file(file).exists()).toBe(true);
});
