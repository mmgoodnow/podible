import { expect, setSystemTime, spyOn, test } from "bun:test";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { currentEffects, StepDeadlineError } from "../../src/runtime/execution-effects";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { fixture } from "../fixtures/pressure";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { scenario } from "../architecture/lifecycle-library";
import { external } from "../architecture/lifecycle-client";
import * as effects from "../../src/worker/lifecycle/effects";
import { probeVideo } from "../../src/media/probe-video";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";

test("A timed out add stays fenced until exit and a parked Plex verification frees every writer slot", async () => {
  await using f = await fixture();
  const {repo,db,root,settings} = f;
  const app = await scenario(f,"admission");
  const fixtureMovieHost = createFixtureMovieServices(settings.movies.managedRoot);
  fixtureMovieHost.services.probe = probeVideo;
  const context = {...f.context,movieServices:fixtureMovieHost.services};
  using offline = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network request"));
  using client = external(root,"finish");
  const {request} = await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
  const id = "acquisition:movie:"+request.acquisition.id;
  const deadline = Promise.withResolvers<unknown>();
  const release = Promise.withResolvers<void>();
  try {
    let publications = 0;
    const execute = effects.execute;
    using hold = spyOn(effects,"execute").mockImplementation(async (...args) => {
      const result = await execute(...args);
      if (args[0].kind === "publish") publications++;
      if (args[0].kind !== "add") return result;
      const {signal} = currentEffects()!;
      signal.throwIfAborted();
      signal.addEventListener("abort", () => deadline.resolve(signal.reason), {once:true});
      await release.promise;
      return result;
    });
    const tick = operationDispatcher(context,{leaseMs:1000,stallMs:2000});
    const pending = tick().catch(error => error);
    using other = openDatabase(path.join(root,"app.sqlite"));
    const second = testStores(other);
    const resume = operationDispatcher({...context,db: second.db,activeLocks:new Set()});
    const timeout = setTimeout(() => deadline.reject(new Error("Blocked add did not time out")), 8000);
    try {
      const reason = await Promise.race([deadline.promise,pending.then(result => {throw result;})]);
      expect(reason).toBeInstanceOf(StepDeadlineError);
      const held = second.operations.get(id)!;
      expect(held.status).toBe("running");
      expect(held.lease).not.toBeNull();
      // A renewal before the abort is not enough: the add still owns the writer after it times out.
      while (Date.now() <= held.due_ms) await Bun.sleep(Math.max(1,held.due_ms - Date.now() + 1));
      expect(Date.now()).toBeGreaterThan(held.due_ms);
      expect(await resume()).toBe(false);
      const renewed = second.operations.get(id)!;
      expect(renewed).toMatchObject({status:"running",lease:held.lease,failures:0});
      expect(renewed.due_ms).toBeGreaterThan(Date.now());
    } finally {
      clearTimeout(timeout);
      release.resolve();
    }
    expect(await pending).toBeInstanceOf(StepDeadlineError);
    expect(await pending).toBe(await deadline.promise);
    expect(repo.operations.get(id)).toMatchObject({status:"ready",failures:1});
    expect(app.active()).toEqual([]);
    expect(await resume()).toBe(false);
    fixtureMovieHost.setPlexVerified(false);
    for (let turn=0;turn<8 && repo.operations.get(id)?.status !== "waiting";turn++) {
      db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
      expect(await resume()).toBe(true);
    }
    expect(repo.operations.get(id)?.status).toBe("waiting");
    // The replacement worker has no trace recorder. Check the actual
    // publication call and the durable reason it yielded its writer slot.
    expect(publications).toBe(1);
    expect(JSON.parse(repo.operations.get(id)!.state_json!)).toMatchObject({wake:"publication-poll"});
    expect(app.count("add-request")).toBe(1);
    expect(app.count("search")).toBe(1);
    const slots = acquisitionWork.concurrency;
    const books = Array.from({length:slots+1},(_,i) => {
      const bookId = repo.catalog.createBook({title:"Volume "+i,author:"Example"}).id;
      repo.catalog.recordRequest(bookId,f.user.id);
      const {acquisition} = repo.jobs.admit({kind:"book",bookId,formats:["audio"]}).primary!;
      return "acquisition:"+acquisition.id;
    });
    const probe = Promise.withResolvers<void>();
    const admit = operationDispatcher(context,{async observeDisk(){
      await probe.promise;
      return {state:"known",availableBytes:0,totalBytes:100,device:"test",filesystem:"test",
        observedAt:new Date().toISOString(),reason:"test"};
    }});
    const runs = books.map(() => admit().catch(error => error));
    try {
      expect(books.filter(run => repo.operations.get(run)?.status==="running")).toHaveLength(slots);
      expect(await runs[slots]).toBe(false);
    } finally {
      probe.resolve();
      await Promise.all(runs);
    }
    expect(await admit()).toBe(true);
    for (const run of books)
      expect(repo.operations.get(run)).toMatchObject({status:"waiting",failures:0,lease:null});
    fixtureMovieHost.setPlexVerified(true);
    setSystemTime(repo.operations.get(id)!.due_ms+1);
    expect(await resume()).toBe(true);
    expect(repo.operations.get(id)?.status).toBe("done");
    expect(app.active()).toEqual(["movie:"+request.targetId]);
    expect(app.count("add-request")).toBe(1);
    expect(offline).not.toHaveBeenCalled();
    expect(await resume()).toBe(false);
  } finally {
    setSystemTime();
    release.resolve();
  }
}, 25_000);
