import { expect, test } from "bun:test";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { currentEffects, StepDeadlineError } from "../../src/runtime/execution-effects";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { movieLibrary } from "../fixtures/movie-library";

test("A timed out add stays fenced until exit and a parked Plex verification frees every writer slot", async () => {
  const s = await movieLibrary();
  const deadline = Promise.withResolvers<unknown>();
  const release = Promise.withResolvers<void>();
  try {
    const {repo,fixture,context,db} = s;
    fixture.addOffer("timeout",1280);
    const movie = s.enqueue("initial",2).job_id!;
    const id = repo.jobs.getJobExecution(movie)!.run_id;
    const client = fixture.services.client;
    const add = client.ensureAdded;
    let calls = 0;
    client.ensureAdded = async input => {
      calls++;
      const ref = await add(input);
      const {signal} = currentEffects()!;
      signal.throwIfAborted();
      signal.addEventListener("abort", () => deadline.resolve(signal.reason), {once:true});
      await release.promise;
      return ref;
    };
    const tick = operationDispatcher(context,{leaseMs:1000,stallMs:2000});
    const pending = tick().catch(error => error);
    using other = openDatabase(path.join(s.root,"app.sqlite"));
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
    expect(repo.movies.downloads(s.request.targetId)).toHaveLength(0);
    expect(await resume()).toBe(false);
    fixture.setPlexVerified(false);
    fixture.services.timing = {...fixture.services.timing,plexAttempts:10,plexRetryMs:5000};
    for (let turn=0;turn<8 && repo.operations.get(id)?.stage !== "verify-publication";turn++) {
      db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
      expect(await resume()).toBe(true);
    }
    expect(repo.operations.get(id)).toMatchObject({status:"waiting",stage:"verify-publication"});
    expect(fixture.stats.snatches).toBe(1);
    expect(fixture.stats.searches).toBe(1);
    expect(calls).toBe(1);
    const books = Array.from({length:5},(_,i) => {
      const bookId = repo.catalog.createBook({title:"Volume "+i,author:"Example"}).id;
      // Bad identity must hit the retry limit, but only once storage recovers.
      return repo.jobs.createJob({type:"acquire",bookId,payload:{bookId:bookId+1},maxAttempts:2});
    });
    const probe = Promise.withResolvers<void>();
    const admit = operationDispatcher(context,{async observeDisk(){
      await probe.promise;
      throw new Error("Disk unavailable");
    }});
    const runs = books.map(() => admit().catch(error => error));
    try {
      expect(books.filter(job => repo.jobs.getJobStatus(job.id)==="running")).toHaveLength(4);
      expect(await runs[4]).toBe(false);
    } finally {
      probe.resolve();
      await Promise.all(runs);
    }
    expect(await admit()).toBe(true);
    for (const job of books) {
      const run = repo.jobs.getJobExecution(job.id)!.run_id;
      expect(repo.operations.get(run)).toMatchObject({status:"waiting",failures:0});
      db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
      await expect(resume()).rejects.toThrow("Book request changed");
      expect(repo.operations.get(run)).toMatchObject({status:"ready",failures:1});
      db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
      await expect(resume()).rejects.toThrow("Book request changed");
      expect(repo.operations.get(run)).toMatchObject({status:"failed",failures:2});
    }
    fixture.setPlexVerified(true);
    db.run("UPDATE operations SET due_ms=0 WHERE id=?", [id]);
    expect(await resume()).toBe(true);
    expect(repo.jobs.getJobStatus(movie)).toBe("succeeded");
    expect(repo.movies.downloads(s.request.targetId)).toHaveLength(1);
    expect(await resume()).toBe(false);
  } finally {
    release.resolve();
    await s.close();
  }
}, 12_000);
