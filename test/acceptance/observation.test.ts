import { expect, spyOn, test } from "bun:test";
import { promises as fs } from "node:fs";
import { rename } from "node:fs/promises";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { movieLibrary } from "../fixtures/movie-library";

test("a stalled download survives outages and aliases, then finishes or yields to a reviewed backup", async () => {
  for (const backup of [false,true]) {
    const s = await movieLibrary();
    try {
      const first = s.fixture.addOffer("original",1920,true);
      const {services,stats} = s.fixture;
      const job = s.enqueue().job_id!;
      const run = s.repo.jobs.getJobExecution(job)!.run_id;
      let online = true;
      const turn = async () => {
        using db = openDatabase(join(s.root,"app.sqlite"));
        const repo = testStores(db);
        db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
        expect(await operationDispatcher({...s.context,db: repo.db,getSettings:()=>repo.settings.ensureSettings(),
          downloadNetworkAvailable:async()=>online})()).toBe(true);
        expect(repo.operations.get(run)?.failures).toBe(0);
      };
      await turn();
      const original = s.fixture.downloads.get(first.infoHash!)!;
      const alias = s.fixture.addOffer("mirror",1920);
      alias.infoHash = first.infoHash;
      online = false;
      original.polls += 600;
      await turn();
      expect(stats.searches).toBe(1);
      online = true;
      await turn();
      original.polls += 600;
      await turn();
      expect(s.repo.operations.get(run)).toMatchObject({status:"waiting",stage:"observe-transfer"});
      expect(s.db.query("SELECT 1 FROM lifecycle_events WHERE event='candidate-rejected'").all()).toEqual([]);
      expect(original.resumed).toBe(true);
      expect(stats).toMatchObject({quiesces:0,snatches:1,removals:0});

      const search = services.search;
      let requests = 0;
      services.search = async () => {
        requests++;
        return {offers:[],warnings:[],deferred:[{provider:"fixture",retryAt:new Date(Date.now()+3600_000).toISOString()}]};
      };
      original.polls += 600;
      await turn();
      original.polls += 600;
      await turn();
      expect(requests).toBe(1);
      services.search = search;
      if (backup) {
        s.fixture.addOffer("alternative",1280);
        original.polls += 3600;
        await turn();
        expect(stats.quiesces).toBe(1);
      } else {
        s.fixture.addOffer("original",1920,false);
      }
      await turn();
      expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBeGreaterThan(0);
      expect(stats.snatches).toBe(backup ? 2 : 1);
      expect(stats.removals).toBe(0);
    } finally { await s.close(); }
  }
});

test("full storage before and after torrent admission preserves the same selected release", async () => {
  const s = await movieLibrary();
  try {
    const only = s.fixture.addOffer("only",1920);
    const acquisition = s.enqueue();
    const run = s.repo.jobs.getJobExecution(acquisition.job_id!)!.run_id;
    const {client} = s.fixture.services;
    const add = client.ensureAdded;
    let calls = 0;
    client.ensureAdded = async input => {
      calls++;
      await add(input);
      throw Object.assign(new Error("Cannot save response"),{code:"ENOSPC"});
    };
    const turn = async () => {
      using db = openDatabase(join(s.root,"app.sqlite"));
      const repo = testStores(db);
      db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
      expect(await operationDispatcher({...s.context,db: repo.db,getSettings:()=>repo.settings.ensureSettings()})()).toBe(true);
      expect(repo.operations.get(run)?.failures).toBe(0);
      expect(db.query("SELECT * FROM lifecycle_events WHERE event='candidate-rejected'").all()).toEqual([]);
    };
    const volume = await fs.statfs(s.root,{bigint:true});
    const full = spyOn(fs,"statfs").mockResolvedValue({...volume,bavail:0n});
    try {
      await turn();
      await turn();
      expect(s.repo.operations.get(run)?.status).toBe("waiting");
      expect(calls).toBe(0);
    } finally { full.mockRestore(); }
    await turn();
    expect(calls).toBe(1);
    expect(s.repo.operations.get(run)?.status).toBe("waiting");
    expect(s.fixture.downloads.has(only.infoHash!)).toBe(true);
    await turn();
    await turn();
    expect(calls).toBe(1);
    expect(s.fixture.stats.searches).toBe(1);
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBeGreaterThan(0);
  } finally { await s.close(); }
});

test("a missed wake during a move survives storage pressure, verification and worker restarts", async () => {
  const s = await movieLibrary();
  try {
    const offer = s.fixture.addOffer("only",1920);
    const acquisition = s.enqueue();
    const run = s.repo.jobs.getJobExecution(acquisition.job_id!)!.run_id;
    const {client} = s.fixture.services;
    expect(await operationDispatcher(s.context)()).toBe(true);
    const ref = s.fixture.downloads.get(offer.infoHash!)!.ref;
    const finished = await client.inspect(ref);
    expect(finished.complete).toBe(true);
    const final = (await client.files(ref))[0]!.path;
    const partial = join(s.root,"incomplete");
    await rename(final,partial);
    let seen = finished;
    client.inspect = async requested => {
      expect(requested).toEqual(ref);
      return {...seen};
    };
    const turn = async () => {
      // No event is sent. Only the timer can resume the worker.
      using db = openDatabase(join(s.root,"app.sqlite"));
      const repo = testStores(db);
      db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
      expect(await operationDispatcher({...s.context,db: repo.db,getSettings:()=>repo.settings.ensureSettings(),
        downloadNetworkAvailable:async()=>true})()).toBe(true);
      return repo.operations.get(run)!;
    };
    for (const state of ["downloading","inactive","checking"] as const) {
      seen = {...finished,state,errorKind:state === "inactive" ? "storage" : null,
        observedAt:new Date(Date.parse(seen.observedAt)+86_400_000).toISOString()};
      const op = await turn();
      expect(op).toMatchObject({stage:"observe-transfer",status:"waiting",failures:0});
      expect(JSON.parse(op.state_json!).members[0]).toMatchObject({...ref,location:finished.location,
        saved:{progress:{lastBytes:finished.bytesDone}}});
      expect(s.repo.movies.importedVersion(acquisition.id)).toBeNull();
    }
    await rename(partial,final);
    seen = {...finished,observedAt:seen.observedAt};
    await turn();
    expect(s.repo.movies.target(s.request.targetId)?.active_version_id).toBeGreaterThan(0);
    expect(s.fixture.stats).toMatchObject({snatches:1,removals:0});
  } finally { await s.close(); }
});
