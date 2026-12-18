import { expect, test } from "bun:test";
import { rename } from "node:fs/promises";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { movieLibrary } from "../fixtures/movie-library";

test("a missed wake during a move survives storage pressure, verification and worker restarts", async () => {
  const s = await movieLibrary();
  try {
    const offer = s.fixture.addOffer("only",1920);
    const acquisition = s.enqueue();
    const run = s.repo.getJobExecution(acquisition.job_id!)!.run_id;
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
      const repo = new BooksRepo(db);
      db.run("UPDATE operations SET due_ms=0 WHERE id=?",[run]);
      expect(await operationDispatcher({...s.context,repo,getSettings:()=>repo.getSettings(),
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
