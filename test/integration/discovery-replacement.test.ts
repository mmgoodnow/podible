import { storedTvAttempt } from "../fixtures/jobs";
import { LibraryStore } from "../../src/db/library-store";
import { movieLibrary } from "../fixtures/movie-library";
import { testStores } from "../fixtures/stores";
import { expect, spyOn, test } from "bun:test";
import { join } from "node:path";
import bencode from "bencode";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { inspectMetainfo } from "../../src/media/metainfo";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { fixture } from "../fixtures/pressure";
import { catalog, fixtureServices } from "../fixtures/tv-services";

test.each(["invalid-files","capacity","interrupted split"])("restart after a saved pack replacement fails: %s", async scenario => {
  const reason = scenario === "interrupted split" ? "invalid-files" : scenario;
  await using f = await fixture();
  const root = join(f.root,"tv");
  f.settings.tv = {...f.settings.tv,managedRoot:root,plexViewPath:"/fixture/tv"};
  f.repo.settings.updateSettings(f.settings);
  const keys = ["tvdb:201","tvdb:202"];
  const request = f.repo.tv.request(f.user.id,catalog(),defaultVideoQualityPolicy,keys);
  const tv = fixtureServices(root);
  const stalled = tv.addRelease("stalled-group",keys,{stalled:true});
  const second = tv.addRelease("unusable-group",keys,{invalid:true});
  const {services} = tv;
  if (reason === "capacity") {
    const length = 1024 ** 5;
    const descriptor = bencode.encode({info:{name:"large.mkv",length,"piece length":length,pieces:Buffer.alloc(20)}});
    second.infoHash = inspectMetainfo(descriptor).infoHash;
    const fetch = services.fetchMetainfo;
    services.fetchMetainfo = async offer => offer.key === second.key ? descriptor : fetch(offer);
  }
  const parent = storedTvAttempt(f.repo, f.repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", seasons: true }).all[0]!).acquisition;
  const id = parent.job_id!;
  f.db.run("UPDATE operations SET max_attempts=1 WHERE receipt=?",[id]);
  const reasons = () => f.repo.activityReads.decisions([id]).get(id)?.flatMap(row=>row.reason ?? []);
  const search = services.search;
  services.search = async (...args) => {
    if (reasons()?.length === 2) throw Error("Interrupted after both rejections");
    return search(...args);
  };
  const run = async () => {
    const tick = operationDispatcher({...f.context,db: f.repo.db,tvServices:services,downloadNetworkAvailable:async () => true});
    for (let turn=0; turn<8 && f.repo.jobs.getJobStatus(id)==="queued"; turn++) {
      f.repo.operations.signalTransfers();
      await tick();
    }
  };
  await expect(run()).rejects.toThrow("Interrupted after both rejections");
  expect(tv.stats.searches).toBe(1);
  await f.reopen();
  expect(reasons()).toEqual([reason,"stalled"]);
  services.search = search;
  f.repo.jobs.retry(id);
  if (scenario === "interrupted split") {
    const link = LibraryStore.prototype.linkContinuation;
    {
      let count = 0;
      using interrupted = spyOn(LibraryStore.prototype,"linkContinuation").mockImplementation(function(this:LibraryStore,from,to) {
        link.call(this,from,to);
        if (from === id && ++count === 2) throw Error("Second child interrupted");
      });
      await expect(run()).rejects.toThrow("Second child interrupted");
    }
    await f.reopen();
    expect(f.repo.tv.acquisitions(request.targetId).map(row => row.id)).toEqual([parent.id]);
    expect(f.repo.tv.acquisition(parent.id)!.finished_at).toBeNull();
    expect(reasons()).toEqual([reason,"stalled"]);
    f.repo.jobs.retry(id);
  }
  await run();
  expect(f.repo.jobs.getJobStatus(id)).toBe("succeeded");
  expect(reasons()).toEqual([reason,"stalled"]);
  expect(tv.stats.snatches).toBe(reason === "capacity" ? 1 : 2);
  expect(tv.stats.removals).toBe(0);
  const children = f.repo.tv.acquisitions(request.targetId).filter(row => !row.finished_at);
  expect(children).toHaveLength(reason === "capacity" ? 0 : 2);
  for (const child of children)
    expect(JSON.parse(child.decision_json!).stalledPacks).toEqual([{key:stalled.key,hash:stalled.infoHash}]);
  if (reason === "capacity")
    expect(JSON.parse(f.repo.tv.acquisition(parent.id)!.decision_json!).blockedCode).toBe("stopped");
});

test("a late backup survives a crash after rejection without selecting the stalled movie twice",async () => {
  const f = await movieLibrary();
  try {
    const {db,fixture,repo} = f;
    const first = fixture.addOffer("stalled",1920,true);
    const {id,job_id} = f.enqueue();
    const tick = operationDispatcher(f.context);
    await tick();
    const next = fixture.addOffer("backup",1280);
    db.exec(`CREATE TEMP TRIGGER interrupt_selection BEFORE INSERT ON lifecycle_events
      WHEN NEW.event='candidate-selected' AND EXISTS (SELECT 1 FROM lifecycle_events WHERE event='candidate-rejected')
      BEGIN SELECT RAISE(ABORT, 'After rejection'); END`);
    repo.operations.signalTransfers();
    await expect(tick()).rejects.toThrow("After rejection");
    db.exec("DROP TRIGGER interrupt_selection");
    const selections = () => db.query(`SELECT reference ->> '$.position',reference ->> '$.releaseId'
      FROM lifecycle_events WHERE event='candidate-selected' ORDER BY sequence`).values();
    expect(selections()).toEqual([[0,"offer:"+first.key]]);
    const restarted = testStores(db);
    const read = () => restarted.jobs.candidateHistory(job_id!,"movie:"+id);
    expect(read().checkpoint).toMatchObject({key:first.key,position:0});
    const [reference] = db.query("SELECT reference FROM lifecycle_events WHERE event='candidate-rejected'").values()[0]!;
    const receipt = JSON.parse(String(reference));
    const update = db.query("UPDATE lifecycle_events SET reference=? WHERE event='candidate-rejected'");
    for (const change of [{releaseId:"offer:"+next.key},{position:1},{baseline:"0".repeat(64)},
      {transferId:"bound"},{part:0},{rankingId:undefined},{cursor:undefined},{action:"stop"},{reason:"blocked"}]) {
      update.run(JSON.stringify({...receipt,...change}));
      expect(read).toThrow();
    }
    update.run(String(reference));
    restarted.jobs.retry(job_id!);
    fixture.services.search = async () => { throw Error("Lost saved backup"); };
    fixture.services.decider.select = async () => { throw Error("Repeated semantic review"); };
    const resume = operationDispatcher({...f.context,db: restarted.db});
    for (let i=0; i<6 && restarted.jobs.getJobStatus(job_id!)==="queued"; i++) {
      restarted.operations.signalTransfers();
      await resume();
    }
    expect(restarted.jobs.getJobStatus(job_id!)).toBe("succeeded");
    expect(selections()).toEqual([[0,"offer:"+first.key],[1,"offer:"+next.key]]);
    expect(restarted.movies.downloads(f.request.targetId,id)).toHaveLength(2);
    expect(restarted.activityReads.decisions([job_id!]).get(job_id!)?.map(row=>[row.outcome,row.reason]))
      .toEqual([["selected",null],["next","stalled"],["selected",null]]);
    expect(restarted.activityReads.decisionCounts(Date.now())).toEqual([
      {outcome:"next",reason:"stalled",count:1},{outcome:"selected",reason:null,count:2},
    ]);
  } finally { await f.close(); }
});
