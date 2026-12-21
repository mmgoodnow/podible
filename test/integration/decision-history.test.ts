import { rpcContext, rpcToken } from "../fixtures/rpc";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { application } from "../fixtures/application";
import { AttemptStore } from "@podible/lifecycle/store";
import { drive, fulfill, prepared, RejectedRelease } from "@podible/engine/acquisition";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { testStores, type TestStores } from "../fixtures/stores";
import { adminWebRouter } from "../../src/rpc/admin-web-router";
import { createPackJob } from "../fixtures/parallel-pilot/pack";

function reservePack(repo: TestStores) {
  const job = createPackJob(repo);
  const id = JSON.parse(job.payload_json!).acquisitionId;
  const request = repo.tv.acquisition(id)!.request_id!;
  repo.tv.decision(id,{batchEpisodeIds:repo.tv.wantedEpisodeIds(request)});
  return {job,acquisitionId:"tv:"+id};
}

test.each(["fresh","converted"] as const)("Activity, diagnostics and metrics count pack decisions, not episodes (%s)", async layout => {
  const dir = mkdtempSync(join(tmpdir(), "decision-history-"));
  using cleanup = { [Symbol.dispose]() { rmSync(dir, { recursive: true }); } };
  using db = application(join(dir, "app.sqlite"), layout);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const {job,acquisitionId:attempt} = reservePack(repo);
  const at = new Date(Date.now()-1000).toISOString();
  const store = new AttemptStore(db);
  const choice = { releaseId:"offer:private-release", cursor:"c".repeat(64), position:0, baseline:"b".repeat(64) };
  repo.jobs.transaction(() => {
    for (let i=0;i<9;i++) store.decision(attempt,choice,at);
    store.decision(attempt,{releaseId:choice.releaseId,reason:"stalled",action:"next"},at);
  });
  const history = repo.activityReads.decisions([job.id,job.id]).get(job.id)!;
  expect(history).toHaveLength(8);
  expect(history[0]).toEqual({at,items:8,outcome:"next",reason:"stalled"});
  expect(history[1]).toEqual({at,items:8,outcome:"selected",reason:null});
  expect(repo.activityReads.decisionCounts(Date.parse(at))).toEqual([
    {outcome:"next",reason:"stalled",count:1},
    {outcome:"selected",reason:null,count:9},
  ]);
  expect(repo.activityReads.decisionCounts(Date.parse(at)-1)).toEqual([]);
  expect(repo.activityReads.decisionCounts(Date.parse(at)+86_400_000)).toEqual([]);
  const token = rpcToken(repo, "admin");
  const ops = () => rpcContext(repo, token, { providers: { "admin-web": { transmission: null } } })
    .execute(adminWebRouter.routes.ops, { includeJobs: true });
  const overview = await ops();
  expect(overview.activeAcquisitions.find(row => row.job.id === job.id)?.job.decisions).toEqual(history);
  expect(overview.diagnostics.recentJobs.find(row => row.id === job.id)?.decisions).toEqual(history);
  expect(JSON.stringify(overview)).not.toContain("private-release");
  db.run("UPDATE operations SET status='failed',failure='operation-failed' WHERE id=?",[repo.jobs.getJobExecution(job.id)!.run_id]);
  expect((await ops()).incidents.find(row => row.jobId === job.id)?.decisions).toEqual(history);
  const admin = repo.identity.upsertUser({provider:"local",providerUserId:"admin",username:"admin",isAdmin:true});
  repo.identity.createSession(admin.id,hashSessionToken("admin-fixture"),null,"app");
  const handler = createPodibleFetchHandler(repo.db,Date.now());
  const response = await handler(new Request("http://fixture.invalid/metrics",{headers:{Authorization:"Bearer admin-fixture"}}));
  expect(response.status).toBe(200);
  const scrape = await response.text();
  expect(scrape).toContain('podible_acquisition_decisions_24h{outcome="selected",reason="none"} 9\n');
  expect(scrape).toContain('podible_acquisition_decisions_24h{outcome="next",reason="stalled"} 1\n');
  expect(scrape).not.toContain("private-release");
});

test.each(["missing","different"])("pack recovery refuses a %s episode decision even after a later rejection", change => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const {job,acquisitionId} = reservePack(repo);
  const store = new AttemptStore(db);
  const choice = {releaseId:"offer:one",cursor:"c".repeat(64),position:0,baseline:"b".repeat(64)};
  repo.jobs.transaction(() => {
    store.decision(acquisitionId,choice,new Date().toISOString());
    store.decision(acquisitionId,{releaseId:choice.releaseId,reason:"blocked",action:"next"},new Date().toISOString());
  });
  const read = () => repo.jobs.candidateHistory(job.id,acquisitionId);
  expect(read().entries).toHaveLength(1);
  const first = "SELECT min(sequence) FROM lifecycle_events WHERE event='candidate-selected'";
  const result = change === "missing"
    ? db.run(`DELETE FROM lifecycle_events WHERE sequence=(${first})`)
    : db.run(`UPDATE lifecycle_events SET reference=json_set(reference,'$.releaseId','offer:other') WHERE sequence=(${first})`);
  expect(result.changes).toBe(1);
  expect(read).toThrow("Mismatched selection checkpoint");
});

test("a committed stop survives a restart even when a new policy would allow another attempt", async () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const {job,acquisitionId} = reservePack(repo);
  const history = repo.jobs.candidateHistory(job.id,acquisitionId);
  const baseline = "b".repeat(64);
  history.select({key:"one",position:0,baseline,cursor:"c".repeat(64),rankingId:"d".repeat(64)});
  history.record(new RejectedRelease("blocked","one"),"stop");
  const replay = testStores(db).jobs.candidateHistory(job.id,acquisitionId);
  expect(replay.cursor(baseline,() => true)).toMatchObject({kind:"stop",position:0});
  const unexpected = async ():Promise<never> => { throw Error("Stopped source reopened"); };
  expect(await drive(fulfill(prepared({
    items:["pack"],assertActive() {},
    discovery:{attempt:position=>position}, select:unexpected,
    admission:{transaction:write=>repo.jobs.transaction(write),blocked:()=>false},
    checkpoints:{history:replay,transfer:{key:"one",infoHash:"a".repeat(40),position:0,read:()=>1}},
    attach:unexpected,download:unexpected,inspect:unexpected,claim:unexpected,publish:unexpected,
    recovery:{
      transaction: decide => repo.jobs.transaction(decide), substitution:"allowed",
      record: (offer,action) => replay.record(offer,action),
    },
  })))).toBe("done");
  expect(new AttemptStore(db).decisions(acquisitionId)).toHaveLength(2);
});

test("historical pack rows coalesce and malformed evidence never becomes a label", () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const {job,acquisitionId} = reservePack(repo);
  const at = new Date().toISOString();
  const decision = {acquisitionId,releaseId:"offer:private",reason:"coverage",action:"stop"};
  for (const reference of [JSON.stringify(decision),"{broken",JSON.stringify({...decision,reason:undefined,action:"selected"}),
    ...Array.from({length:9},(_,i) => JSON.stringify({...decision,reason:"private-title"+i}))])
    db.run(`INSERT INTO lifecycle_events(item_id,event,reference,occurred_at)
      SELECT item_id,'candidate-rejected',?,? FROM lifecycle_acquisition_items WHERE acquisition_id=?`,
    [reference,at,acquisitionId]);
  expect(repo.activityReads.decisions([job.id]).get(job.id)).toEqual([{at,outcome:"stop",reason:"coverage",items:8}]);
  expect(repo.activityReads.decisionCounts(Date.now())).toEqual([{outcome:"stop",reason:"coverage",count:1}]);
  expect(new AttemptStore(db).decisions(acquisitionId).length).toBe(11);
});

test("a historical handoff carries only the decisions about that item made before the transaction", async () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  const bookId = repo.catalog.createBook({title:"Shared title",author:"Fixture"}).id;
  const search = repo.jobs.createJob({type:"acquire",bookId});
  const decisions = new AttemptStore(db);
  const at = new Date().toISOString();
  const choose = (format:string,reason:string) => repo.jobs.transaction(() =>
    decisions.decision("discovery:"+search.id,{releaseId:"offer:fixture",action:"next",reason},at,format+":"+bookId));
  choose("audio","oversize");
  choose("ebook","unsupported");
  const release = repo.bookReleases.create({bookId,mediaType:"ebook",title:"Fixture",provider:"fixture",
    infoHash:"a".repeat(40),url:"fixture",status:"snatched"});
  const input = {type:"import" as const,bookId,releaseId:release.id};
  const child = repo.jobs.transaction(() => {
    const job = repo.jobs.createJob(input);
    repo.jobs.linkContinuation(search.id,job.id);
    return job;
  });
  const sibling = repo.jobs.createJob(input);
  choose("ebook","capacity");
  const item = "ebook:"+bookId;
  expect(() => repo.jobs.transaction(() => {
    repo.jobs.recordTransferRejection(child,item,"invalid-files","next");
    throw new Error("interrupted write");
  })).toThrow("interrupted write");
  repo.jobs.transaction(() => repo.jobs.recordTransferRejection(child,item,"stalled","stop"));
  const history = repo.activityReads.decisions([child.id,sibling.id,search.id]);
  expect(history.get(child.id)?.map(row => row.reason)).toEqual(["stalled","unsupported"]);
  expect(history.has(sibling.id)).toBe(false);
  expect(history.get(search.id)?.map(row => row.reason)).toEqual(["capacity","unsupported","oversize"]);
  expect(repo.activityReads.decisionCounts(Date.now())?.reduce((total,row) => total+row.count,0)).toBe(4);
  const audio = {type:"acquire" as const,bookId,payload:{media:["audio"]}};
  expect(repo.jobs.createJob(audio).id).toBe(search.id);
  const unrelated = repo.jobs.createJob({...audio,payload:{...audio.payload,forceAgent:true}});
  expect(unrelated.id).not.toBe(search.id);
  const before = repo.jobs.listJobsByType("import").length;
  expect(() => repo.jobs.transaction(() => repo.jobs.linkContinuation(unrelated.id,repo.jobs.createJob(input).id))).toThrow("no common items");
  expect(repo.jobs.listJobsByType("import")).toHaveLength(before);
  repo.jobs.markJobCancelled(child.id);
  repo.settings.ensureSettings();
  const overview = await rpcContext(repo, rpcToken(repo, "admin"), { providers: { "admin-web": { transmission: null } } })
    .execute(adminWebRouter.routes.ops, { includeJobs: false });
  expect(overview.diagnostics.recentJobs).toEqual([]);
  expect(overview.recentStops?.map(row => [row.title,row.job.id,row.job.decisions]))
    .toEqual([["Shared title",child.id,history.get(child.id)]]);
  expect(repo.activityReads.recentStopIds(Date.now()+86_400_000)).toEqual([]);
});

test("wrong-file rejection names the exact release on a finished discovery", () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  const bookId = repo.catalog.createBook({title:"Fixture",author:"Fixture"}).id;
  const search = repo.jobs.createJob({type:"acquire",bookId,payload:{media:["audio"]}});
  const acquisitionId = "discovery:"+search.id;
  const item = "audio:"+bookId;
  const part = (hash:string) => repo.bookReleases.create({writer:search.id,bookId,mediaType:"audio",
    title:"Fixture",provider:"fixture",infoHash:hash.repeat(40),url:hash,status:"imported"});
  const first = part("a");
  const second = part("b");
  const attempts = new AttemptStore(db);
  attempts.finish(acquisitionId,new Date().toISOString());
  const review = repo.jobs.createJob({type:"import",bookId,releaseId:second.id});
  const reject = (job:typeof review) => repo.jobs.transaction(() =>
    repo.jobs.recordTransferRejection(job,item,"wrong-file","next"));
  reject(review);
  expect(() => reject({...review,release_id:first.id})).toThrow("Missing acquisition authorization for job");
  const history = attempts.decisions(acquisitionId,item);
  expect(history).toHaveLength(1);
  expect(JSON.parse(history[0]!.reference)).toMatchObject({
    acquisitionId,releaseId:"book:"+second.id,jobId:review.id,reason:"wrong-file",action:"next",
  });
  const activity = repo.activityReads.decisions([review.id,search.id]);
  expect(activity.get(review.id)?.map(row => row.reason)).toEqual(["wrong-file"]);
  expect(activity.has(search.id)).toBe(false);
});

test("wrong-file review follows the asset producer across jobs on the same acquisition", () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  const bookId = repo.catalog.createBook({title:"Fixture",author:"Fixture"}).id;
  const search = repo.jobs.createJob({type:"acquire",bookId});
  repo.jobs.transaction(() => new AttemptStore(db).decision("discovery:"+search.id,
    {releaseId:"offer:first"},new Date().toISOString(),"ebook:"+bookId));
  const release = repo.bookReleases.create({bookId,mediaType:"ebook",title:"Fixture",provider:"fixture",
    infoHash:"b".repeat(40),url:"fixture",status:"imported"});
  const input = {bookId,releaseId:release.id};
  const producer = repo.jobs.createJob({...input,type:"import"});
  repo.jobs.transaction(() => repo.jobs.linkContinuation(search.id,producer.id));
  const asset = repo.assets.addAsset({bookId,kind:"single",mime:"application/pdf",totalSize:1,
    manifestationId:repo.assets.addManifestation({bookId,kind:"ebook"}).id,
    sourceReleaseId:release.id,producerJobId:producer.id,files:[{path:"example.pdf",size:1,start:0,end:0,durationMs:0}]});
  repo.jobs.createJob({...input,type:"import"});
  const review = repo.jobs.createJob({...input,type:"import",reviewAssetIds:[asset.id]});
  const ambiguous = repo.jobs.createJob({...input,type:"import",reviewAssetIds:[asset.id,9999]});
  repo.jobs.transaction(() => repo.jobs.recordTransferRejection(review,"ebook:"+bookId,"wrong-file","next"));
  expect(() => repo.jobs.createJob({type:"acquire",bookId,previousJobId:search.id}))
    .toThrow("Recovery requires an import for the same book");
  const repair = repo.jobs.createJob({type:"acquire",bookId,previousJobId:review.id});
  expect(repair.id).not.toBe(search.id);
  const history = repo.activityReads.decisions([repair.id,ambiguous.id,producer.id]);
  expect(history.get(repair.id)?.map(row => row.reason)).toEqual(["wrong-file",null]);
  expect(history.get(producer.id)?.map(row => row.reason)).toEqual([null]);
  expect(history.has(ambiguous.id)).toBe(false);
});
