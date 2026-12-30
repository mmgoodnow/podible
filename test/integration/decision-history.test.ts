import { expect, test } from "bun:test";
import { mkdtempDisposable } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { application } from "../fixtures/application";
import { AttemptStore } from "@podible/lifecycle/store";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { testStores, type TestStores } from "../fixtures/stores";
import { createPackJob } from "../fixtures/parallel-pilot/pack";

function reservePack(repo: TestStores) {
  const admission = createPackJob(repo);
  const acquisitionId: string = JSON.parse(admission.payload_json!).acquisitionId;
  const id = Number(acquisitionId.slice(3));
  // Before direct scheduling, activity history belonged to a separate receipt.
  const row = repo.db.run("INSERT INTO operations(id,kind,stage,status,input_json,created_at,acquisition_id,due_ms,updated_ms) VALUES ('historical:tv','tv_acquire','archived','done','{}',?,?,0,0)",
    [admission.created_at, acquisitionId]);
  const job = repo.jobs.getJob(Number(row.lastInsertRowid))!;
  const request = repo.tv.acquisition(id)!.request_id!;
  repo.tv.decision(id,{batchEpisodeIds:repo.tv.wantedEpisodeIds(request)});
  return {job,acquisitionId};
}

test.each(["fresh","converted"] as const)("Historical activity and metrics count pack decisions, not episodes (%s)", async layout => {
  await using dir = await mkdtempDisposable(join(tmpdir(), "decision-history-"));
  using db = application(join(dir.path, "app.sqlite"), layout);
  const repo = testStores(db);
  repo.settings.ensureSettings();
  const {job,acquisitionId:attempt} = reservePack(repo);
  const at = new Date(Date.now()-1000).toISOString();
  const store = new AttemptStore(db);
  const choice = { releaseId:"offer:private-release" };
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
  expect(db.query(`SELECT count(DISTINCT reference) FROM lifecycle_events
    WHERE event='candidate-rejected' AND json_valid(reference)`).values()).toEqual([[11]]);
});
