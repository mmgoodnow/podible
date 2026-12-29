import { LifecycleStore } from "@podible/lifecycle/store";
import { fixture } from "../fixtures/pressure";
import { assertAssemblyReplay } from "../architecture/lifecycle-assembly-replay";
import { DOWNLOAD_LIMIT_MS } from "@podible/engine/observation";
import { scenario } from "../architecture/lifecycle-library";
import { calls, completeTransfer, sourceRow, type Offering } from "../architecture/lifecycle-client";
import { worker } from "../architecture/lifecycle-probes";
import { forScreenWithdrawal, forRefreshFeedOffer } from "../fixtures/inputs";
import { storedTvAttempt } from "../fixtures/jobs";
import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { withdrawTvRequest } from "../../src/tv/service";
import { releaseOfferFromResult } from "../../src/media/release-offer";
import { refreshFeedOffer } from "../../src/media/feed-offers";
import { presentFeed } from "../architecture/lifecycle-client";
import { catalog } from "../fixtures/tv-services";

async function setup(keys:string[]) {
  const root = await fs.mkdtemp(path.join(os.tmpdir(),"tv-admission-"));
  const appPath = path.join(root,"app.sqlite");
  let db = openDatabase(appPath);
  let repo = testStores(db);
  const user = repo.identity.upsertUser({ provider:"local", providerUserId:"owner", username:"viewer" });
  const request = repo.tv.request(user.id,catalog(),defaultVideoQualityPolicy,keys);
  return {
    request, get repo() { return repo; }, get db() { return db; },
    reopen() { db.close(); db = openDatabase(appPath); repo = testStores(db); },
    async close() { db.close(); await fs.rm(root,{recursive:true,force:true}); },
  };
}

test("overlapping TV requests share only covered items; the last interested viewer cancels each batch", async () => {
  const s = await setup(["tvdb:201", "tvdb:202"]);
  try {
    const other = s.repo.identity.upsertUser({ provider:"local",providerUserId:"other",username:"other",isAdmin:false });
    const [pack] = s.repo.jobs.admit({ kind: "tv", requestId: s.request.requestId, reason: "initial", seasons: true }).all.map(row => storedTvAttempt(s.repo, row));
    const second = s.repo.tv.request(other.id,catalog(),defaultVideoQualityPolicy,["tvdb:202","tvdb:203"]);
    const joined = s.repo.jobs.admit({ kind: "tv", requestId: second.requestId, reason: "initial", seasons: true }).all.map(row => storedTvAttempt(s.repo, row));
    expect(joined.map(q => q.shared)).toEqual([true,false]);
    expect(joined[0]!.acquisition.id).toBe(pack!.acquisition.id);
    expect(JSON.parse(joined[1]!.acquisition.decision_json!).batchEpisodeIds).toEqual([second.episodeIds[1]!]);
    expect(s.repo.jobs.admit({ kind: "tv", requestId: second.requestId, reason: "initial", seasons: true }).all.every(q => q.shared)).toBe(true);
    s.reopen();
    withdrawTvRequest(forScreenWithdrawal(s.repo),s.request.requestId);
    for (const { acquisition } of joined) expect(s.repo.jobs.getJobStatus(s.repo.jobs.acquisitionReceipt("tv:"+acquisition.id))).toBe("queued");
    expect(s.repo.tv.reservations(pack!.acquisition.target_id,second.requestId)
      .find(row => row.job.id === pack!.acquisition.id)?.items).toEqual([second.episodeIds[0]!]);
    withdrawTvRequest(forScreenWithdrawal(s.repo),second.requestId);
    for (const { acquisition } of joined) expect(s.repo.jobs.getJobStatus(s.repo.jobs.acquisitionReceipt("tv:"+acquisition.id))).toBe("cancelled");
    expect(s.db.query("SELECT status FROM lifecycle_acquisitions").values()).toEqual([["cancelled"],["cancelled"]]);
  } finally { await s.close(); }
});

test.each(["before","after"] as const)("a late viewer joins %s the next search without displacing surviving episode demand", async timing => {
  await using f = await fixture();
  const app = await scenario(f,"late-viewer");
  const {repo} = f;
  const entry = app.tv.entry();
  const keys = ["tvdb:7001","tvdb:7002","tvdb:7003"];
  const admit = (requestId:number) => repo.jobs.admit({kind:"tv",requestId,reason:"initial",seasons:true});
  const viewer = (name:string) => repo.identity.upsertUser({provider:"local",providerUserId:name,username:name,isAdmin:false});
  const first = repo.tv.request(f.user.id,entry,defaultVideoQualityPolicy,keys);
  admit(first.requestId);
  const other = viewer("other");
  const surviving = repo.tv.request(other.id,entry,defaultVideoQualityPolicy,keys.slice(1));
  admit(surviving.requestId);
  withdrawTvRequest(forScreenWithdrawal(repo),first.requestId);

  const items = (ids:readonly number[]) => ids.map(id => "tv:"+first.targetId+":"+id);
  const demand = () => app.sql("SELECT item_id,user_id FROM lifecycle_demands WHERE withdrawn_at IS NULL ORDER BY item_id");
  const reserved = () => app.sql("SELECT item_id FROM lifecycle_acquisition_items WHERE reserved=1 ORDER BY item_id").flat();
  const remaining = items(surviving.episodeIds).map(item => [item,other.id]);
  expect(demand()).toEqual(remaining);
  if (timing === "after") {
    await app.present([episode("S01E01")]);
    await app.run();
    expect(app.count("add-request")).toBe(0);
    expect(app.active()).toEqual([]);
    expect(demand()).toEqual(remaining);
  }
  const third = viewer("third");
  const late = repo.tv.request(third.id,entry,defaultVideoQualityPolicy,keys.slice(0,1));
  admit(late.requestId);
  const wanted = [...items(late.episodeIds).map(item => [item,third.id]),...remaining];
  expect(demand()).toEqual(wanted);
  expect(reserved()).toEqual(items(first.episodeIds));

  const pack = episode("S01E01-E03");
  await app.present([pack]);
  if (timing === "after") {
    await presentFeed(f.root,"tv",[pack]);
    await app.rpc("indexerFeeds.sync",{});
  }
  await app.run();
  expect(app.active()).toEqual(items(first.episodeIds));
  expect(repo.tv.missingEpisodes(surviving.requestId)).toEqual([]);
  expect(repo.tv.missingEpisodes(late.requestId)).toEqual([]);
  expect(demand()).toEqual(wanted);
  expect(calls(f.root).filter(c => c.kind==="accepted").map(c => c.subject)).toEqual([sourceRow(f.root,pack).infoHash!]);
  expect(app.count("add-request")).toBe(1);
},20_000);

const episode = (range:string, incomplete=false): Offering => {
  const title = "A Work "+range+" 1080p WEB";
  return {media:"tv",title,path:title+".mkv",file:"video.mkv",incomplete};
};

async function overlapping(f:Awaited<ReturnType<typeof fixture>>) {
  const app = await scenario(f,"surviving-episodes");
  const { repo } = f;
  const entry = app.tv.entry(), keys = ["tvdb:7001","tvdb:7002","tvdb:7003"];
  const first = repo.tv.request(f.user.id,entry,defaultVideoQualityPolicy,keys);
  const other = repo.identity.upsertUser({provider:"local",providerUserId:"second",username:"second",isAdmin:false});
  const surviving = repo.tv.request(other.id,entry,defaultVideoQualityPolicy,keys.slice(1));
  for (const request of [first,surviving]) repo.jobs.admit({kind:"tv",requestId:request.requestId,reason:"initial",seasons:true});
  return {app,first,surviving,other,items:first.episodeIds.map(id=>"tv:"+first.targetId+":"+id)};
}

test.each(["before","after"] as const)("withdrawing %s the first search leaves only the surviving viewer's episodes playable", async timing => {
  await using f = await fixture();
  const {app,first,surviving,other,items} = await overlapping(f);
  const {repo} = f;
  const unwanted = episode("S01E01");
  if (timing === "after") {
    await app.present([{...unwanted,visible:false}]);
    await app.run();
    expect(app.count("search")).toBe(1);
  }
  withdrawTvRequest(forScreenWithdrawal(repo),first.requestId);
  await app.present([unwanted]);
  if (timing === "after") await app.run("next-search");
  else await app.run();
  expect(app.count("accepted")).toBe(0);
  expect(app.active()).toEqual([]);
  const pack = episode("S01E02-E03");
  await app.present([pack]);
  await presentFeed(f.root,"tv",[pack]);
  await app.rpc("indexerFeeds.sync",{});
  await app.run();
  const wanted = items.slice(1);
  expect(app.active()).toEqual(wanted);
  expect(repo.tv.missingEpisodes(surviving.requestId)).toEqual([]);
  expect(calls(f.root).filter(c=>c.kind==="accepted").map(c=>c.subject)).toEqual([sourceRow(f.root,pack).infoHash!]);
  expect(app.sql("SELECT value_json->>'$.userId' FROM app_state WHERE key LIKE 'notifications:delivery:v1:pending:%'")).toEqual([[other.id]]);
  const versions = app.sql("SELECT DISTINCT version_id,publisher_id FROM lifecycle_publications WHERE status='active'");
  expect(versions).toHaveLength(1);
  const [version,owner] = versions[0]!;
  expect(new LifecycleStore(f.db).versionSources(String(version),String(owner))).toHaveLength(1);
  const replay = await assertAssemblyReplay(f.db);
  expect(replay.journals).toHaveLength(1);
  expect(replay.journals[0]).toMatchObject({phase:"satisfied",activated:wanted,delivered:1,adds:1});
},20_000);

test("a partly withdrawn reservation publishes one member and searches only for the surviving gap", async () => {
  await using f = await fixture();
  const {app,first,items} = await overlapping(f);
  withdrawTvRequest(forScreenWithdrawal(f.repo),first.requestId);
  await app.present([episode("S01E02")]);
  await app.run();
  const [released,published,missing] = items;
  expect(app.active()).toEqual([published]);
  const rows = app.sql("SELECT acquisition_id,handoff,continuation FROM lifecycle_publish_grants");
  expect(rows).toHaveLength(1);
  const [owner,grant,continuation] = rows[0]!;
  const handoff = {items:[published],remainingItems:[missing],releasedItems:[released]};
  expect(JSON.parse(String(grant))).toEqual(handoff);
  expect(JSON.parse(String(continuation))).toEqual([missing]);
  expect(app.sql("SELECT reservation_manifest FROM lifecycle_acquisitions WHERE status='open'")).toEqual([[JSON.stringify([missing])]]);
  const replay = await assertAssemblyReplay(f.db);
  expect(replay.journals).toHaveLength(2);
  expect(replay.journals).toContainEqual(expect.objectContaining({phase:"satisfied",activated:[published],remainingItems:[missing]}));
  const version = app.sql("SELECT version_id FROM lifecycle_publications WHERE status='active'")[0]![0];
  const sources = () => new LifecycleStore(f.db).versionSources(String(version),String(owner));
  expect(sources()).toHaveLength(1);
  for (const releasedItems of [[],[published],[released,released],["other"]]) {
    f.db.run("UPDATE lifecycle_publish_grants SET handoff=? WHERE acquisition_id=?",[JSON.stringify({...handoff,releasedItems}),String(owner)]);
    expect(sources).toThrow("Unrelated staged source");
  }
},20_000);

test("an in-flight pack keeps the transfer but publishes only episodes still wanted",async()=>{
  await using f = await fixture();
  const {app,first,items} = await overlapping(f);
  const pack = episode("S01E01-E03",true);
  await app.present([pack]);
  await app.run();
  expect(app.count("accepted")).toBe(1);
  expect(app.active()).toEqual([]);
  withdrawTvRequest(forScreenWithdrawal(f.repo),first.requestId);
  await completeTransfer(f.root,pack);
  expect(f.repo.operations.signalTransfers("torrent:"+sourceRow(f.root,pack).infoHash)).toBe(1);
  await app.run();
  expect(app.count("accepted")).toBe(1);
  expect(app.active()).toEqual(items.slice(1));
  expect(app.notices()).toBe(1);
  expect((await assertAssemblyReplay(f.db)).journals[0]).toMatchObject({phase:"satisfied",activated:items.slice(1),adds:1});
},20_000);

test.each(["shared","withdrawn"] as const)("after a lost add reply the %s transfer starts only for surviving demand",async scope=>{
  await using f = await fixture();
  const {app,first,items} = await overlapping(f);
  const offered = episode(scope==="shared" ? "S01E01-E03" : "S01E01");
  await app.present([offered]);
  await app.run("crash-paused-add");
  expect(app.count("accepted")).toBe(1);
  expect(app.count("client-start")).toBe(0);
  withdrawTvRequest(forScreenWithdrawal(f.repo),first.requestId);
  await worker(f.root,"finish",Date.now()+100_000);
  const hash = sourceRow(f.root,offered).infoHash!;
  expect(app.sql("SELECT native_id FROM lifecycle_transfers")).toEqual([[hash]]);
  expect(app.count("add-request")).toBe(1);
  expect(calls(f.root).filter(c=>c.kind==="client-start").map(c=>c.subject)).toEqual(scope==="shared" ? [hash] : []);
  if (scope==="shared") await worker(f.root,"finish",Date.now()+120_000);
  expect(app.active()).toEqual(scope==="shared" ? items.slice(1) : []);
  expect(app.count("add-request")).toBe(1);
},20_000);

test("exhausted stalled packs hand off once to smaller missing-only searches", async () => {
  await using f = await fixture();
  const app = await scenario(f,"stalled-partial-pack");
  const first = episode("S01E01");
  const stalled = episode("S01E02-E03",true);
  const backups = [episode("S01E02"), episode("S01E03")];
  const published = () => app.sql("SELECT item_id,version_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id");
  const attempts = () => app.sql("SELECT id FROM lifecycle_acquisitions ORDER BY id");
  const accepted = () => calls(f.root).filter(c=>c.kind==="accepted").map(c=>c.subject);
  const hash = (row:Offering) => sourceRow(f.root,row).infoHash!;
  await app.present([first]);
  await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[1]});
  await app.run();
  const original = published();
  expect(original).toHaveLength(1);
  expect(accepted()).toEqual([hash(first)]);

  await app.present([first,stalled]);
  await app.run("next-search");
  expect(accepted()).toEqual([hash(first),hash(stalled)]);
  expect(published()).toEqual(original);
  const before = app.count("search");
  await app.present([first,stalled,...backups]);
  // The retry search advanced the worker clock before the pack
  // started. Measure the hard limit from the actual add receipt.
  const [receipt]=app.sql("SELECT event->>'$.receipt.at' FROM lifecycle_engine_events WHERE event->>'$.receipt.intent' LIKE '%:add' ORDER BY rowid DESC LIMIT 1");
  const later=Date.parse(String(receipt![0]))+DOWNLOAD_LIMIT_MS+1;
  await worker(f.root,"finish",later);
  const handoff = attempts();
  const searches = app.count("search");
  expect(published()).toContainEqual(original[0]!);
  await worker(f.root,"finish",later+1000);
  expect(attempts()).toEqual(handoff);
  expect(app.count("search")).toBe(searches);
  expect(published()).toContainEqual(original[0]!);
  expect(searches).toBeGreaterThan(before);
  expect(accepted().sort()).toEqual([first,stalled,...backups].map(hash).sort());
  expect(published()).toHaveLength(3);
},20_000);

test("a stalled pack stays live when one episode has no other source", async () => {
  await using f = await fixture();
  const app = await scenario(f,"stalled-pack");
  const stalled = episode("S01E01-E03",true);
  await app.present([stalled]);
  await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[1]});
  await app.run();
  expect(app.count("accepted")).toBe(1);
  expect(app.active()).toEqual([]);
  await app.present([stalled,episode("S01E01"),episode("S01E02")]);
  await worker(f.root,"finish",Date.now()+86_400_000);
  await worker(f.root,"finish",Date.now()+86_401_000);
  const accepted = calls(f.root).filter(c=>c.kind==="accepted").map(c=>c.subject);
  expect(accepted).toEqual([sourceRow(f.root,stalled).infoHash!]);
  expect(app.active()).toEqual([]);
},20_000);

test("TV fetch resolves the current inbox URL even when it rotates after selection", async () => {
  await using f = await fixture();
  const at = new Date().toISOString();
  const row = {mediaType:"tv" as const,title:"A Work S02E01",provider:"Fixture",guid:"release",
    url:"https://fixture.invalid/old",infoHash:null,sizeBytes:128,seeders:1,leechers:0,raw:{}};
  const inbox = f.repo.releaseInbox;
  inbox.ensureFeed("tv","Fixture","tv",at);
  const [inboxId] = inbox.ingest("tv",[row],at);
  const offer = {...releaseOfferFromResult(row),inboxId};
  const url = "https://fixture.invalid/rotated";
  expect(inbox.ingest("tv",[{...row,url}],at)).toEqual([]);
  expect(refreshFeedOffer(forRefreshFeedOffer(f.repo),"tv",offer)).toMatchObject({key:offer.key,inboxId,url});
});

test("an RSS miss with a partial local pack cannot authorize a title search", async () => {
  await using f = await fixture();
  const app = await scenario(f,"tv-feed-miss");
  const pack = episode("S01E01-E02");
  await app.present([pack]);
  await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[1]});
  await app.run();
  const prior = app.active();
  expect(prior).toHaveLength(2);
  const remaining = app.sql("SELECT facts->'$.catalog.items' FROM lifecycle_engine_events WHERE turn=0 AND acquisition_id IS NOT NULL ORDER BY id DESC LIMIT 1");
  expect(JSON.parse(String(remaining[0]![0])).map((item:{subject:string})=>item.subject)).toEqual(["tvdb:7003"]);
  const searches = app.count("search");
  await presentFeed(f.root,"tv",[episode("S02E01")]);
  await app.rpc("indexerFeeds.sync",{});
  await app.run();
  expect(app.count("rss-page")).toBe(1);
  expect(app.count("search")).toBe(searches);
  expect(app.count("accepted")).toBe(1);
  expect(app.active()).toEqual(prior);
},20_000);
