import { archivedFeedReview } from "../fixtures/release-feed";
import { videoProviders } from "../fixtures/video-providers";
import { storedTvAttempt } from "../fixtures/jobs";
import { rpcContext } from "../fixtures/rpc";
import {expect,test} from "bun:test";
import {join} from "node:path";
import {mkdir} from "node:fs/promises";
import {hashSessionToken} from "../../src/auth";
import {createPodibleFetchHandler} from "../../src/http";
import {adminWebRouter} from "../../src/rpc/admin-web-router";
import {operationDispatcher} from "../../src/worker/operation-dispatcher";
import {releaseOfferFromResult} from "../../src/media/release-offer";
import {defaultVideoQualityPolicy} from "@podible/video/quality";
import {fixture} from "../fixtures/pressure";
import {catalog,fixtureServices} from "../fixtures/tv-services";

test("the feed explains a rejected pack without blaming another listing reviewed by the same job",async()=>{
  await using f=await fixture();
  const {repo,user,settings}=f;
  const root=settings.tv.managedRoot=join(f.root,"tv");
  await mkdir(root,{recursive:true});
  settings.tv.plexViewPath="/fixture/tv";
  settings.tv.maximumReleaseBytes=10;
  repo.settings.updateSettings(settings);
  const tv=fixtureServices(root);
  using tvPorts = videoProviders({tv:tv.services,entry: () => repo.tv.entries()[0]!});
  const entry=catalog(),keys=entry.episodes.slice(0,3).map(e=>e.key);
  const request=repo.tv.request(user.id,entry,defaultVideoQualityPolicy,keys);
  const pack=tv.addPack("large",keys);
  const now=new Date().toISOString();
  const result={...pack,mediaType:"tv" as const,guid:"first",sizeBytes:null,leechers:0,raw:{}};
  repo.releaseInbox.ensureFeed("tv",pack.provider,"tv",now);
  const [first,second]=repo.releaseInbox.ingest("tv",[result,{...result,guid:"other",title:"Unrelated",infoHash:null,
    url:"https://fixture.invalid/other"}],now);
  const offer={...releaseOfferFromResult(result),inboxId:first};
  pack.key=offer.key;
  const {acquisition}=storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "recovery", episodes: request.episodeIds }).primary!);
  const job=repo.jobs.acquisitionReceipt("tv:"+acquisition.id);

  archivedFeedReview(repo, second!,"tv",request.targetId,"1",job,"private");
  repo.jobs.schedule({type:"tv_feed_match",payload:{releaseIds:[first,second]}});
  await operationDispatcher({...f.context,tvServices:tv.services})();
  await operationDispatcher({...f.context,tvServices:tv.services})();
  const page=repo.releaseInbox.releaseFeedPage({limit:10});
  const history=repo.activityReads.decisions([job]).get(job)!;
  const rejected=page.items.find(item=>item.id===first)!.actions[0]!.decision;
  expect(rejected).toMatchObject({reason:"oversize",items:3});
  expect(history.find(entry=>entry.reason==="oversize")).toEqual(rejected);
  expect(page.items.find(item=>item.id===second)!.actions[0]!.decision).toBeUndefined();
  expect(tv.stats.snatches).toBe(0);
});

test("a picked feed pack names the series and records one decision across Activity, diagnostics and metrics",async()=>{
  await using f=await fixture();
  const {repo,user,settings}=f;
  const root=settings.tv.managedRoot=join(f.root,"tv");
  await mkdir(root,{recursive:true});
  settings.tv.plexViewPath="/fixture/tv";
  repo.settings.updateSettings(settings);
  const tv=fixtureServices(root);
  using tvPorts = videoProviders({tv:tv.services,entry: () => repo.tv.entries()[0]!});
  const entry=catalog(),keys=entry.episodes.slice(0,3).map(e=>e.key);
  const request=repo.tv.request(user.id,entry,defaultVideoQualityPolicy,keys);
  const pack=tv.addPack("pack",keys);
  const now=new Date().toISOString();
  const result={...pack,mediaType:"tv" as const,guid:"private-guid",url:"https://fixture.invalid/private-link",
    leechers:0,raw:{token:"private-token"}};
  // A poll category is only a hint. A mixed page still reports the actual release.
  repo.releaseInbox.ensureFeed("tv",pack.provider,"movie",now);
  const [inboxId]=repo.releaseInbox.ingest("tv",[result],now);
  const offer={...releaseOfferFromResult(result),inboxId};
  pack.key=offer.key;
  const {acquisition}=storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "recovery", episodes: request.episodeIds }).primary!);

  const job=repo.jobs.acquisitionReceipt("tv:"+acquisition.id);
  repo.jobs.schedule({type:"tv_feed_match",payload:{releaseIds:[inboxId]}});
  const inspect=tv.services.client.inspect;
  tv.services.client.inspect=async (...args)=>{
    const seen=await inspect(...args);
    return {...seen,state:"downloading",complete:false,bytesDone:1,verifiedBytes:1};
  };
  const tick=operationDispatcher({...f.context,tvServices:tv.services});
  await tick();
  await tick();
  const page=repo.releaseInbox.releaseFeedPage({limit:10,pickedOnly:true});
  expect(page.items).toHaveLength(1);
  expect(page.items[0]?.media).toBe("tv");
  expect(repo.releaseInbox.releaseFeedPage({limit:10,media:"tv"}).items).toEqual(page.items);
  expect(repo.releaseInbox.releaseFeedPage({limit:10,media:"movie",pickedOnly:true}).items).toEqual([]);
  expect(page.items[0]?.actions).toMatchObject([{targetKind:"tv",targetId:request.targetId,title:entry.title,
    status:"picked",purpose:"recovery"}]);
  const token=hashSessionToken("fixture");
  repo.identity.createSession(user.id,token,null,"app");
  const overview = await rpcContext(repo, "fixture", { providers: { "admin-web": { transmission: null } } })
    .execute(adminWebRouter.routes.ops, { includeJobs: true });
  const active=[...overview.activeAcquisitions,...overview.downloads].find(row=>row.job.id===job);
  expect(active?.title,String(repo.jobs.getJobStatus(job))).toContain(entry.title);
  expect(active?.job.decisions).toMatchObject([{items:3,outcome:"selected",reason:null}]);
  expect(page.items[0]?.actions[0]?.decision).toEqual(active!.job.decisions![0]);
  expect(overview.diagnostics.recentJobs.find(row=>row.id===job)?.decisions).toEqual(active!.job.decisions);
  const metrics=await createPodibleFetchHandler(repo.db,Date.now())(new Request("https://fixture.invalid/metrics",
    {headers:{Authorization:"Bearer fixture"}}));
  const scrape=await metrics.text();
  expect(scrape).toContain('podible_acquisition_decisions_24h{outcome="selected",reason="none"} 1\n');
  for(const marker of ["private-guid","private-link","private-token","private-plex-secret",user.username])
    expect(JSON.stringify([page,overview,scrape]).includes(marker),marker).toBe(false);
});
