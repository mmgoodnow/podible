import { expect, spyOn, test } from "bun:test";
import { fixture } from "../fixtures/pressure";
import { fixtureMovie } from "../fixtures/movie-services";
import { albumOffers, albumRequest } from "../fixtures/album-family/lifecycle";
import { presentFeed, sourceRow, type Offering } from "./lifecycle-client";
import { scenario } from "./lifecycle-library";

const title="A Fixture Film 2024 1080p WEB";
function movie(provider:string,visible=false):Offering {
  return {media:"movie",provider,title,path:title+" "+provider+".mkv",file:"video.mkv",visible};
}
function retain(f:Awaited<ReturnType<typeof fixture>>, ...offers:Offering[]) {
  const now=new Date().toISOString();
  return offers.map(o=>{
    const provider=o.provider!;
    const feed=f.repo.releaseInbox.ensureFeed("retained-"+provider,provider,o.media,now);
    return f.repo.releaseInbox.retainSearchResults(feed.id,[sourceRow(f.root,o,provider)],now)[0]!.id;
  });
}
const jobs="SELECT kind FROM operations WHERE kind IN ('torrent_reuse','torrent_reuse_feed')";
const playback="SELECT item_id,version_id,publisher_id FROM lifecycle_publications WHERE status='active'";

test("An explicit seed request is bound to the active movie, survives retries and rejects an unrelated title",async()=>{
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network request"));
  await using f=await fixture();
  const app=await scenario(f,"manual-seed");
  const original=movie("North",true), manual=movie("South"), wrong={...movie("West"),title:"Another Movie 2024 1080p WEB"};
  await app.present([original,manual,wrong]);
  await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
  await app.run();
  const before=app.sql(playback);
  expect(before).toHaveLength(1);
  const targetId=Number(String(before[0]![0]).split(":")[1]);
  const [releaseId,bad]=retain(f,manual,wrong);
  const input={operationId:crypto.randomUUID(),scope:{media:"movie",targetId},releaseId};
  await expect(app.rpc("crossSeed.create",{...input,releaseId:bad})).rejects.toThrow();
  expect(app.count("file-list")).toBe(1);
  const receipt=await app.rpc("crossSeed.create",input);
  expect(receipt.command.operationId).toBe(input.operationId);
  expect(receipt.jobId).toBeUndefined();
  expect(await app.rpc("crossSeed.create",input)).toEqual(receipt);
  await expect(app.rpc("crossSeed.create",{...input,releaseId:bad})).rejects.toThrow();
  await app.run();
  const replay=await app.rpc("crossSeed.create",input);
  expect(replay.outcome?.kind).toBe("seeding");
  expect((await app.rpc("crossSeed.status",{operationId:input.operationId})).operations).toEqual([replay]);
  await presentFeed(f.root,"movie",[manual],"South");
  await app.rpc("indexerFeeds.sync",{});
  await app.run();
  expect(f.repo.crossSeed.receipts()).toHaveLength(1);
  expect(f.repo.crossSeed.receipts()[0]?.origins?.sort()).toEqual(["manual","rss"]);
  expect(app.count("linked-add")).toBe(1);
  expect(app.count("file-list")).toBe(2);
  expect(app.count("search")).toBe(1);
  expect(app.sql(playback)).toEqual(before);
  expect(app.sql(jobs)).toEqual([]);
  expect(offline).not.toHaveBeenCalled();
  await app.save({before,registrations:app.count("linked-add")});
},45_000);

test("An explicit backfill can be cancelled and rescanned without registering a retained or fresh candidate twice",async()=>{
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network request"));
  await using f=await fixture();
  const app=await scenario(f,"backfill-seed");
  const initial=movie("Original",true), retained=movie("History"), found=movie("Fresh",true);
  await app.present([initial,retained]);
  await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
  await app.run();
  const before=app.sql(playback);
  expect(before).toHaveLength(1);
  retain(f,retained);
  await app.present([initial,retained,found]);
  const cancelled={requestId:crypto.randomUUID()};
  await app.rpc("crossSeed.startBackfill",cancelled);
  await app.rpc("crossSeed.cancelBackfill",cancelled);
  await app.run();
  expect((await app.rpc("crossSeed.backfillStatus",cancelled)).status).toBe("cancelled");
  expect(app.count("linked-add")).toBe(0);
  for (const queued of [2,0]) {
    const input={requestId:crypto.randomUUID()};
    const requested=await app.rpc("crossSeed.startBackfill",input);
    expect(await app.rpc("crossSeed.startBackfill",input)).toEqual(requested);
    await app.run();
    const status=await app.rpc("crossSeed.backfillStatus",input);
    expect(status).toMatchObject({status:"completed",queued,total:1,scanned:1});
    expect(app.sql(playback)).toEqual(before);
    expect(app.count("linked-add")).toBe(2);
    expect(app.count("file-list")).toBe(3);
  }
  expect(f.repo.crossSeed.receipts().map(r=>r.origin).sort()).toEqual(["backfill-history","backfill-search"]);
  expect(app.sql(jobs)).toEqual([]);
  expect(app.count("model")).toBe(0);
  expect(offline).not.toHaveBeenCalled();
  await app.save({before,registrations:app.count("linked-add")});
},45_000);

test("An ordered catalog reuses a saved release through the owning request without a second search",async()=>{
  using offline=spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network request"));
  await using f=await fixture();
  const app=await scenario(f,"items-seed",true);
  await app.tones(2);
  const originals:Offering[]=albumOffers.map((row,index)=>({...row,provider:"Original"+index,media:"audio",file:"part"+(index+1)+".m4b"}));
  const second={...originals[1]!,provider:"Mirror",path:"Sunburst Track 3 of 3 Reissue.m4b"};
  await app.present([...originals,second]);
  const {requestId}=await app.rpc("items.request",albumRequest);
  await app.run();
  const before=app.sql(playback);
  expect(before).toHaveLength(1);
  await expect(app.rpc("items.reuse",{requestId},1)).rejects.toThrow();
  const result=await app.rpc("items.reuse",{requestId});
  expect(result.operationId).toBeString();
  expect(await app.rpc("items.reuse",{requestId})).toEqual(result);
  await app.run();
  expect(app.count("linked-add")).toBe(1);
  expect(app.count("search")).toBe(1);
  expect(app.sql(playback)).toEqual(before);
  expect(app.sql(jobs)).toEqual([]);
  expect(offline).not.toHaveBeenCalled();
  await app.save({before,registrations:app.count("linked-add")});
},45_000);
