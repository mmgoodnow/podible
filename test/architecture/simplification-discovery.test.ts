import { expect, test } from "bun:test";
import { IndexerError, indexerFailure } from "@podible/application/providers";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { fixture } from "../fixtures/pressure";
import { orderedItem, recording, withPendingFeed } from "./application-integration-host";
import { sourceRow } from "./lifecycle-client";
import { scenario } from "./lifecycle-library";

test("S3 registered families share feed discovery", async () => {
  await withPendingFeed(async (app,{items})=>{
    const pages=()=>app.sql(`SELECT media_type,COUNT(i.id) FROM indexer_feeds f
      JOIN release_inbox i ON i.feed_id=f.id WHERE last_success_at IS NOT NULL GROUP BY f.id ORDER BY media_type`);
    const expected=[["audio",2],["ebook",1],["movie",1],["tv",1]];
    expect(pages()).toEqual(expected);
    await app.finish(items);
    // None of these five releases was visible to title search.
    const matched=()=>app.sql(`SELECT p.item_id,r.id,t.native_id FROM lifecycle_publications p
      JOIN lifecycle_version_origins o USING(version_id) JOIN lifecycle_transfers t ON t.id=o.transfer_id
      JOIN release_inbox r ON r.payload_json->>'$.infoHash'=t.native_id
      WHERE p.status='active' ORDER BY p.item_id`);
    const saved=matched();
    expect(saved).toEqual([...items].sort((a,b)=>a.itemId.localeCompare(b.itemId))
      .map(i=>[i.itemId,expect.any(Number),i.hash]));
    const restart=await app.sync();
    await app.run();
    expect(pages()).toEqual(expected);
    expect(matched()).toEqual(saved);
    expect(app.f.db.query("SELECT id FROM operations WHERE receipt>?").values(restart)).toEqual([]);
    expect(app.count("accepted")).toBe(items.length);
  });
},30_000);

test("S3 missed pages and duplicate offers are safe", async () => {
  await using f=await fixture();
  const app=await scenario(f,"missed-page",true);
  await app.present([{...recording,visible:false}]);
  const offsets:number[]=[];
  let round=0;
  const tick=operationDispatcher({...f.context,lifecycleReaders:[albumRegistration],
    indexerFeedMediaSources:async media=>media==="audio"
      ?[{name:"Fixture",baseUrl:"https://tracker.invalid/api",supportsPagination:true}]:[],
    indexerFeedGateway:{async page(_source,_media,offset=0,limit) {
      offsets.push(offset);
      expect(limit).toBe(100);
      if (offset && round===1) throw new IndexerError(indexerFailure("tracker",503,null));
      const row=sourceRow(f.root,round?recording:{...recording,title:"Other",path:"Other.m4b"});
      return {offset,results:[row],count:1,total:round?2:1};
    }},
  });
  async function sync() {
    const {jobId}=await app.rpc("indexerFeeds.sync",{});
    for (let i=0;i<10;i++) if (!await tick()) break;
    expect(f.db.query("SELECT status FROM operations WHERE receipt=?").values(jobId)).toEqual([["done"]]);
  }
  const feed=()=>app.sql("SELECT head_key,gap_diagnostics_json FROM indexer_feeds")[0]!;
  await sync();
  const prior=feed();
  round++;
  await sync();
  expect(feed()).toEqual(prior);
  // A successful first page is already durable even if page two fails.
  const retained=()=>app.sql("SELECT id FROM release_inbox ORDER BY id");
  const pages=()=>app.sql("SELECT event_id FROM lifecycle_engine_events WHERE event->>'$.kind'='arrived' ORDER BY event_id");
  const saved={rows:retained(),pages:pages()};
  expect(saved.rows).toHaveLength(2);
  expect(saved.pages).toHaveLength(2);
  round++;
  await sync();
  expect(JSON.parse(String(feed()[1]))).toMatchObject({
    reason:"history-exhausted",pagesFetched:2,distinctResults:1,previousPollFailed:true,
  });
  await sync();
  expect(offsets).toEqual([0,0,1,0,1,0]);
  expect({rows:retained(),pages:pages()}).toEqual(saved);
  await app.rpc("items.request",albumRequest);
  await app.run();
  expect(app.active()).toEqual([orderedItem]);
  expect(app.count("accepted")).toBe(1);
  expect(app.count("file-list")).toBe(1);
},30_000);
