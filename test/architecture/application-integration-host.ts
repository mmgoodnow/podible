import { expect, spyOn } from "bun:test";
import { SESSION_COOKIE_NAME } from "../../src/auth";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { albumCatalog, albumRegistration, albumRequest } from "../fixtures/album-family/lifecycle";
import { fixture } from "../fixtures/pressure";
import { rpcToken } from "../fixtures/rpc";
import { calls, type Offering, sourceRow } from "./lifecycle-client";
import { requestAcrossFamilies, scenario } from "./lifecycle-library";

export const recording: Offering = {
  title:"Sunburst Live Tracks 1-3 of 3 M4B", media:"audio", path:"Sunburst Live Tracks 1-3 of 3.m4b", file:"audio.m4b",
};
export const offers: Offering[] = [
  {title:"Low Tide Reed M4B",media:"audio",path:"Low Tide Reed.m4b",file:"audio.m4b"},
  {title:"Low Tide Reed EPUB",media:"ebook",path:"Low Tide Reed.epub",file:"book.epub"},
  {title:"A Fixture Film 2024 1080p",media:"movie",path:"A Fixture Film 2024 1080p.mkv",file:"video.mkv"},
  {title:"A Work S01E01 1080p",media:"tv",path:"A Work S01E01 1080p.mkv",file:"video.mkv"},
  recording,
];
export const families = ["book","movie","tv",albumRequest.family] as const;
export const orderedItem = albumCatalog.items[0]!.id;

type Host = Awaited<ReturnType<typeof fixture>>;

async function prepare(f: Host, feedOnly: boolean) {
  const app = await scenario(f, "application", true);
  const entry = app.tv.entry();
  for (const ep of entry.episodes.slice(1)) ep.airDate = "2099-01-01";
  app.tv.setEntry(entry);
  await app.present(offers.map(offer=>({...offer,visible:!feedOnly})));
  const token = rpcToken(f.repo, f.user.id);
  const results = offers.map(offer=>sourceRow(f.root,offer));
  async function request() {
    const {volume:book,film:filmRequest,show} = await requestAcrossFamilies(app);
    const ordered = await app.rpc("items.request",albumRequest);
    const episodes = f.repo.tv.requestedEpisodeIds(show.requestId);
    const ids = ["audio:"+book.id, "ebook:"+book.id, "movie:"+filmRequest.targetId,
      "tv:"+show.targetId+":"+episodes[0], orderedItem];
    const items = ids.map((itemId,i)=>({itemId, family: ["book","book","movie","tv",albumRequest.family][i]!,
      hash:results[i]!.infoHash!}));
    const targets = [
      {namespace:"item",id:ids[0]!},{namespace:"item",id:ids[1]!},
      {namespace:"movie-target",id:String(filmRequest.targetId)},
      {namespace:"tv-target",id:String(show.targetId)},{namespace:"item",id:orderedItem},
    ] as const;
    return {book,filmRequest,show,episodes,ordered,items,targets};
  }
  async function browser(method: string, params: object) {
    const url = new URL("/api/trpc/" + method, "https://podible.invalid");
    url.searchParams.set("input", JSON.stringify(params));
    const response = await app.serve(new Request(url.href, { headers: { cookie: SESSION_COOKIE_NAME + "=" + token } }));
    return { status: response.status, body: await response.json() };
  }
  const polls: string[] = [];
  const tick = operationDispatcher({
    ...f.context, lifecycleReaders:[albumRegistration],
    indexerFeedMediaSources: async () => [{name:"Fixture",baseUrl:"https://tracker.invalid/api",supportsPagination:false}],
    indexerFeedGateway:{async page(_source,media,offset=0) {
      polls.push(media);
      const rows = results.filter(result=>result.mediaType===media);
      return {results:rows,total:rows.length,count:rows.length,offset};
    }},
  });
  async function sync() {
    const {jobId} = await app.rpc("indexerFeeds.sync",{});
    expect(await tick()).toBe(true);
    expect(f.db.query("SELECT status FROM operations WHERE receipt=? AND kind='indexer_feed_sync'").values(jobId)).toEqual([["done"]]);
    return jobId;
  }
  async function finish(items: Awaited<ReturnType<typeof request>>["items"]) {
    await app.run();
    expect(app.active()).toEqual(items.map(i=>i.itemId).sort());
    expect(calls(f.root).filter(c=>c.kind==="accepted").map(c=>c.subject).sort()).toEqual(items.map(i=>i.hash).sort());
    expect(app.count("model")).toBe(0);
  }
  return {...app,f,request,browser,sync,polls,finish,tick};
}

export type LibraryRequests = Awaited<ReturnType<LibraryHost["request"]>>;
type LibraryHost = Awaited<ReturnType<typeof prepare>>;

export async function withLibrary(run: (app: LibraryHost) => Promise<void>, feedOnly=false) {
  await using f = await fixture();
  using network = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network"));
  await run(await prepare(f,feedOnly));
  expect(network).not.toHaveBeenCalled();
}

// Capture an RSS page for every source before dispatching any acquisition.
// Two independent catalogs consume audio. Only the retained pages expose the releases.
export async function withCapturedFeed(run: (app:LibraryHost, request:LibraryRequests)=>Promise<void>) {
  await withLibrary(async app=>{
    const request=await app.request();
    const {db}=app.f;
    db.run("UPDATE operations SET due_ms=? WHERE kind='acquisition'",[Date.now()+3_600_000]);
    await app.sync();
    expect(app.polls.sort()).toEqual(["audio","ebook","movie","tv"]);
    expect(app.sql("SELECT r.event_id FROM operations o LEFT JOIN lifecycle_engine_receipts r ON r.source_job_id=o.receipt WHERE o.kind IN ('movie_feed_match','tv_feed_match','book_feed_match')")).toEqual(Array(4).fill([null]));
    expect(app.count("accepted")).toBe(0);
    await run(app,request);
  },true);
}

export async function withPendingFeed(run: (app:LibraryHost, request:LibraryRequests)=>Promise<void>) {
  await withCapturedFeed(async (app,request)=>{
    const {db}=app.f;
    await app.run();
    expect(app.sql("SELECT count(*) FROM lifecycle_engine_terms WHERE term='sunburst'")).toEqual([[1]]);
    db.run("UPDATE operations SET due_ms=0 WHERE kind='acquisition' AND status IN ('ready','waiting')");
    await run(app,request);
  });
}
