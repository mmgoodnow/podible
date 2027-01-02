import { expect, spyOn, test } from "bun:test";
import { readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { INDEXER_FEED_INTERVAL_MS } from "@podible/application/providers";
import { LifecycleStore } from "@podible/lifecycle/store";
import { scheduleTick } from "../../src/application/periodic";
import { serviceKinds, type ServiceKind } from "../../src/service-operations";
import * as openLibrary from "../../src/library/openlibrary";
import { bindSchedule } from "../../src/worker";
import { fixture } from "../fixtures/pressure";
import { calls, presentFeed, type Offering } from "./lifecycle-client";
import { book, part, scenario } from "./lifecycle-library";
import { worker } from "./lifecycle-probes";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { appRouter } from "../../src/trpc";

test("A library-owned ebook starts from RSS without a personal request", async () => {
  await using f = await fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected live network request"));
  const app = await scenario(f, "rss-library-ebook");
  const { id } = f.repo.catalog.createBook({ title: book.title, author: book.author });
  const item = "ebook:" + id;
  const claims = () => f.db.query<{ id: string; source: string; user_id: number | null }, [string]>(
    "SELECT id,source,user_id FROM lifecycle_demands WHERE item_id=? AND withdrawn_at IS NULL").all(item);
  const baseline = claims();
  expect(baseline).toEqual([{ id: "library:" + id, source: "library", user_id: null }]);
  expect(app.active()).toEqual([]);
  expect(app.sql("SELECT id FROM lifecycle_acquisitions")).toEqual([]);
  const copy: Offering = { title: "Low Tide Reed EPUB", media: "ebook",
    path: "Low Tide by Reed_9780306406157.epub", file: "book.epub", visible: false };
  const other = { ...copy, title: "Low Tide by Reed [ENG / AZW3]", path: "Low Tide.azw3" };
  await app.present([other,copy]);
  await presentFeed(f.root, "ebook", [other]);
  await app.rpc("indexerFeeds.sync", {});
  await app.run();
  expect(app.count("file-list")).toBe(0);
  expect(app.sql("SELECT id FROM lifecycle_acquisitions")).toEqual([]);
  await presentFeed(f.root, "ebook", [copy]);
  await app.rpc("indexerFeeds.sync", {});
  await app.run();
  const decisions = app.sql(`SELECT json_array_length(state,'$.versions'),json_array_length(state,'$.claims[0].owners'),
    c.value->>'$.item',c.value->>'$.kind',c.value->>'$.reason',json_type(c.value,'$.owner') IS NULL
    FROM engine_trace e, json_each(e.decision,'$.changes') c
    WHERE e.acquisition_id IS NULL AND c.value->>'$.kind'='assign'`);
  expect(decisions).toEqual([[0, 0, item, "assign", "initial", 1]]);
  expect(app.active()).toEqual([item]);
  const url = (await app.rpc("library.get", { bookId: id })).book.playback.ebook.downloadUrl;
  expect((await app.download(url)).equals(await readFile(join(f.root, "book.epub")))).toBe(true);
  expect(claims()).toEqual(baseline);
  expect(app.count("search")).toBe(0);
  expect(app.count("file-list")).toBe(1);
  expect(app.count("add-request")).toBe(1);
  expect(app.notices()).toBe(0);
  expect(offline).not.toHaveBeenCalled();
  await app.save({ claims: claims(), decisions, downloads: app.count("accepted"), searches: app.count("search") });
}, 25_000);

async function recording(name: string, exercise: (control: {
  app: Awaited<ReturnType<typeof scenario>>;
  id: number;
  root: string;
  poll(rows: Offering[], provider?: string, mode?: string): Promise<void>;
  listen(): Promise<number[]>;
  sources(): number;
  share(): Promise<{status:string;manifestationId?:number|null}>;
}) => Promise<object>) {
  await using f = await fixture();
  using offline = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network call"));
  using lookup = spyOn(openLibrary,"resolveOpenLibraryCandidate").mockResolvedValue({
    ...book, identifiers: {openlibrary:book.openLibraryKey}, series:[],
  });
  using metadata = spyOn(openLibrary,"fetchOpenLibraryMetadata").mockResolvedValue(null);
  const previous = process.env.PODIBLE_DERIVED_DIR;
  process.env.PODIBLE_DERIVED_DIR = join(f.root,"derived");
  try {
    const app = await scenario(f,name);
    await app.tones(5);
    const first = [part(3),part(1),part(2)];
    await app.present(first);
    const {book:{id}} = await app.rpc("library.create",{openLibraryKey:book.openLibraryKey});
    await app.run();
    const audio = async () => (await app.rpc("library.get",{bookId:id})).book.playback.audio;
    const url = (await audio()).streamUrl;
    const listen = async () => {
      expect((await audio()).streamUrl).toBe(url);
      return app.stream(url,name,[3,42,83,98,128]);
    };
    const before = await listen();
    expect(before).toEqual([1,2,3,0,0]);
    expect(app.notices()).toBe(2);
    const searches = app.count("search");
    expect(searches).toBeGreaterThan(0);
    // Only the normal feed poll is due. Supply the scheduler with successive
    // deadlines, keeping the acquisition's separate retry timer in the future.
    const schedule = bindSchedule(f.db)(f.settings,false);
    const next = new Map<ServiceKind,number>(serviceKinds.map(type=>[type,Number.MAX_SAFE_INTEGER]));
    next.delete("indexer_feed_sync");
    let now = Date.now();
    const offered = [...first];
    let pages = app.count("rss-page");
    const poll = async (rows:Offering[],provider="Fixture",mode="finish") => {
      offered.push(...rows);
      await app.present(offered.map(row=>({...row,visible:false})));
      await presentFeed(f.root,"audio",rows,provider);
      pages++;
      scheduleTick(schedule,next,now);
      now += INDEXER_FEED_INTERVAL_MS;
      expect(next.get("indexer_feed_sync")).toBe(now);
      await app.run(mode);
      expect(app.count("rss-page")).toBe(pages);
      expect(app.count("search")).toBe(searches);
    };
    const item = "audio:"+id;
    const sources = () => new LifecycleStore(f.db).reuseFiles([item]).get(item)!.length;
    const share = () => appRouter.createCaller(rpcContext(f.repo,rpcToken(f.repo,f.user.id)))
      .book.requestAudioEdition({bookId:id,edition:"dramatized"});
    const evidence = await exercise({app,id,root:f.root,poll,listen,sources,share});
    expect(app.count("search")).toBe(searches);
    expect(app.count("model")).toBe(0);
    expect(offline).not.toHaveBeenCalled();
    const accepted = calls(f.root).filter(c=>c.kind==="accepted").map(c=>c.subject);
    expect(new Set(accepted).size).toBe(accepted.length);
    expect(app.count("add-request")).toBe(accepted.length);
    await app.save({before,...evidence,polls:app.count("rss-page"),extraSearches:app.count("search")-searches});
  } finally {
    if (previous===undefined) delete process.env.PODIBLE_DERIVED_DIR;
    else process.env.PODIBLE_DERIVED_DIR=previous;
  }
}

test("Scheduled RSS extends a playing book once despite a lost reply and a second source",()=>
  recording("rss-book",async({app,poll,listen,sources})=>{
    await poll([part(4),part(4)],"Fixture","crash-four");
    expect(await listen()).toEqual([1,2,3,0,0]);
    expect(app.count("accepted")).toBe(5);
    await app.run();
    expect(await listen()).toEqual([1,2,3,4,0]);
    expect(sources()).toBe(4);
    await poll([part(4)],"Another");
    const after = await listen();
    expect(after).toEqual([1,2,3,4,0]);
    expect(app.count("file-list")).toBe(5);
    expect(app.count("accepted")).toBe(5);
    expect(app.notices()).toBe(2);
    expect(app.sql("SELECT COUNT(DISTINCT feed_id) FROM release_inbox")).toEqual([[2]]);
    return {after,unchangedUrl:true};
  }),60000);

test("A later RSS page wakes the same recording gap before the scheduled title search",()=>
  recording("rss-gap",async({app,poll,listen,sources})=>{
    await poll([part(5),part(4,"","Narrated by Taylor")]);
    const during = await listen();
    expect(during).toEqual([1,2,3,0,0]);
    expect(sources()).toBe(3);
    expect(app.count("accepted")).toBe(5);
    const owners = () => app.sql("SELECT DISTINCT acquisition_id FROM engine_trace WHERE acquisition_id IS NOT NULL AND json_extract(event,'$.kind')='batch'");
    const pending = owners();
    expect(pending).toHaveLength(1);
    await poll([part(4)]);
    expect(owners()).toEqual(pending);
    expect(app.sql("SELECT COUNT(*) FROM engine_trace WHERE acquisition_id IS NOT NULL AND json_extract(event,'$.kind')='batch'")).toEqual([[2]]);
    const after = await listen();
    expect(after).toEqual([1,2,3,4,5]);
    expect(sources()).toBe(5);
    expect(app.count("accepted")).toBe(6);
    expect(app.count("file-list")).toBe(6);
    expect(app.notices()).toBe(2);
    return {during,after,owners:pending.length};
  }),60000);

test("A new part discovered while the preceding extension is being verified survives activation and restart",()=>
  recording("rss-during-verification",async({app,root,poll,listen,sources})=>{
    const extending = poll([part(4)],"Fixture","crash-after-verification");
    try {
      const deadline = Date.now()+10_000;
      while (!app.count("verifying-audio") && Date.now()<deadline) await Bun.sleep(10);
      expect(calls(root).filter(c=>c.kind==="verifying-audio").map(c=>c.subject)).toEqual(["4"]);
      await poll([part(5)]);
      expect(await listen()).toEqual([1,2,3,0,0]);
      expect(sources()).toBe(3);
      expect(app.count("accepted")).toBe(5);
      expect(app.notices()).toBe(2);
    } finally {
      await writeFile(join(root,"finish-verification"),"ok");
      await extending;
    }
    expect(app.sql(`SELECT count(*) FROM lifecycle_engine_pending WHERE event->>'$.receipt.result.kind'='publication'`)).toEqual([[1]]);
    expect(sources()).toBe(3);
    await app.run();
    // The retried feed may run before the crashed publisher recovers its
    // lease. Honor its next scheduled delivery without polling the tracker.
    const [pending] = app.sql("SELECT due_ms FROM operations WHERE kind='book_feed_match' AND status='waiting'");
    if (pending) await worker(root,"finish",Number(pending[0])+1);
    const after = await listen();
    expect(after).toEqual([1,2,3,4,5]);
    expect(sources()).toBe(5);
    expect(app.count("accepted")).toBe(6);
    expect(app.notices()).toBe(2);
    return {after};
  }),60000);

test("A new matching RSS part cannot revive a withdrawn recording",()=>
  recording("rss-withdrawn",async({app,id,poll,sources})=>{
    expect((await app.rpc("library.withdraw",{bookId:id})).withdrawn).toBe(true);
    const acquisitions = () => app.sql("SELECT id FROM lifecycle_acquisitions ORDER BY id");
    const before = acquisitions();
    await poll([part(4),part(4)]);
    expect(acquisitions()).toEqual(before);
    expect(app.count("file-list")).toBe(4);
    expect(app.count("accepted")).toBe(4);
    expect(sources()).toBe(3);
    expect(app.sql("SELECT COUNT(*) FROM release_inbox")).toEqual([[1]]);
    // Even a withdrawn request's RSS page must reach the engine. The
    // retained evidence gives it no authority to open work.
    expect(app.sql("SELECT id FROM engine_trace WHERE acquisition_id IS NULL AND event->>'$.kind'='arrived'")).toHaveLength(1);
    expect(app.sql(`SELECT e.id FROM engine_trace e, json_each(e.decision,'$.changes') c
      WHERE e.acquisition_id IS NULL AND c.value->>'$.kind'='assign'`)).toEqual([]);
    return {newJobs:0,retained:3};
  }),60000);

test("a recording shared across two requests extends once and stays playable for both",()=>
  recording("rss-shared-extension",async({app,poll,listen,sources,share})=>{
    await share();
    await app.run();
    const before=await share();
    expect(before.status).toBe("ready");
    expect(app.count("accepted")).toBe(4);
    const notices=app.notices();
    await poll([part(4)]);
    const after=await listen();
    expect(after).toEqual([1,2,3,4,0]);
    expect(sources()).toBe(4);
    expect(app.count("accepted")).toBe(5);
    expect(app.notices()).toBe(notices);
    expect(await share()).toMatchObject({status:"ready",manifestationId:before.manifestationId});
    // A second worker has to authenticate the refreshed playback record,
    // including the previous suffix, before it can append again.
    await poll([part(5)]);
    const final=await listen();
    expect(final).toEqual([1,2,3,4,5]);
    expect(sources()).toBe(5);
    expect(app.count("accepted")).toBe(6);
    expect(app.notices()).toBe(notices);
    expect(await share()).toMatchObject({status:"ready",manifestationId:before.manifestationId});
    return {after,final};
  }),60000);
