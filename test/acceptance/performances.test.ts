import { expect, setSystemTime, test } from "bun:test";
import { openDatabase } from "../../src/db";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { testStores } from "../fixtures/stores";
import { fixture, query } from "../fixtures/audio-editions";
import { addressFor, drainDeliveries } from "../fixtures/notifications";

test("two languages and performances stay independently playable without substituting the narrator", async () => {
  const copies = ["English Read by Jane Reader", "Spanish Read by Jane Reader", "English Read by Paul Smith",
    "Spanish GraphicAudio"].map(label => query+" "+label+" MP3");
  const f = await fixture({copies});
  try {
    const settings = f.repo.settings.ensureSettings();
    const to = addressFor(f.reader);
    settings.notifications.delivery = "live";
    Object.assign(settings.notifications.email, {
      host:"smtp.example.test", from:"podible@example.test", recipients:f.reader.id+"="+to,
    });
    f.repo.settings.updateSettings(settings);
    const reading = {...f.params,edition:"narrated" as const,language:"en",narrator:"Jane Reader"};
    const drama = {...f.params,edition:"dramatized" as const,language:"es"};
    const request = (input:typeof reading | typeof drama) => f.caller.book.requestAudioEdition(input);
    const [first,second] = await Promise.all([request(reading), request(drama)]);
    expect(first.jobId).not.toBe(second.jobId);
    await f.until(()=>f.torrentClient.adds.length===2);
    expect(f.torrentClient.adds.slice().sort()).toEqual([f.hash("copy0"),f.hash("copy3")].sort());
    for (const index of [0,3]) {
      await f.complete("copy"+index);
      const spec = index === 0 ? reading : drama;
      const {edition,...params} = spec;
      await f.until(async () => (await f.caller.book.audioEditionRequests(params)).requests
        .some(entry => entry.edition === edition && entry.status === "ready"));
      const {emails} = await drainDeliveries(f.repo,1);
      expect(emails.map(email => email.to)).toEqual([[to]]);
      if (index === 3) expect(emails[0]?.subject).toContain("GraphicAudio");
    }
    for (const input of [reading,drama]) {
      const result = await request(input);
      expect(result.status).toBe("ready");
      expect(f.repo.assets.getManifestation(result.manifestationId!)?.language).toBe(input.language);
      expect((await f.playback()).audioOptions.some(row => row.manifestationId === result.manifestationId)).toBe(true);
    }
    expect(f.torrentClient.adds).toHaveLength(2);
    await drainDeliveries(f.repo,0);
    expect(f.db.query(`SELECT count(DISTINCT p.item_id),count(DISTINCT p.version_id) FROM lifecycle_publications p
      JOIN lifecycle_demands d USING(item_id) JOIN lifecycle_items i ON i.id=p.item_id
      WHERE p.status='active' AND i.policy_key<>'default' AND d.withdrawn_at IS NULL`).values()).toEqual([[2,2]]);
  } finally { await f.close(); }
}, 20000);

test.each(["narrated","dramatized"] as const)("a verified %s recording satisfies another request without a new transfer", async edition => {
  const labels=edition==="narrated" ? ["English Read by Jane Reader"] :
    ["English GraphicAudio Part 1 of 2","English GraphicAudio Part 2 of 2"];
  const f=await fixture({onlyCopies:true,copies:labels.map(label=>query+" "+label+" MP3")});
  try {
    await f.caller.library.acquire({...f.params,media:["audio"]});
    await f.until(()=>f.torrentClient.adds.length===labels.length);
    for (const index of labels.keys()) await f.complete("copy"+index);
    await f.until(()=>!!f.repo.assets.editions(f.book.id).audio);
    const original=(await f.playback()).audio!;
    const counts=()=>({searches:f.io.searches,adds:f.torrentClient.adds.length,
      assets:f.db.query("SELECT count(*) FROM assets").values()[0]![0]});
    const before=counts();
    const params={...f.params,edition,language:"en",...(edition==="narrated" && {narrator:"Jane Reader"})};
    const {jobId}=await f.caller.book.requestAudioEdition(params);
    await f.until(()=>f.op(jobId!).status==="done");
    expect(await f.caller.book.requestAudioEdition(params)).toMatchObject({
      jobId,status:"ready",manifestationId:original.manifestationId,
    });
    expect((await f.playback()).audio).toEqual(original);
    expect(counts()).toEqual(before);
    expect(f.db.query(`SELECT count(DISTINCT item_id), count(DISTINCT version_id), count(DISTINCT publisher_id)
      FROM lifecycle_publications WHERE status='active'`).values()).toEqual([[2,1,2]]);
    const shared=f.state(jobId!).versions.find(v=>v.status==="active");
    expect(shared?.reusedFrom).toMatchObject({item:"audio:"+f.book.id,publication:"book:"+original.manifestationId});
    if (edition==="dramatized")
      expect(shared?.content).toMatchObject({kind:"parts",parts:[{position:1},{position:2}]});
    const mismatch=await f.caller.book.requestAudioEdition({...params,language:"es"});
    await f.until(()=>f.op(mismatch.jobId!).status==="waiting");
    expect(f.io.searches).toBeGreaterThan(before.searches);
    expect(f.torrentClient.adds).toHaveLength(labels.length);
    expect((await f.playback()).audio).toEqual(original);
  } finally { await f.close(); }
},20000);

test("a stalled middle part admits only one of two replacements across restart", async () => {
  const title=(n:number)=>query+" English GraphicAudio Part "+n+" of 3 MP3";
  const f=await fixture({onlyCopies:true,copies:[1,2,3].map(title)});
  try {
    const {jobId}=await f.queue("dramatized");
    await f.observing(jobId!);
    expect(f.torrentClient.adds.slice().sort()).toEqual([0,1,2].map(i=>f.hash("copy"+i)).sort());
    for (const i of [0,2]) await f.complete("copy"+i);
    await f.until(()=>f.state(jobId!).inspections.length===2);
    expect((await f.playback()).audio).toBeNull();
    f.discover("a",title(2));
    f.discover("b",title(2));
    const middle=f.torrentClient.records.get(f.hash("copy1"))!.snapshot;
    middle.observedAt=new Date(Date.parse(middle.observedAt)+601_000).toISOString();
    const turn=async()=>{
      using db=openDatabase(f.db.filename);
      const repo=testStores(db);
      using ports=f.io.ports();
      setSystemTime(Math.max(Date.now(),f.op(jobId!).due_ms+1));
      return await operationDispatcher({db,getSettings:()=>repo.settings.ensureSettings(),downloadNetworkAvailable:async()=>true})();
    };
    for (let i=0;i<4 && f.torrentClient.adds.length===3;i++) await turn();
    expect(f.torrentClient.adds).toHaveLength(4);
    const replacement=["a","b"].find(id=>f.hash(id)===f.torrentClient.adds[3])!;
    expect(replacement).toBeDefined();
    expect((await f.queue("dramatized")).jobId).toBe(jobId);
    await turn();
    expect(f.torrentClient.adds).toHaveLength(4);
    expect((await f.playback()).audio).toBeNull();
    await f.complete(replacement);
    await f.published("dramatized",jobId!);
    const edition=f.repo.assets.editions(f.book.id).audio!;
    expect(edition.containers).toHaveLength(3);
    const played=edition.containers.map(asset=>f.repo.assets.getAssetFiles(asset.id)[0]!.path);
    for (const [i,id] of ["copy0",replacement,"copy2"].entries())
      expect(Buffer.from(await Bun.file(played[i]!).arrayBuffer()).equals(f.parts[id]!.bytes)).toBe(true);
    expect(f.torrentClient.adds).toHaveLength(4);
  } finally { await f.close(); }
},20000);
