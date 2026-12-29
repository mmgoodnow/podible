import { forBookAdmission } from "../fixtures/inputs";
import { scenario, book } from "./lifecycle-library";
import { calls, sourceRow, type Offering } from "./lifecycle-client";
import { albumRequest } from "../fixtures/album-family/lifecycle";
import { journal } from "@podible/lifecycle/engine-journal";
import type { Decision } from "@podible/engine/values/engine";
import * as effects from "../../src/worker/lifecycle/effects";
import { assertAssemblyReplay } from "./lifecycle-assembly-replay";
import { rpcContext, rpcToken } from "../fixtures/rpc";
import { dispatchUntil, prepareUpgrade } from "./upgrade";
import * as engine from "@podible/engine/step";
import { expect, setSystemTime, spyOn, test } from "bun:test";
import { requestGrace } from "@podible/engine/retention";
import { AsyncLocalStorage } from "node:async_hooks";
import * as library from "../../src/library/service";
import { join, resolve } from "node:path";
import { readFileSync, statSync } from "node:fs";
import { LostLease } from "../../src/runtime/lease";
import type { WorkerHost } from "../fixtures/native-worker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { itemsRouter } from "../../src/rpc/items-router";
import * as candidates from "@podible/engine/choices";
import * as activation from "@podible/engine/activation";
import * as observation from "@podible/engine/observation";
import { currentEffects } from "../../src/runtime/execution-effects";
import { album, tracks, workId } from "../fixtures/album";
import { fixtureMovie } from "../fixtures/movie-services";
import * as pressure from "../fixtures/pressure";
import { interruptVerifiedPublication, albumJourney, bookJourney, journeyClient, movieJourney, recoveryOffers, testBookJourney, tvJourney } from "../fixtures/journeys";
import { maintenanceJourney } from "../fixtures/journey-retirement";
import { reconcileWithdrawal } from "../fixtures/retirement-sweep";
import { MINIMUM_SEED_SECONDS as minimum } from "../../src/media/torrent-stewardship-types";
import * as controls from "../../src/media/transfer-controls";
import { writeFileSync } from "node:fs";

const journeys = [
  { family:"book", run:bookJourney },
  { family:"movie", run:movieJourney },
  { family:"TV pack", run:tvJourney },
  { family:"synthetic album", run:albumJourney },
] as const;

type Host = Awaited<ReturnType<typeof pressure.fixture>>;

for (const {family} of journeys) test(family + ": protect seeding obligations and retire only the eligible torrent record", async () => {
  await using f = await pressure.fixture();
  using destination = interruptVerifiedPublication(f);
  const albumRun = family === "synthetic album" ? await albumJourney(f) : undefined;
  const acquired = albumRun ?? (family === "book" ? await testBookJourney(f,pressure.clientId)
    : family === "movie" ? await movieJourney(f,pressure.clientId)
    : await tvJourney(f,pressure.clientId));
  const {client,nativeId,items} = acquired;
  const ref = {clientId:client.id,nativeId};
  const {repo,db} = f;
  expect(inventory(f).transfers).toEqual([[nativeId]]);
  expect(db.query(`SELECT p.item_id,t.client_id,t.native_id FROM lifecycle_publications p
    JOIN lifecycle_version_origins v USING(version_id)
    JOIN lifecycle_transfers t ON t.id=v.transfer_id WHERE p.status='active' ORDER BY p.item_id`).values())
    .toEqual([...items].sort().map(item => [item,client.id,nativeId]));
  expect(inventory(f).files.map(([item])=>item)).toEqual([...items].sort());
  const members = await client.files(ref);
  expect(members).toHaveLength(family === "TV pack" ? 2 : 1);
  const files = () => members.map(({path}) => ({inode:statSync(path).ino,bytes:readFileSync(path)}));
  const before = files();
  expect(before.every(file=>file.bytes.length>0)).toBe(true);
  using retire = spyOn(controls,"retireDaemonRecord");
  if (albumRun) {
    const {disc,requestId} = albumRun;
    const services = { itemServices: disc.services };
    using read = spyOn(disc.services.retirement, "read");
    using remove = spyOn(disc.services.retirement, "removeRecord");
    const { jobId } = await rpcContext(repo, rpcToken(repo, f.user.id), services)
      .execute(itemsRouter.routes.withdraw, { requestId });
    expect(jobId).toBeNumber();
    const expired = new Date(Date.now()-(minimum+86400)*1000).toISOString();
    expect(db.run("UPDATE lifecycle_requests SET withdrawn_at=? WHERE withdrawn_at IS NOT NULL",[expired]).changes).toBe(1);
    disc.state.seedSeconds = minimum-1;
    const tick = operationDispatcher({...f.context,...services});
    repo.operations.signalTransfers();
    db.run("UPDATE operations SET due_ms=0 WHERE id=?",[repo.jobs.getJobExecution(jobId!)!.run_id]);
    expect(await tick()).toBe(true);
    expect(disc.rpc.reads).toEqual([nativeId]);
    expect(disc.rpc.sends).toEqual([]);
    expect(retire).toHaveBeenCalledTimes(1);
    expect(retire.mock.calls[0]![1]).toMatchObject({clientId:client.id,hash:nativeId});
    expect(read.mock.calls[0]![0]).toBe(retire.mock.calls[0]![1]);
    expect(remove).not.toHaveBeenCalled();
    expect(disc.records.size).toBe(1);
    expect(files()).toEqual(before);
    retire.mockClear();
    read.mockClear();
    disc.state.seedSeconds = minimum;
    await dispatchUntil(f,services,()=>repo.jobs.getJobStatus(jobId!)==="succeeded");
    const binding = retire.mock.calls[0]![1];
    expect(read.mock.calls[0]![0]).toBe(binding);
    expect(remove).toHaveBeenCalledTimes(1);
    expect(remove.mock.calls[0]![0]).toBe(binding);
    expect(read.mock.calls.at(-1)![0]).toBe(binding);
    expect(disc.removals).toEqual(["original"]);
    expect(disc.records.size).toBe(0);
    expect(disc.rpc.sends).toHaveLength(1);
    expect(db.query("SELECT item_id FROM lifecycle_events WHERE event='retired' ORDER BY item_id").values().flat())
      .toEqual([...items].sort());
  } else {
    const media = family === "book" ? "books" : family === "movie" ? "movies" : "tv";
    const {state,pass,daemon} = await maintenanceJourney(f,client,nativeId,media);
    using read = spyOn(daemon, "read");
    using remove = spyOn(daemon, "removeRecord");
    await pass();
    expect(state.reads.length).toBeGreaterThan(0);
    expect(new Set(state.reads)).toEqual(new Set([minimum-1]));
    expect(state.removed).toEqual([]);
    expect(remove).not.toHaveBeenCalled();
    expect(repo.testRequests.pending().map(test=>test.phase)).toEqual(["released"]);
    expect(inventory(f).files.map(([item])=>item)).toEqual([...items].sort());
    expect(files()).toEqual(before);
    state.seconds = minimum;
    await pass();
    if (media==="books") {
      expect(repo.testRequests.pending().map(test=>test.phase)).toEqual(["released"]);
      expect(inventory(f).files.map(([item])=>item)).toEqual(items);
    } else {
      expect(repo.testRequests.pending().map(test=>test.phase)).toEqual(["withdrawn"]);
      await reconcileWithdrawal(repo, media, client.id, false);
    }
    expect(state.removed).toEqual([]);
    expect(remove).not.toHaveBeenCalled();
    read.mockClear();
    retire.mockClear();
    if (media==="books") setSystemTime(Date.now()+requestGrace+5000);
    try { await pass(); } finally { if (media==="books") setSystemTime(); }
    expect(state.removed).toEqual([nativeId]);
    const binding = retire.mock.calls[0]![1];
    expect(read.mock.calls.filter(([candidate]) => candidate === binding).length).toBeGreaterThanOrEqual(2);
    expect(remove).toHaveBeenCalledTimes(1);
    expect(remove.mock.calls[0]![0]).toBe(binding);
    expect(state.absent).toBe(1);
    expect(repo.registrations.review({clientId:client.id,infoHash:nativeId}).status).toBe("retired");
    if (media==="books") {
      await f.reopen();
      await pass();
      expect(f.repo.testRequests.pending().map(test=>test.phase)).toEqual(["withdrawn"]);
      expect(inventory(f).files).toEqual([]);
    }
    await pass();
    expect(f.repo.testRequests.pending()).toEqual([]);
    expect(() => f.repo.registrations.assertWritable({clientId:client.id,infoHash:nativeId})).toThrow("admission is blocked");
  }
  expect(retire).toHaveBeenCalledTimes(1);
  const result = retire.mock.results[0]!;
  if (result.type !== "return") throw Error("Shared removal did not return");
  expect(await result.value).toMatchObject({status:"retired"});
  const [[daemon,binding]] = retire.mock.calls;
  expect(daemon.clientId).toBe(client.id);
  expect(binding).toMatchObject({clientId:client.id,hash:nativeId});
  expect(members.every(({path})=>path.startsWith(binding.directory+"/"))).toBe(true);
  expect(files()).toEqual(before);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

function expectBookWriter(f:Host, writer:number, hashes:string[]) {
  expect(f.db.query("SELECT id FROM operations WHERE kind IN ('download','import')").all()).toEqual([]);
  expect(f.repo.jobs.getJob(writer)).toMatchObject({type:"acquisition",status:"succeeded"});
  const downloads = f.repo.downloads.listDownloads(writer);
  expect(downloads.map(row=>row.info_hash)).toEqual(hashes);
  for (const [index,row] of downloads.entries()) {
    const output = f.repo.assets.findAssetByProducer(writer,row.part);
    if (index === hashes.length-1)
      expect(output).toMatchObject({source_release_id:row.release_id});
    else expect(output).toBeNull();
  }
}

// Restart during the first download, then again after the client accepts the alternate.

for (const { family } of journeys) for (const late of [false,true]) test(family + (late
  ? ": discover a new replacement after a stall and recover its lost reply"
  : ": recover a stalled offer and reconcile the alternate after restart"), async () => {
  await using f = await pressure.fixture();
  const paths = new Map<string,Set<string>>();
  const sequence:string[] = [];
  const instrumentation = globalThis as typeof globalThis & {
    architecturePath():string[];
    architectureWrites(db:Host["db"]):{
      collect():{effect:string;identity:string;evidence:string}[];
      persisted():{effect:string;identities:string[]}[];
    };
    architectureGenerators:AsyncLocalStorage<{site?:string}>;
  };
  const audit = () => process.env.PODIBLE_TRACE_DIR ? instrumentation.architectureWrites(f.db) : undefined;
  let observer = audit();
  const writes:ReturnType<NonNullable<typeof observer>["collect"]> = [];
  async function reopen() {
    if (observer) writes.push(...observer.collect());
    await f.reopen();
    observer = audit();
  }
  function trace(effect:string) {
    if (!process.env.PODIBLE_TRACE_DIR) return;
    sequence.push(effect);
    const path = instrumentation.architecturePath();
    const routes = paths.get(effect) ?? new Set<string>();
    const driven = instrumentation.architectureGenerators.getStore();
    routes.add(JSON.stringify({driven:!!driven,path}));
    paths.set(effect,routes);
  }
  const step = engine.step;
  using searches = spyOn(engine, "step").mockImplementation((state, input) => {
    const decision = step(state, input);
    if (decision.effects.some(effect => effect.action.kind === "search")) trace("discover");
    return decision;
  });
  let deferred = false;
  const probing = new AsyncLocalStorage<boolean>();
  const probe = candidates.replacementAvailable;
  using probes = spyOn(candidates,"replacementAvailable").mockImplementation(input =>
    probing.run(true,() => { trace("replace"); return probe(input); }));
  const outage = () => {
    expect(probing.getStore()).toBe(true);
    deferred = true;
  };
  const { services:ports, failed, alternate, items, root, bytes, bind, io, writer } = await recoveryOffers(f, family, late ? outage : undefined);
  using providers = bind?.();
  const services: Partial<WorkerHost> = ports;
  const client = journeyClient(services);
  // Observe the durable selection and the corresponding call at the live
  // effect boundary. A restored plan without a committed intent cannot add.
  const registering = new AsyncLocalStorage<{ registration: string; selection: string[] }>();
  const sends: { registration:string; selection:string[] }[] = [];
  const confirmed:string[] = [];
  const execute = effects.execute;
  using commands = spyOn(effects, "execute").mockImplementation(async (action, session, boundary) => {
    if (action.kind !== "add" && action.kind !== "reconcile") return execute(action,session,boundary);
    const intent = session.last!.effects[0]!;
    const original = action.kind === "add" ? intent.id : action.original;
    const saved = f.db.query<{ decision:string }, [string]>(`SELECT decision FROM lifecycle_engine_events
      WHERE decision->>'$.effects[0].id'=?`).get(original);
    if (!saved) throw Error("Transfer without a committed decision");
    const decision: Decision = JSON.parse(saved.decision);
    const add = decision.effects[0]!.action;
    if (add.kind !== "add") throw Error("Unexpected transfer intent");
    expect(add.placement).toEqual(action.placement);
    if (action.kind === "add") expect(add).toEqual(action);
    const registration = add.expected.revision;
    const selection = decision.changes.flatMap(c => c.kind === "set-attempt" &&
      c.attempt.phase === "adding" && c.attempt.release === add.release ? [c.attempt.item] : []).sort();
    if (action.kind === "add" && selection.length) trace("select");
    const result = await registering.run({registration,selection}, () => execute(action,session,boundary));
    if (result.result.kind === "transfer") {
      expect(result.result.value.id).toBe("torrent:"+add.placement.client+":"+registration);
      confirmed.push(registration);
    }
    return result;
  });
  const promoted: string[][] = [];
  const activate = activation.activateVerified;
  using publications = spyOn(activation,"activateVerified").mockImplementation(input =>
    activate({
      ...input,
      promote(verified) {
        expect(f.db.inTransaction).toBe(true);
        const result = input.promote(verified);
        trace("promote");
        promoted.push([...verified].sort());
        return result;
      },
    }));
  const adds: string[] = [];
  function accepted(id:string) {
    adds.push(id);
    if (id === alternate) throw Error("Lost alternate reply");
  }
  let at = Date.now();
  function stall<T extends observation.TransferObservation>(row:T) {
    at += 11 * 60_000;
    return { ...row, complete:false, state:"downloading" as const, bytesDone:0,
      downloadBytesPerSecond:0, observedAt:new Date(at).toISOString() };
  }
  const video = services.movieServices?.client ?? services.tvServices?.client;
  // Video fixtures already advance their own stall clocks.
  if (!video) {
    const inspect = client.inspect.bind(client);
    client.inspect = async (ref, files) => {
      const row = await inspect(ref, files);
      return ref.nativeId === failed && row.state !== "inactive" ? stall(row) : row;
    };
  }
  const add = client.ensureAdded.bind(client);
  client.ensureAdded = async input => {
    trace("add");
    const sent = registering.getStore();
    if (!sent) throw Error("Client add outside the engine effect");
    sends.push(sent);
    const ref = await add(input);
    accepted(ref.nativeId);
    return ref;
  };
  using removal = spyOn((services.bookTorrentClient ?? video ?? services.itemServices!.client),"removeRecord");
  using retirement = services.itemServices && spyOn(services.itemServices.retirement,"removeRecord");
  using pause = video ? spyOn(video,"quiesce") : undefined;
  const waiting = () => f.db.query(`SELECT o.state_json FROM operations o
    JOIN lifecycle_acquisition_transfers x ON o.id='acquisition:' || x.acquisition_id
    JOIN lifecycle_transfers t ON t.id=x.transfer_id
    WHERE o.status='waiting' AND o.kind='acquisition' AND t.native_id=?`).values(failed);
  await dispatchUntil(f,services,() => waiting().length === 1);
  if (observer) {
    // Verify the admission trace before the first restart, even when no
    // alternate can be selected. A lease update must not create a new link.
    const links = f.db.query(`SELECT a.id,o.id,o.receipt FROM lifecycle_acquisitions a
      JOIN operations o ON o.id='acquisition:'||a.id AND o.kind='acquisition'
      WHERE o.input_json->>'$.acquisitionId'=a.id`).values();
    expect(links).toHaveLength(1);
    expect(observer.collect().filter(row=>row.effect==="link").map(row=>JSON.parse(row.identity))).toEqual(links);
  }
  expect(searches.mock.results.some(r => r.type === "return" && r.value.effects.some(e => e.action.kind === "search"))).toBe(true);
  const first = waiting();
  expect(adds).toEqual([failed]);
  expect(inventory(f).files).toEqual([]);
  await reopen();
  expect(waiting()).toEqual(first);
  if (late) {
    await dispatchUntil(f,services,() => deferred);
    expect(waiting()).toHaveLength(1);
    expect(adds).toEqual([failed]);
    expect(f.db.query("SELECT sequence FROM lifecycle_events WHERE event='candidate-rejected'").values()).toEqual([]);
    if (pause) expect(pause).not.toHaveBeenCalled();
    await reopen();
  }

  const run = () => dispatchUntil(f,services,() => inventory(f).files.length === items.length);
  await expect(run()).rejects.toThrow("Lost alternate reply");
  expect(adds).toEqual([failed,alternate]);
  const holds = () => f.repo.registrations.state({clientId:client.id,infoHash:alternate}).users;
  const revision = () => f.repo.registrations.state({clientId:client.id,infoHash:alternate}).useRevision;
  const pendingRevision = revision();
  const pendingHold = holds();
  expect(pendingHold).toHaveLength(1);
  const pending = inventory(f);
  expect(pending.files).toEqual([]);
  const rejected = () => f.db.query(`SELECT item_id, reference ->> '$.reason', reference ->> '$.action'
    FROM lifecycle_events WHERE event='candidate-rejected' ORDER BY item_id`).values();
  const decisions = [...items].sort().map(id => [id,"stalled","next"]);
  expect(rejected()).toEqual(decisions);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications").values()).toEqual([]);
  await reopen();
  expect(inventory(f)).toEqual(pending);
  expect(holds()).toEqual(pendingHold);
  await run();
  await reopen();
  if (io) expect(io.searches).toBe(late ? 3 : 1);
  expect(holds()).toEqual([]);
  expect(revision()).toBe(pendingRevision + 1);
  expect(adds).toEqual([failed,alternate]);
  expect(removal).not.toHaveBeenCalled();
  if (retirement) expect(retirement).not.toHaveBeenCalled();
  if (pause) expect(pause.mock.calls.map(([ref]) => ref.nativeId)).toEqual([failed]);
  expect(rejected()).toEqual(decisions);
  expect(f.db.query("SELECT native_id FROM lifecycle_transfers ORDER BY native_id").values().flat())
    .toEqual([failed,alternate].sort());
  expect(f.db.query("SELECT DISTINCT version_id FROM lifecycle_publications").values()).toHaveLength(1);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='staged'").values()).toEqual([]);
  expect(f.db.query(`SELECT p.item_id,t.native_id FROM lifecycle_publications p
    JOIN lifecycle_version_origins v USING(version_id)
    JOIN lifecycle_transfers t ON t.id=v.transfer_id WHERE p.status='active' ORDER BY p.item_id`).values())
    .toEqual([...items].sort().map(id => [id,alternate]));
  const after = inventory(f);
  if (writer !== undefined) expectBookWriter(f,writer,[failed,alternate]);
  expect(after.files.map(row => row[0])).toEqual([...items].sort());
  for (const [item,,file] of after.files) {
    const row = f.db.query<{path:string}, [string]>("SELECT path FROM lifecycle_files WHERE id=?").get(String(file))!;
    expect(readFileSync(resolve(root,row.path))).toEqual(bytes[items.indexOf(String(item))]!);
  }
  expect({ sends, confirmed, promoted }).toEqual({
    sends:[failed,alternate].map(registration => ({ registration, selection:[...items].sort() })),
    confirmed:[failed,alternate],
    promoted:[[...items].sort()],
  });
  if (process.env.PODIBLE_TRACE_DIR) {
    writes.push(...observer!.collect());
    for (const {effect,identities} of observer!.persisted()) {
      const rows = writes.filter(row=>row.effect===effect);
      const complete = JSON.stringify(rows.map(row=>row.identity).sort()) === JSON.stringify(identities.sort());
      // Persist sites and proof of coverage, never the raw application keys.
      paths.set(effect,new Set(rows.map(row=>JSON.stringify({...JSON.parse(row.evidence),complete}))));
    }
    writeFileSync(join(process.env.PODIBLE_TRACE_DIR,family+"-"+(late?"late":"saved")+".json"),
      JSON.stringify({sequence,
        ...Object.fromEntries([...paths].map(([key,set])=>[key,[...set].sort().map(s=>JSON.parse(s))]))}),{flag:"wx"});
  }
}, 15000);

function inventory(f: Host) {
  return {
    operations:f.db.query("SELECT id FROM operations ORDER BY id").values(),
    attempts:f.db.query("SELECT id FROM lifecycle_acquisitions ORDER BY id").values(),
    transfers:f.db.query("SELECT native_id FROM lifecycle_transfers ORDER BY id").values(),
    files:f.db.query(`SELECT item_id,version_id,file_id FROM lifecycle_publications
      JOIN lifecycle_version_files USING(item_id,version_id) WHERE status='active' ORDER BY item_id,file_id`).values(),
  };
}

function claims(f: Host, userId: number) {
  return f.db.query<{id:string; item_id:string}, [number]>(`SELECT d.id,d.item_id FROM lifecycle_demands d
    JOIN lifecycle_publications p USING(item_id) WHERE d.user_id=? AND d.withdrawn_at IS NULL
    AND p.status='active' ORDER BY d.item_id`).all(userId);
}

// Kill the real worker first after the client accepts the add, then after
// the destination has proven every file but before the activation commits.
for (const { family } of journeys) test(family + ": recover a lost add and interrupted publication, verify every requested item and reuse it for shared demand", async () => {
  await using f = await pressure.fixture();
  using offline = spyOn(globalThis, "fetch").mockRejectedValue(Error("Unexpected network request"));
  const app = await scenario(f, "recover-copy-" + family, family === "synthetic album");
  const { repo, db, root } = f;
  const other = repo.identity.upsertUser({ provider:"local", providerUserId:"second", username:"second", isAdmin:false });
  const users = [f.user.id, other.id];
  const episodeKeys = ["tvdb:7001", "tvdb:7002"];
  const tv = app.tv.entry();
  tv.episodes = tv.episodes.filter(e => episodeKeys.includes(e.key));
  app.tv.setEntry(tv);
  const bookId = family === "book" ? repo.catalog.createBook(book).id : undefined;
  if (family === "synthetic album")
    await app.present([{ media:"audio", title:"Sunburst Tracks 1-3 of 3 M4B", path:"Sunburst Tracks 1-3 of 3.m4b", file:"audio.m4b" }]);
  async function request(person: number) {
    if (bookId) {
      repo.catalog.recordRequest(bookId, users[person]!);
      return library.admitBookFormats(forBookAdmission(repo), bookId, ["audio"]);
    }
    if (family === "movie") return app.rpc("movies.request", { tmdbId:fixtureMovie.tmdbId }, person);
    if (family === "synthetic album") return app.rpc("items.request", albumRequest, person);
    // A repeat of an already available season is valid at the admission
    // boundary even when the public selector hides the available season.
    if (!app.active().length) return app.rpc("tv.request", { tmdbId:70, seasonNumbers:[1] }, person);
    const selected = repo.tv.requestSeasons(users[person]!, repo.tv.entries()[0]!, f.settings.movies.qualityPolicy, [1]);
    expect(repo.tv.missingEpisodes(selected.requestId)).toEqual([]);
    expect(repo.jobs.admit({ kind:"tv", requestId:selected.requestId, reason:"initial", seasons:true }).all).toEqual([]);
  }
  await request(0);
  const requested = db.query<{item:string},[]>(
    "SELECT DISTINCT item_id AS item FROM lifecycle_acquisition_items WHERE reserved=1 ORDER BY item_id")
    .all().map(row => row.item);
  if (bookId) expect(requested).toEqual(["audio:"+bookId]);
  expect(requested).toHaveLength(family === "TV pack" ? 2 : 1);
  const acquisitions = db.query<{id:string},[]>("SELECT id FROM lifecycle_acquisitions").all();
  expect(acquisitions).toHaveLength(1);
  const { id } = acquisitions[0]!;
  const decisions = () => journal(db,id).read().flatMap(row => row.decision ? [JSON.parse(row.decision) as Decision] : []);
  const effects = () => decisions().flatMap(d => d.effects);
  const activeChanges = () => decisions().flatMap(d => d.changes.filter(c => c.kind === "activate"));
  await app.run("crash");
  const add = effects().at(-1)!;
  const accepted = calls(root).filter(c => c.kind === "accepted");
  expect(accepted).toHaveLength(1);
  const { subject: nativeId, pid } = accepted[0]!;
  expect(add.action).toMatchObject({ kind:"add", expected:{revision:nativeId} });
  expect(app.active()).toEqual([]);
  expect(inventory(f).transfers).toEqual([]);
  await app.run("crash-before-activation");
  const interrupted = calls(root).filter(c => c.kind === "interrupted-activation");
  expect(interrupted).toHaveLength(1);
  expect(activeChanges()).toEqual([]);
  expect(app.active()).toEqual([]);
  const intent = effects().filter(e => e.action.kind === "reconcile");
  expect(intent).toHaveLength(1);
  expect(intent[0]!.action).toMatchObject({original:add.id});
  const observations = calls(root).filter(c => c.kind === "inspect-client" && c.subject === nativeId);
  expect(observations).toHaveLength(1);
  expect(observations[0]!.pid).not.toBe(pid);
  expect(inventory(f).transfers).toEqual([[nativeId]]);
  await app.run();
  expect(activeChanges()).toEqual(JSON.parse(interrupted[0]!.subject));
  expect(activeChanges().map(c => c.item).sort()).toEqual(requested);
  expect(app.active()).toEqual(requested);
  expect(effects().filter(e => e.action.kind === "add")).toEqual([add]);
  expect(effects().filter(e => e.action.kind === "inspect")).toHaveLength(1);
  expect(app.count("add-request")).toBe(1);
  expect(app.count("accepted")).toBe(1);
  expect(app.sql("SELECT item_id FROM lifecycle_publications WHERE status='staged'")).toEqual([]);
  const before = inventory(f);
  expect([...new Set(before.files.map(row => row[0]))]).toEqual(requested);
  const origins = app.sql(`SELECT p.item_id,t.native_id FROM lifecycle_publications p
    JOIN lifecycle_version_origins v USING(version_id)
    JOIN lifecycle_transfers t ON t.id=v.transfer_id WHERE p.status='active' ORDER BY p.item_id`);
  expect(origins).toEqual(requested.map(item => [item,nativeId]));
  const { journals } = await assertAssemblyReplay(db);
  expect(journals).toHaveLength(1);
  expect(journals[0]).toMatchObject({ acquisitionId: id, adds: 1, phase: "satisfied" });
  expect(journals[0]!.replayed).toBe(journals[0]!.turns);
  expect([...journals[0]!.activated].sort()).toEqual(requested);
  const original = claims(f,f.user.id);
  expect(original.map(c => c.item_id)).toEqual(requested);
  expect(claims(f,other.id)).toEqual([]);
  const attempts = app.count("inspect-client");
  await request(0);
  expect(inventory(f)).toEqual(before);
  await request(1);
  await app.run();
  await f.reopen();
  expect(claims(f,f.user.id)).toEqual(original);
  const shared = claims(f,other.id);
  expect(shared.map(c => c.item_id)).toEqual(requested);
  expect(new Set([...original,...shared].map(c => c.id)).size).toBe(2);
  expect(inventory(f)).toEqual(before);
  expect(calls(root).filter(c => c.kind === "add-request")).toHaveLength(1);
  expect(calls(root).filter(c => c.kind === "inspect-client")).toHaveLength(attempts);
  expect(offline).not.toHaveBeenCalled();
}, 45_000);

for (const { family } of journeys) test(family + ": cross-seed exact published files after a lost seed-only reply", async () => {
  await using f = await pressure.fixture();
  using offline = spyOn(globalThis,"fetch").mockRejectedValue(Error("Unexpected network request"));
  const {repo,root} = f;
  const app = await scenario(f,"seed-recovery-"+family,family==="synthetic album");
  const media = family==="movie" ? "movie" : family==="TV pack" ? "tv" : "audio";
  const title = family==="book" ? "Low Tide Reed M4B" : family==="movie" ? "A Fixture Film 2024 1080p WEB" :
    family==="TV pack" ? "A Work S01E01-E02 1080p WEB" : "Sunburst Tracks 1-3 of 3 M4B";
  const offers: Offering[] = ["North","South"].map(provider => ({
    title,media,provider,path:title+" "+provider+(media==="audio" ? ".m4b" : ".mkv"),
    file:media==="audio" ? "audio.m4b" : "video.mkv",
  }));
  await app.present(offers);
  if (family==="book") {
    const id = repo.catalog.createBook(book).id;
    repo.catalog.recordRequest(id,f.user.id);
    library.admitBookFormats(forBookAdmission(repo),id,["audio"]);
  } else if (family==="movie") await app.rpc("movies.request",{tmdbId:fixtureMovie.tmdbId});
  else if (family==="synthetic album") await app.rpc("items.request",albumRequest);
  else {
    const entry = app.tv.entry();
    entry.episodes = entry.episodes.filter(e=>["tvdb:7001","tvdb:7002"].includes(e.key));
    app.tv.setEntry(entry);
    await app.rpc("tv.request",{tmdbId:70,seasonNumbers:[1]});
  }
  await app.run("crash-linked-add");
  const before = inventory(f);
  expect(before.files).toHaveLength(family==="TV pack" ? 2 : 1);
  expect(before.attempts).toHaveLength(1);
  const accepted = () => calls(root).filter(c=>c.kind==="accepted").map(c=>c.subject);
  const hashes = offers.map(o=>sourceRow(root,o).infoHash!).sort();
  expect(new Set(hashes).size).toBe(2);
  expect(accepted().sort()).toEqual(hashes);
  const seed = accepted()[1]!;
  expect(app.count("seed-start")).toBe(0);
  expect(app.count("linked-add")).toBe(1);
  const pending = () => app.sql(`SELECT t.native_id,s.file_id,s.seeded_at IS NOT NULL
    FROM lifecycle_seed_files s JOIN lifecycle_transfers t ON t.id=s.transfer_id
    WHERE s.acquisition_id IS NULL AND s.operation_id IS NOT NULL ORDER BY s.file_id`);
  const ids = [...new Set(before.files.map(row=>row[2]))].sort();
  expect(pending()).toEqual(ids.map(id=>[seed,id,0]));
  await app.run();
  expect(app.count("linked-add")).toBe(1);
  expect(app.count("add-request")).toBe(2);
  expect(app.count("seed-start")).toBe(1);
  expect(app.count("client-recheck")).toBe(0);
  expect(app.turns().map(row=>row[2])).toContain("reuse-reconcile");
  expect(pending()).toEqual(ids.map(id=>[seed,id,1]));
  expect(inventory(f).files).toEqual(before.files);
  expect(inventory(f).attempts).toEqual(before.attempts);
  expect(offline).not.toHaveBeenCalled();
  expect(app.sql("PRAGMA foreign_key_check")).toEqual([]);
},45_000);

for (const { family } of journeys) test(family + ": resume a partial upgrade across restarts without replacing the transfer", async () => {
  await using f = await pressure.fixture();
  const upgrade = await prepareUpgrade(f, family, false);
  const { job, nativeId, items, root, replacement } = upgrade;
  const services: Partial<WorkerHost> = upgrade.services;
  const before = inventory(f);
  const notices = () => f.db.query("SELECT key FROM app_state WHERE key GLOB 'notifications:delivery:v1:event:*' ORDER BY key").values();
  const initialNotices = notices();
  expect(initialNotices.length).toBeGreaterThan(0);
  let bytes = 7;
  const partial = (row: observation.TransferObservation) => ({
    state:"downloading" as const, complete:false, downloadBytesPerSecond:1, bytesDone:bytes,
    observedAt:new Date(Date.parse(row.observedAt) + bytes).toISOString(),
  });
  // Change only the external client's report. Registration, parking and
  // resumption all run through the dispatcher, including after database reopen.
  const client = journeyClient(services);
  const inspect = client.inspect.bind(client);
  client.inspect = async (ref, files) => {
    const row = await inspect(ref, files);
    return bytes && ref.nativeId === nativeId && row.complete ? { ...row, ...partial(row) } : row;
  };
  using add = spyOn(client,"ensureAdded");
  using observe = spyOn(observation,"observeTransfers");
  const progress = () => f.db.query<{ started:number; done:number }, [string]>(`
    SELECT json_extract(m.value,'$.saved.progress.startedAt') started,
           json_extract(m.value,'$.saved.progress.lastBytes') done
    FROM operations o, json_each(o.state_json,'$.members') m
    WHERE o.status='waiting' AND o.stage='observe-transfer' AND json_extract(m.value,'$.nativeId')=?`).get(nativeId);
  const advance = () => dispatchUntil(f,services,() => progress()?.done === bytes);
  await advance();
  const first = progress()!;
  expect(first.started).toBeInteger();
  const pending = inventory(f);
  expect(pending.files).toEqual(before.files);
  expect(pending.transfers).toEqual([...before.transfers,[nativeId]]);
  await f.reopen();
  expect(progress()).toEqual(first);
  observe.mockClear();
  bytes = 14;
  await advance();
  expect(observe).toHaveBeenCalled();
  await f.reopen();
  expect(progress()).toEqual({ started:first.started, done:bytes });
  expect(inventory(f)).toEqual(pending);
  observe.mockClear();
  bytes = 0;
  await dispatchUntil(f,services,() => f.repo.jobs.getJobStatus(job) === "succeeded" &&
    inventory(f).files.every(row => !before.files.some(old => old[1] === row[1])));
  await f.reopen();
  expect(progress()).toBeNull();
  expect(notices()).toEqual(initialNotices);
  expect(observe).toHaveBeenCalled();
  expect(add.mock.calls).toHaveLength(1);
  if (family === "book") expectBookWriter(f,job,[nativeId]);
  const after = inventory(f);
  expect(after.attempts).toEqual(pending.attempts);
  expect(after.transfers).toEqual(pending.transfers);
  expect(after.files.map(row => row[0])).toEqual([...items].sort());
  for (const [item,,file] of after.files) {
    const row = f.db.query<{path:string}, [string]>("SELECT path FROM lifecycle_files WHERE id=?").get(String(file))!;
    expect(readFileSync(resolve(root,row.path))).toEqual(replacement[items.indexOf(String(item))]!);
  }
}, 15000);

for (const { family } of journeys) test(family + ": keep the original through interrupted upgrade verification and promote only verified coverage", async () => {
  await using f = await pressure.fixture();
  const { services, job, items, nativeId, root, replacement } = await prepareUpgrade(f, family);
  const expected = [...items].sort();
  const before = inventory(f);
  expect(before.files.map(row => row[0])).toEqual(expected);
  const paths = (files: typeof before.files) => files.map(row => {
    const file = f.db.query<{path:string}, [string]>("SELECT path FROM lifecycle_files WHERE id=?").get(String(row[2]))!;
    return resolve(root,file.path);
  });
  const original = paths(before.files);
  const bytes = original.map(path => readFileSync(path));
  const writer=f.repo.jobs.getJobExecution(job)!.run_id.slice("acquisition:".length);
  const proofs=()=>f.db.query(`SELECT event->>'$.receipt.result.value.result.proof'
    FROM lifecycle_engine_events WHERE acquisition_id=? AND event->>'$.receipt.result.kind'='publication'
      AND event->>'$.receipt.result.value.result.kind'='ready' ORDER BY turn`).values(writer).flat();
  using registration = spyOn(effects,"execute");
  using destination = interruptVerifiedPublication(f,()=>expect(inventory(f).files).toEqual(before.files));
  const run = () => dispatchUntil(f,services,() => {
    const { files } = inventory(f);
    return f.repo.jobs.getJobStatus(job) === "succeeded" && files.length === items.length &&
      files.every(row => !before.files.some(old => old[1] === row[1]));
  });
  await expect(run()).rejects.toBeInstanceOf(LostLease);
  const saved=proofs();
  expect(saved).toEqual([expect.any(String)]);
  const pending = inventory(f);
  expect(pending.files).toEqual(before.files);
  expect(pending.transfers).toEqual([...before.transfers,[nativeId]]);
  await f.reopen();
  expect(inventory(f)).toEqual(pending);
  expect(original.map(path => readFileSync(path))).toEqual(bytes);
  await run();
  expect(proofs()).toHaveLength(items.length);
  expect(proofs()[0]).toEqual(saved[0]);
  expect(f.db.query(`SELECT c.value->>'$.item' FROM lifecycle_engine_events e, json_each(e.decision,'$.changes') c
    WHERE e.acquisition_id=? AND c.value->>'$.kind'='activate' ORDER BY 1`).values(writer).flat()).toEqual(expected);
  expect(registration.mock.calls.flatMap(([action]) => action.kind === "add" ? [action.expected.revision] : [])).toEqual([nativeId]);
  await f.reopen();
  if (family === "book") expectBookWriter(f,job,[nativeId]);
  const after = inventory(f);
  expect(after.transfers).toEqual(pending.transfers);
  expect(after.attempts).toEqual(pending.attempts);
  expect(after.files.map(row => row[0])).toEqual(expected);
  expect(new Set(after.files.map(row => row[1])).size).toBe(1);
  expect(before.files.some(row => row[1] === after.files[0]![1])).toBe(false);
  expect(original.map(path => readFileSync(path))).toEqual(bytes);
  expect(paths(after.files).map(path => readFileSync(path))).toEqual(expected.map(id => replacement[items.indexOf(id)]!));
  expect(f.db.query("SELECT id FROM lifecycle_versions").values()).toHaveLength(new Set(before.files.map(row => row[1])).size + 1);
  expect(f.db.query(`SELECT a.status FROM lifecycle_acquisitions a
    WHERE a.reason='upgrade' OR EXISTS (SELECT 1 FROM lifecycle_release_sources s
      WHERE s.acquisition_id=a.id AND s.reason='upgrade')`).values()).toEqual([["finished"]]);
  expect(f.db.query("SELECT item_id FROM lifecycle_publications WHERE status='staged'").values()).toEqual([]);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
}, 15000);
