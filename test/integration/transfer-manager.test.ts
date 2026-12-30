import { expect, spyOn, test } from "bun:test";
import { createHash } from "node:crypto";
import { adoptManagedObject } from "../../src/media/managed-object";
import { chmod, mkdir, stat, writeFile } from "node:fs/promises";
import path from "node:path";
import { downloadObservation } from "../../src/media/download-observation";
import { pauseIfUnneeded, recheckDownload, resumeDownload } from "../../src/media/transfer-controls";
import { TorrentNotFoundError, type TorrentSnapshot } from "../../src/media/torrent-client";
import { execute } from "../../src/worker/lifecycle/effects";
import { step } from "@podible/engine/step";
import { restore } from "../../src/runtime/lifecycle-session";
import { offer } from "../fixtures/lifecycle-feed";
import { transferAction } from "../fixtures/transfer-action";

test.each(["add","lost reply"])("a block during %s records custody without starting or accepting the transfer", async phase => {
  await using f = await transferAction();
  if (phase === "lost reply") {
    f.client.failAddReplyOnce = true;
    await expect(f.send()).rejects.toThrow("Lost add acknowledgment");
    f.lost();
  }
  f.host.blocked = (_,hash) => f.client.adds.length > 0 && hash === f.ref.nativeId;
  const decision = await f.feed.reply();
  expect(f.client.resumes).toEqual([]);
  expect(f.client.adds).toEqual([f.ref.nativeId]);
  const {state} = f.feed.session();
  expect(state.transfers).toMatchObject([{release:f.add.release,authority:"managed",state:"stopped"}]);
  expect(state.attempts).toMatchObject([{phase:"rejected",reason:"unapproved",transfer:state.transfers[0]!.id}]);
  expect(state.admissions).toMatchObject([{release:f.add.release,approval:"denied"}]);
  expect(state.wakes.some(w => w.why === "transfer-poll")).toBe(false);
  expect(decision.effects).toEqual([]);
  // Replay the receipt using only the journal. No live block lookup is available.
  const entries = f.feed.entries.slice();
  entries[entries.length-1] = {...entries.at(-1)!,decision:null};
  const replay = restore("1:0",entries);
  expect(step(replay.state,replay.input)).toEqual(decision);
  const approval = () => f.feed.session().state.admissions.find(a=>a.release===f.add.release)?.approval;
  await f.feed.observe([offer(2)]);
  expect(approval()).toBe("denied");
  await f.feed.observe([offer(1)]);
  expect(approval()).toBe("denied");
  f.host.blocked = () => false;
  await f.feed.observe([offer(1)]);
  expect(approval()).toBe("granted");
  expect(f.client.resumes).toEqual([]);
});

test("an eligible pinned retry binds a lost add reply without a second add, but not on conflict", async () => {
  await using f = await transferAction();
  using send = spyOn(f.client, "ensureAdded");
  f.client.failAddReplyOnce = true;
  await expect(f.send()).rejects.toThrow("Lost add acknowledgment");
  f.lost();
  const {snapshot} = f.client.records.get(f.ref.nativeId)!;
  snapshot.location = {...f.location,relativePath:"moved"};
  await expect(f.feed.reply()).rejects.toThrow("identity or destination mismatch");
  expect(f.feed.session().state.transfers).toEqual([]);
  expect(f.client.resumes).toEqual([]);
  snapshot.location = f.location;
  const inspect = spyOn(f.client, "inspect");
  await f.feed.reply();
  expect(inspect).toHaveBeenCalledWith(f.ref,[{path:"Orchard S01E01 1080p.mkv",size:3}]);
  const {transfers,attempts} = f.feed.session().state;
  expect(transfers).toEqual([expect.objectContaining({release:f.add.release,placement:f.add.placement})]);
  expect(attempts).toEqual([expect.objectContaining({phase:"receiving",transfer:transfers[0]!.id})]);
  expect(send).toHaveBeenCalledTimes(1);
});

test("an eligible pinned retry adds only after definitive absence", async () => {
  await using f = await transferAction();
  const calls: string[] = [];
  const inspect = f.client.inspect.bind(f.client);
  const pending = spyOn(f.client,"inspect");
  pending.mockImplementationOnce(async () => { calls.push("offline"); throw Error("Offline"); });
  await expect(f.send()).rejects.toThrow("Offline");
  expect(f.client.adds).toEqual([]);
  pending.mockImplementationOnce(async ref => {
    expect(ref).toEqual(f.ref);
    calls.push("absent");
    return inspect(ref);
  });
  f.client.beforeAdd = () => { calls.push("add"); };
  await f.send();
  expect(calls).toEqual(["offline","absent","add"]);
  expect(f.client.adds).toEqual([f.ref.nativeId]);
  await expect(f.send()).rejects.toThrow("Unexpected existing registration");
  expect(calls).toEqual(["offline","absent","add"]);
});

test("reconciliation cannot re-add an absent torrent or adopt a different client", async () => {
  await using f = await transferAction();
  f.lost();
  const {io} = f.host;
  const id = io.client.id;
  io.client = {...io.client,id:"other-client",inspect:f.client.inspect.bind(f.client),
    ensureAdded:f.client.ensureAdded.bind(f.client), resume:f.client.resume.bind(f.client)};
  await expect(f.feed.reply()).rejects.toThrow("Client or destination changed");
  io.client = f.client;
  expect(io.client.id).toBe(id);
  await expect(f.feed.reply()).rejects.toThrow(TorrentNotFoundError);
  expect(f.client.adds).toEqual([]);
  expect(f.feed.session().state.attempts[0]!.phase).toBe("unknown");
});

test("a client identity mismatch cannot bind or record a pick", async () => {
  await using f = await transferAction();
  using send = spyOn(f.client,"ensureAdded").mockResolvedValue({...f.ref,nativeId:"b".repeat(40)});
  await expect(f.feed.reply()).rejects.toThrow("Unexpected client receipt");
  expect(send).toHaveBeenCalledTimes(1);
  expect(f.client.resumes).toEqual([]);
  expect(f.feed.session().state.transfers).toEqual([]);
  expect(f.feed.session().state.versions).toEqual([]);
});

test("two simultaneous calls on the same reservation cannot send two adds", async () => {
  await using f = await transferAction();
  using send = spyOn(f.client,"ensureAdded");
  const both = await Promise.allSettled([f.send(),f.send()]);
  expect(both.filter(r => r.status === "fulfilled")).toHaveLength(1);
  expect(send).toHaveBeenCalledTimes(1);
  expect(f.client.adds).toEqual([f.ref.nativeId]);
});

test.each(["before","storage","dispatch"])("a changed reservation at %s stops a download", async when => {
  await using f = await transferAction();
  let live = when !== "before";
  f.host.check = () => { if (!live) throw Error("Changed reservation"); };
  if (when === "storage") {
    const inspect = f.client.inspect.bind(f.client);
    f.client.inspect = async ref => { live = false; return inspect(ref); };
  }
  if (when === "dispatch") {
    f.host.blocked = () => true;
    await f.feed.reply();
    expect(f.feed.session().state.attempts).toMatchObject([{phase:"rejected",reason:"conflict"}]);
  } else await expect(f.send()).rejects.toThrow("Changed reservation");
  expect(f.client.adds).toEqual([]);
  expect(f.client.resumes).toEqual([]);
  expect(f.feed.session().state.transfers).toEqual([]);
});

test("a stale lease cannot resume a transfer after the client accepts it", async () => {
  await using f = await transferAction();
  f.host.check = () => { if (f.client.adds.length) throw Error("Lost lease"); };
  await expect(f.send()).rejects.toThrow("Lost lease");
  expect(f.client.resumes).toEqual([]);
  f.host.check = () => {};
  f.lost();
  const authorized = await f.feed.reply();
  const [registered] = f.feed.session().state.transfers;
  expect(registered).toMatchObject({authority:"managed",state:"stopped"});
  expect(authorized.effects.map(e=>e.action)).toEqual([{kind:"resume-transfer",transfer:registered!.id}]);
  expect(f.client.resumes).toEqual([]);
  await f.feed.reply();
  expect(f.client.adds).toEqual([f.ref.nativeId]);
  expect(f.client.resumes).toEqual([f.ref.nativeId]);
});

test("an upgrade requiring local reuse never falls back to a full download", async () => {
  await using f = await transferAction();
  using send = spyOn(f.client,"ensureAdded");
  const action = {...f.add,access:{kind:"read-only",existing:[{index:0,file:"missing",revision:"1"}]}} as const;
  const response = await execute(action,f.feed.session(),f.host);
  expect(response.result).toEqual({kind:"invalid",reason:"conflict"});
  expect(send).not.toHaveBeenCalled();
  expect(f.client.resumes).toEqual([]);
});

async function seedAction(f:Awaited<ReturnType<typeof transferAction>>, contents="abc") {
  const root = path.join(f.root,"objects");
  await mkdir(root);
  await writeFile(path.join(root,".podible-content.json"),JSON.stringify({id:crypto.randomUUID()}));
  const source = path.join(f.root,"downloads","source.mkv");
  await mkdir(path.dirname(source),{recursive:true});
  await writeFile(source,contents);
  const {dev,ino,mtimeNs} = await stat(source,{bigint:true});
  const id = createHash("sha256").update(JSON.stringify([String(dev),String(ino),source])).digest("hex");
  const file = await adoptManagedObject({contentRoot:root,source,id,relativePath:id+".mkv",sizeBytes:3});
  const revision = createHash("sha256").update(JSON.stringify([id,String(mtimeNs),3])).digest("hex");
  const session = f.feed.session();
  session.state.files = [{id,revision,pathRef:file,bytes:3,device:String(dev)}];
  const action = {...f.add,access:{kind:"read-only",existing:[{index:0,file:id,revision}]}} as const;
  const {io} = f.host;
  io.contentRoot = root;
  return {session,action,io};
}

test("a read-only mismatch is reported before creating a destination and never starts a download", async () => {
  await using f = await transferAction();
  const {session,action,io} = await seedAction(f,"xyz");
  io.client = {
    capabilities:{...f.client.capabilities,readOnlySeeding:true}, id:f.client.id, ensureAdded:f.client.ensureAdded.bind(f.client), resume:f.client.resume.bind(f.client),
    inspect:f.client.inspect.bind(f.client), async recheck() { throw Error("Unexpected recheck"); },
    async resumeSeedOnly() { throw Error("Unexpected seed start"); },
  };
  const send = () => execute(action,session,f.host);
  expect((await send()).result).toEqual({kind:"invalid",reason:"reuse-mismatch"});
  await expect(stat(path.join(f.root,f.location.relativePath))).rejects.toMatchObject({code:"ENOENT"});
  await chmod(session.state.files[0]!.pathRef,0o644);
  await writeFile(session.state.files[0]!.pathRef,"changed");
  await expect(send()).rejects.toThrow("Prefill source changed");
  expect(f.client.adds).toEqual([]);
  expect(f.client.resumes).toEqual([]);
});

test.each(["add","lost reply","poll","recheck"])("a blocked read-only %s never starts the seed", async phase => {
  await using f = await transferAction();
  const {session,action,io} = await seedAction(f);
  const intent = session.state.intents.find(i=>i.action.kind==="add")!;
  intent.action = action;
  let blocked = false;
  let checked = false;
  let starts = 0;
  f.host.blocked = (_,hash) => blocked && hash === f.ref.nativeId;
  io.client = {
    capabilities:{...f.client.capabilities,readOnlySeeding:true}, id:f.client.id, resume:f.client.resume.bind(f.client),
    async ensureAdded(input) {
      if (phase === "add") blocked = true;
      return f.client.ensureAdded(input);
    },
    async recheck() { checked = blocked = true; },
    async resumeSeedOnly() { starts++; },
    async inspect(ref) {
      const seen = await f.client.inspect(ref);
      const verified = phase !== "recheck" || checked;
      return {...seen,seedOnly:true,downloadedEver:0,state:phase === "poll" && !blocked ? "checking" : "inactive",
        verifiedBytes:verified?3:0,uncheckedBytes:verified?0:3,complete:verified};
    },
  };
  const send = () => execute(action,session,f.host);
  async function run() {
    if (phase === "lost reply") {
      f.client.failAddReplyOnce = true;
      await expect(send()).rejects.toThrow("Lost add acknowledgment");
      blocked = true;
      return execute({kind:"reconcile",original:intent.id,placement:action.placement},session,f.host);
    }
    const first = await send();
    if (phase === "add") return first;
    if (first.result.kind !== "transfer") throw Error("Expected a recorded transfer");
    session.state.transfers = [first.result.value];
    if (phase === "recheck") {
      expect(checked).toBe(false);
      expect(first.result.value.state).toBe("stopped");
      const resumed = await execute({kind:"resume-transfer",transfer:first.result.value.id},session,f.host);
      expect(checked).toBe(true);
      return resumed;
    }
    blocked = true;
    return execute({kind:"observe-transfer",transfer:first.result.value.id},session,f.host);
  }
  const {result,facts} = await run();
  expect(starts).toBe(0);
  expect(f.client.resumes).toEqual([]);
  expect(f.client.adds).toEqual([f.ref.nativeId]);
  expect(result).toMatchObject({kind:"transfer",value:{state:"stopped",protection:"read-only"}});
  expect(facts).toMatchObject({admissions:[{release:action.release,approval:"denied"}]});
});

test("seed-only mode reaches the client and changed metainfo is rejected before add", async () => {
  await using f = await transferAction();
  const {session,action,io} = await seedAction(f);
  const modes: (boolean | undefined)[] = [];
  io.client = {
    capabilities:{...f.client.capabilities,readOnlySeeding:true}, id:f.client.id, resume:f.client.resume.bind(f.client),
    async ensureAdded(input) { modes.push(input.seedOnly); return f.client.ensureAdded(input); },
    async recheck() { throw Error("Unexpected recheck"); },
    async resumeSeedOnly() { throw Error("Cannot resume while verifying"); },
    async inspect(ref) {
      const seen = await f.client.inspect(ref);
      return {...seen,seedOnly:true,downloadedEver:0,state:"checking"};
    },
  };
  await expect(execute({...action,expected:{...action.expected,revision:"b".repeat(40)}},session,f.host))
    .rejects.toThrow("Unverified transfer");
  expect(modes).toEqual([]);
  const response = await execute(action,session,f.host);
  expect(response.result).toMatchObject({kind:"transfer",value:{state:"checking",protection:"read-only"}});
  expect(modes).toEqual([true]);
});

test("only the lifecycle effect adapter may issue a torrent add in application code", async () => {
  const src = path.resolve(import.meta.dir, "../../src");
  const callers = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    if (/\.ensureAdded\s*\(/.test(await Bun.file(path.join(src, file)).text())) callers.push(file);
  }
  expect(callers).toEqual(["worker/lifecycle/effects.ts"]);
});

test("application workflows cannot bypass transfer controls", async () => {
  const src = path.resolve(import.meta.dir, "../../src");
  // Offline migration and repair require exclusive maintenance access.
  const specialized = new Map([
    ["worker/lifecycle/effects.ts", ["resume"]],
    ["worker/lifecycle/isolated-seed.ts", ["recheck"]],
    ["media/canonical-download.ts", ["sealDownload"]],
  ]);
  const bypasses: string[] = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    if (["media/transfer-controls.ts", "media/transmission-client.ts", "media/rtorrent-client.ts"].includes(file)) continue;
    const source = await Bun.file(path.join(src, file)).text();
    for (const [, method] of source.matchAll(/\.(resume|resumeWhenStable|resumeSeedOnly|quiesce|recheck|removeRecord|forgetSeedOnlyIntent|sealDownload|protectDownload)(?:!|\?\.)?\s*\(/g))
      if (!specialized.get(file)?.includes(method!)) bypasses.push(file + ":" + method);
  }
  expect(bypasses).toEqual([]);
});

test("a late join, resumed progress or loss of ownership revokes a stale pause", async () => {
  await using f = await transferAction();
  const {ref,location} = f;
  const downloadId = 11;
  const owned = {id:downloadId,ownership_tag:"fixture",location_json:JSON.stringify(location)};
  const observed: TorrentSnapshot = { ref, location, state: "downloading", complete: false, bytesDone: 10,
    sizeBytes: 100, downloadBytesPerSecond: 0, message: null, observedAt: new Date().toISOString() };
  let fresh = observed, joined = false, joinDuringRead = false, pauses = 0, rechecks = 0;
  let joinAtDispatch = false, latest = observed;
  const client = { id: ref.clientId, async inspect() { joined ||= joinDuringRead; return fresh; },
    async quiesce(_ref:typeof ref, guard?:(snapshot:TorrentSnapshot)=>void) {
      joined ||= joinAtDispatch;
      guard!(latest);
      pauses++;
    }, async recheck() { rechecks++; } };
  const claim = { ref, location, downloadId, owner: owned.ownership_tag, acquisitionId: 1,
    assertActive() {}, records: { torrent: (id:string, hash:string) => id===ref.clientId && hash===ref.nativeId ? owned : null,
      canInterruptDownload: () => !joined } };
  const pause = () => pauseIfUnneeded(client, { ...claim, observed });
  joinDuringRead = true;
  await pause();
  await expect(recheckDownload(client, claim)).rejects.toThrow("exclusively owned");
  expect(rechecks).toBe(0);
  joined = joinDuringRead = false;
  for (const change of [{ complete: true }, { state: "checking" as const }, { seedOnly: true },
    { bytesDone: 11 }, { downloadBytesPerSecond: 2 }]) {
    fresh = { ...observed, ...change };
    await pause();
  }
  fresh = { ...observed, location: { ...location, relativePath: "elsewhere" } };
  await expect(pause()).rejects.toThrow("changed identity or layout");
  fresh = observed;
  await pauseIfUnneeded(client, { ...claim, owner: "Other", observed });
  for (const change of [{bytesDone:11},{downloadBytesPerSecond:2},{registrationDigest:"replacement"}]) {
    latest = {...observed,...change};
    await pause();
  }
  latest = observed;
  joinAtDispatch = true;
  await pause();
  expect(pauses).toBe(0);
  joined = joinAtDispatch = false;
  await pause();
  expect(pauses).toBe(1);
});

test("a replayed resume reads current state and cannot start a seed-only or damaged download", async () => {
  const ref = { clientId: "fixture", nativeId: "a".repeat(40) };
  const location = { rootId: "books", relativePath: ref.nativeId };
  const binding = { ref, location, assertActive() {} };
  const inactive: TorrentSnapshot = { ref, location, state: "inactive", complete: false, bytesDone: 0,
    sizeBytes: 100, downloadBytesPerSecond: 0, message: null, observedAt: new Date().toISOString() };
  let current = inactive;
  const calls: string[] = [];
  const client = { id: ref.clientId, async inspect() { return current; },
    async resume() { calls.push("start"); }, async resumeWhenStable() { calls.push("defer"); } };
  const watch = downloadObservation([{client,...binding}]);
  current = {...inactive,registrationDigest:"original"};
  watch.record((await watch.read())[0]!,0);
  current = {...inactive,registrationDigest:"replacement"};
  await expect(watch.resume(0)).rejects.toThrow("Registration changed");
  expect(calls).toEqual([]);
  for (const change of [{ complete: true }, { seedOnly: true }, { integrityError: "piece-mismatch" as const },
    { errorKind: "storage" as const }, { state: "downloading" as const }]) {
    current = { ...inactive, ...change };
    await resumeDownload(client, binding);
  }
  expect(calls).toEqual([]);
  current = { ...inactive, state: "checking" };
  await resumeDownload(client, binding);
  current = inactive;
  await resumeDownload(client, binding);
  expect(calls).toEqual(["defer", "start"]);
});
