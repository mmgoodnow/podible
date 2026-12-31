import { expect, spyOn, test } from "bun:test";
import { createHash } from "node:crypto";
import { adoptManagedObject } from "../../src/media/managed-object";
import { chmod, mkdir, stat, writeFile, symlink, readFile, link } from "node:fs/promises";
import path from "node:path";
import { TorrentNotFoundError } from "../../src/media/torrent-client";
import { execute } from "../../src/worker/lifecycle/effects";
import { step } from "@podible/engine/step";
import { restore } from "../../src/runtime/lifecycle-replay";
import { offer } from "../fixtures/lifecycle-feed";
import { withRegistrationLock } from "../../src/media/torrent-use";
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
      session.state.registrations=[{id:intent.id,action}];
      session.state.intents=[];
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

test.each(["symlink","partial","hardlink"] as const)("a writable resume rejects a substituted %s", async kind => {
  await using f = await transferAction();
  const authorized = await f.feed.reply();
  expect(authorized.effects[0]?.action.kind).toBe("resume-transfer");
  const file = f.client.records.get(f.ref.nativeId)!.files[0]!.path;
  await mkdir(path.dirname(file),{recursive:true});
  const outside = path.join(f.root,"unrelated");
  await writeFile(outside,"do not overwrite");
  if (kind==="hardlink") await link(outside,file);
  else await symlink(outside,kind==="partial" ? file+".part" : file);
  await expect(f.feed.reply()).rejects.toThrow("Unsafe writable download");
  expect(f.client.resumes).toEqual([]);
  expect(await readFile(outside,"utf8")).toBe("do not overwrite");
});

test.each([
  ["complete",{complete:true}], ["seed-only",{seedOnly:true}], ["damaged",{integrityError:"piece-mismatch"}],
  ["storage error",{errorKind:"storage"}], ["running",{state:"downloading"}], ["checking",{state:"checking"}],
] as const)("a pending resume refuses to start a %s transfer", async (_,change) => {
    await using f = await transferAction();
    const authorized = await f.feed.reply();
    expect(authorized.effects[0]?.action.kind).toBe("resume-transfer");
    Object.assign(f.client.records.get(f.ref.nativeId)!.snapshot, change);
    if ("seedOnly" in change) await expect(f.feed.reply()).rejects.toThrow("identity or destination mismatch");
    else await f.feed.reply();
    expect(f.client.resumes).toEqual([]);
  });

test("a recursive registration lock fails and releases the original lock",async()=>{
  await using f=await transferAction();
  const key={clientId:f.ref.clientId,infoHash:f.ref.nativeId};
  await expect(withRegistrationLock(key,()=>withRegistrationLock(key,async()=>false))).rejects.toThrow("Recursive");
  expect(await withRegistrationLock(key,async()=>true)).toBe(true);
});
