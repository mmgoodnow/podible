import { initializeManagedContent } from "../../src/media/library-view";
import { test, expect, spyOn } from "bun:test";
import { openDatabase } from "../../src/db";
import { Database } from "bun:sqlite";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { activateVerified, PublicationDemandChanged, prepareActivation, publicationRepair, reconcileBatch, recoverCommitted } from "@podible/engine/activation";
import { publishProjection, publishToPlex } from "../../src/media/publication";
import { bookFilesUnder, bookReferences, claimAssetFiles, claimManagedFile, managedFile, physicalFileProof } from "../../src/media/file-inventory";

test("file mappings and claims commit or roll back as one change", () => {
  const db = openDatabase(":memory:");
  try {
    db.exec(`INSERT INTO books(title,author,added_at,updated_at) VALUES('Book','Author','now','now');
      INSERT INTO assets(book_id,kind,mime,total_size,created_at,updated_at) VALUES(1,'single','audio/mp4',2,'now','now')`);
    const file = { id: "one", relativePath: "one.mkv", sizeBytes: 1, probe: { width: 720 } };
    const book = { path: "/books/1", sourcePath: "/seed/1", identityPath: "/old/1", size: 2, start: 0, end: 2, durationMs: 0 };
    expect(() => claimManagedFile(db, file, "now")).toThrow("transaction");
    expect(() => db.transaction(() => {
      claimManagedFile(db, file, "now");
      claimAssetFiles(db, 1, [book], "now");
      throw new Error("mapping failed");
    })()).toThrow("mapping failed");
    expect(managedFile(db, file.id)).toBeNull();
    expect(bookFilesUnder(db, "/seed")).toBe(0);
    db.transaction(() => {
      claimAssetFiles(db, 1, [book], "now");
      claimManagedFile(db, file, "now");
      claimManagedFile(db, file, "now", JSON.stringify);
    })();
    const paths = [book.path, book.sourcePath, book.identityPath];
    expect(bookReferences(db, [...paths, "/other"])).toEqual(new Set(paths));
    for (const name of paths) {
      expect(bookFilesUnder(db, path.dirname(name))).toBe(1);
    }
    expect(bookFilesUnder(db, "/see")).toBe(0);
    expect(() => db.transaction(() =>
      claimManagedFile(db, { ...file, sizeBytes: 5 }, "later", JSON.stringify))()).toThrow("different content");
    expect(managedFile(db, file.id)?.size_bytes).toBe(1);
  } finally { db.close(); }
});

test("physical proof accepts a hardlink even if realpath returns its peer, not a symlinked parent", async () => {
  const dir = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "inventory-")));
  const source = path.join(dir,"source");
  const file = path.join(dir,"file");
  const original = fs.realpath;
  const realpath = spyOn(fs,"realpath");
  try {
    await fs.writeFile(source,"abc");
    await fs.link(source,file);
    await fs.symlink(dir,path.join(dir,"alias"));
    realpath.mockImplementation((async (name: string) => name === file ? source : original(name)) as typeof fs.realpath);
    expect(await physicalFileProof([{path:file,size:3}])).not.toBeNull();
    expect(await physicalFileProof([{path:path.join(dir,"alias","file"),size:3}])).toBeNull();
    expect(await physicalFileProof([{path:dir+"/./file",size:3}])).toBeNull();
  } finally {
    realpath.mockRestore();
    await fs.rm(dir,{recursive:true});
  }
});

test("an equal-sized replacement or symlink during review cannot inherit the original proof", async () => {
  const dir = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "inventory-")));
  try {
    const file = path.join(dir, "file");
    const proof = () => physicalFileProof([{ path: file, size: 3 }]);
    await fs.writeFile(file, "abc");
    const first = await proof();
    expect(first).not.toBeNull();
    await fs.rename(file, file + ".old");
    await fs.writeFile(file, "xyz");
    expect(await proof()).not.toBe(first);
    await fs.unlink(file);
    await fs.symlink(file + ".old", file);
    expect(await proof()).toBeNull();
  } finally { await fs.rm(dir, { recursive: true }); }
});

test("repair needs surviving bytes and replacement needs independent evidence of missing demand", () => {
  const check=(content:"present"|"missing"|"unknown",view:"present"|"missing"|"conflict",wanted=true)=>
    publicationRepair({target:"group",revision:"revision",mount:"verified",blocked:false,wanted:true,content,view,
      coverage:{missing:content==="missing"?["a"]:[],members:[
        {item:"withdrawn",wanted:false,eligible:true,files:["a"],version:"old"},
        {item:"still wanted",wanted,eligible:true,files:["a"],version:"old"},
        {item:"intact",wanted:true,eligible:true,files:["b"],version:"good"},
      ]}});
  expect(check("unknown","missing")).toBe("unverified");
  expect(check("missing","conflict")).toBe("conflict");
  expect(check("missing","missing",false)).toBe("protected");
  expect(check("missing","missing")).toMatchObject({kind:"recover-items",items:["still wanted"],
    selections:[{item:"withdrawn",version:"old"},{item:"still wanted",version:"old"}]});
  expect(check("present","missing")).toBe("repair");
  expect(check("present","present")).toBe("duplicate");
});

test.each(["intact","selection","path","conflict","absent","gone","lost lease","changed under lock"])(
  "committed recovery checks one physical file for both members: %s", async state => {
    const file = { id:"shared", path:"first", size:10 };
    const members = ["a","b"].map(itemId => ({ itemId,identity:"1",files:[{...file}] }));
    if (state === "conflict") members[0]!.files[0]!.size++;
    const effects:string[] = [];
    let locked = false;
    let reads = 0;
    const recover = recoverCommitted({
      read() {
        expect(locked).toBe(reads++ > 0);
        return state === "gone" ? [] : members;
      },
      assertActive() { if (locked && state === "lost lease") throw new Error("expired"); },
      transaction(commit) {
        locked = true;
        if (state === "changed under lock") members[0]!.identity = "new";
        try { return commit(); } finally { locked = false; }
      },
      async verify(files) {
        expect(files).toEqual([file]);
        effects.push("verify");
        if (state === "selection") members.pop();
        if (state === "path") for (const member of members) member.files[0]!.path = "second";
        return state !== "absent";
      },
      acknowledge() { expect(locked).toBe(true); effects.push("ack"); },
      async reconcile() { expect(locked).toBe(false); effects.push("repair"); },
      changed:"changed", unavailable:"unavailable",
    });
    if (state === "intact") {
      expect(await recover).toEqual([file]);
      expect(effects).toEqual(["verify","ack","repair"]);
    } else if (state === "gone") {
      expect(await recover).toBeNull();
      expect(effects).toEqual([]);
    } else {
      const failure = state === "conflict" ? "Conflicting" : state === "absent" ? "unavailable"
        : state === "lost lease" ? "expired" : "changed";
      await expect(recover).rejects.toThrow(failure);
      expect(effects).toEqual(state === "conflict" ? [] : ["verify"]);
    }
  });

test("a ready receipt for an older projection of the same item is not evidence",async()=>{
  const commit=await prepareActivation({
    bindings:()=>[{itemId:"movie:7",identity:"second-cut"}],
    async verify(){return {status:"ready",bindings:[{itemId:"movie:7",identity:"first-cut"}]} as unknown as string[];},
    promote(){throw new Error("accepted a stale publisher receipt");},
    unverified(){return "rejected";},
  });
  expect(commit()).toBe("rejected");
});

test("a deferred commit cannot select a replacement under the same item ID", async () => {
  let identity = "original";
  const commit = await prepareActivation({
    bindings: () => [{ itemId: "one", identity }],
    async verify() { return ["one"]; },
    promote() { throw new Error("selected stale version"); },
    unverified() { throw new Error("expected a verification"); },
  });
  identity = "replacement";
  expect(commit).toThrow("Publication changed during verification");
});

test.each(["busy","failed","handoff"])("activation rechecks live demand after %s", async phase => {
  const scope = ["one"];
  let wanted = scope;
  const prepare = () => prepareActivation({
    batch:{scope},
    demand:{current:() => wanted},
    bindings:() => [{itemId:"one",identity:"file"}],
    async verify() {
      if (phase === "busy") throw Object.assign(new Error("busy"),{code:"EBUSY"});
      if (phase === "failed") {
        wanted = [];
        throw new Error("stale read");
      }
      return true;
    },
    subscribe:() => () => { throw new Error("park on original deadline"); },
    unverified() { throw new Error("unexpected failure"); },
    promote() { throw new Error("stale promotion"); },
  });
  if (phase === "busy") return expect(prepare()).rejects.toThrow("park on original deadline");
  const commit = await prepare();
  wanted = [];
  expect(commit).toThrow(PublicationDemandChanged);
});

test.each(["pending","failed","ready"] as const)("changed partial demand supersedes a %s observation", async status => {
  const staged = ["one"];
  let wanted = staged;
  const effects:string[] = [];
  const result = activateVerified({
    batch:{
      scope:["one","two"],
      partial:{missing:() => ["two"],enqueue() { effects.push("enqueue"); }},
      finish() { effects.push("finish"); },
    },
    staged:{items:staged,label:"items"},
    demand:{current:() => wanted},
    transaction:commit => commit(),
    bindings:() => [{itemId:"one",identity:"file"}],
    async verify() {
      effects.push("verify");
      wanted = ["two"];
      if (status === "failed") throw new Error("obsolete read");
      return status === "pending" ? "pending" : true;
    },
    pending:() => "park",
    unverified:() => "failed",
    promote:() => "promoted",
  });
  await expect(result).rejects.toThrow(PublicationDemandChanged);
  expect(effects).toEqual(["verify"]);
});

test("the publisher must prove exactly the wanted items, once each", async () => {
  for (const ids of [["one"], ["one","one"], ["one","other"], ["two","one"]]) {
    const result = await activateVerified<string[]>({
      transaction: commit => commit(),
      bindings: () => ["one","two"].map(itemId => ({ itemId, identity: "shared file" })),
      async verify() { return ids; },
      promote: verified => verified,
      unverified: () => [],
    });
    expect(result).toEqual(ids[0] === "two" ? ["one","two"] : []);
  }
});

test("independent publishers cannot attest with booleans or forged binding objects", async () => {
  const bindings = [{itemId:"a",identity:"original"}];
  for (const reply of [true, false, null, "a", {status:"ready",bindings}, {bindings}, [bindings[0]], ["a","a"], ["a"], "pending"]) {
    const result = await activateVerified({
      transaction: commit => commit(),
      batch:{scope:["a"]},
      bindings: () => bindings,
      publisher:{
        async submit() { throw new Error("already submitted"); },
        receipts:{scope:["a"],submitted:async () => ["a"],async retract() {},cancel:() => "cancelled"},
      },
      verify:async () => reply as string[],
      pending:() => "waiting",
      promote:() => "promoted",
      unverified:() => "rejected",
    });
    expect(result).toBe(reply === "pending" ? "waiting" : Array.isArray(reply) && reply.length === 1 && reply[0] === "a" ? "promoted" : "rejected");
  }
});

test("invalid publisher receipts cannot cause writes, even if an obsolete item needs retraction", async () => {
  for (const ids of [["old","old"], ["old","foreign"]]) {
    const writes: string[] = [];
    await expect(prepareActivation({
      batch: { scope:["new"] },
      bindings: () => [{ itemId:"new", identity:"file" }],
      publisher: {
        async submit() { writes.push("submit"); },
        receipts: {
          scope: ["new","old"],
          async submitted() { return ids; },
          async retract() { writes.push("retract"); },
          cancel() { writes.push("cancel"); },
        },
      },
      async verify() { return true; },
      promote() { writes.push("promote"); },
      unverified() {},
    })).rejects.toThrow("Unexpected submitted item");
    expect(writes).toEqual([]);
  }
});

test("a publication cannot include another batch or silently drop part of an indivisible group", async () => {
  for (const projected of [["one"], ["one", "foreign"], ["one", "two", "foreign"]]) {
    const effects: string[] = [];
    await expect(prepareActivation({
      batch: { scope:["one","two"], finish() { effects.push("finish"); } },
      bindings: () => projected.map(itemId => ({itemId,identity:"file"})),
      publisher: { async submit() { effects.push("publish"); } },
      async verify() { return projected; },
      promote() { effects.push("select"); },
      unverified() {},
    })).rejects.toThrow("acquisition scope");
    expect(effects).toEqual([]);
  }
});

test("reserve only live gaps in the original batch, atomically with activation and completion", async () => {
  using db = new Database(":memory:");
  db.run("CREATE TABLE actions(action TEXT)");
  const write = (value:string) => db.run("INSERT INTO actions VALUES (?)", [value]);
  const actions = () => db.query("SELECT action FROM actions ORDER BY rowid").values().flat();
  const scope = ["a","b","withdrawn","c"];
  let fail = true;
  const publish = () => activateVerified({
    batch:{
      scope,
      finish() { write("finish"); },
      partial:{
        missing() {
          expect(db.inTransaction).toBe(true);
          expect(actions()).toEqual(["select"]);
          return ["c","unrelated","b","b"];
        },
        enqueue(ids) {
          for (const id of ids) write("queue:" + id);
          if (fail) throw new Error("no space");
        },
      },
    },
    transaction:commit => db.transaction(commit)(),
    bindings:() => [{itemId:"a",identity:"path"}],
    async verify() {
      expect(db.inTransaction).toBe(false);
      scope.push("unrelated");
      return ["a"];
    },
    promote() { write("select"); },
    unverified() { throw new Error("Unexpected failure"); },
  });
  await expect(publish()).rejects.toThrow("no space");
  expect(actions()).toEqual([]);
  scope.pop();
  fail = false;
  await publish();
  expect(actions()).toEqual(["select","finish","queue:b","queue:c"]);
});

test("an old selection must prove its members; withdrawing a projection may leave unrelated work", () => {
  const writes:string[] = [];
  const batch = {
    scope:["a","b"],
    finish():undefined { writes.push("finish"); },
    partial:{
      missing:() => ["b","unrelated"],
      enqueue(ids:string[]):undefined { writes.push(...ids); },
    },
  };
  for (const selected of [[],["foreign"],["a","a"],["b"]])
    expect(() => reconcileBatch(batch,{selected})).toThrow();
  expect(writes).toEqual([]);
  reconcileBatch(batch,{withdrawn:true});
  expect(writes).toEqual(["finish","b"]);
});

for (const phase of ["submit","verify","commit"] as const) test("unchanged paths cannot hide changed source at " + phase, async () => {
  let source = "original";
  const actions: string[] = [];
  const publish = () => activateVerified({
    batch:{ scope:["item"], inventory:{seal:"original", read:() => source} },
    bindings:() => [{itemId:"item",identity:"same-path"}],
    publisher: { async submit() { actions.push("submit"); if (phase === "submit") source = "other"; } },
    async verify() { actions.push("verify"); if (phase === "verify") source = "other"; return true; },
    transaction(commit) { if (phase === "commit") source = "other"; return commit(); },
    promote() { actions.push("promote"); },
    unverified() {},
  });
  await expect(publish()).rejects.toThrow("Publication changed since staging");
  expect(actions).toEqual(phase === "submit" ? ["submit"] : ["submit","verify"]);
  actions.length = 0;
  await expect(publish()).rejects.toThrow("Publication changed since staging");
  expect(actions).toEqual([]);
});

test("replacing the seal and its inventory together cannot authorize a deferred commit", async () => {
  const inventory = {seal:"original",read:() => inventory.seal};
  const commit = await prepareActivation({
    batch:{scope:["item"],inventory},
    bindings:() => [{itemId:"item",identity:"same-path"}],
    verify:async () => true,
    promote() { throw new Error("stale promotion"); },
    unverified() { throw new Error("unexpected rejection"); },
  });
  inventory.seal = "replacement";
  expect(commit).toThrow("Publication changed since staging");
});

test.each(["view","receipts"])("%s pins submitted evidence but fences the commit against live inventory", async kind => {
  let read = 0, seal = "original";
  const effects:string[] = [];
  const receipts = kind === "receipts" ? {
    scope:["one"], submitted:async () => read ? ["one"] : [],
    async retract() { throw Error("unexpected retraction"); },
    cancel() { throw Error("unexpected cancellation"); },
  } : undefined;
  const commit = await publishProjection<number,void,()=>void>({
    batch:{scope:["one"],inventory:{seal,read:()=>seal}},
    transaction:commit => commit,
    current:()=>["one"],
    evidence:()=>({value:++read,bindings:[{itemId:"one",identity:"path"}]}),
    receipts,
    async submit(value) { effects.push("submit:"+value); },
    async scan(value) { effects.push("scan:"+value); },
    async verify(value) { effects.push("verify:"+value); return receipts ? ["one"] : true; },
    failure:"not verified",
    promote() { effects.push("promote"); },
  });
  expect(read).toBeGreaterThan(1);
  seal = "replacement";
  expect(commit).toThrow("Publication changed since staging");
  expect(effects).toEqual(["submit:1","scan:1","verify:1"]);
});

test("narrowing a staged grant cannot hide an incomplete inventory",async()=>{
  const effects:string[] = [];
  await expect(publishProjection({
    batch:{scope:["kept"]},current:()=>["kept"],transaction:commit=>commit(),
    receipts:{
      scope:["kept","withdrawn"],submitted:async()=>["kept"],
      async retract(){ effects.push("retract"); },cancel(){ effects.push("cancel"); },
    },
    evidence:()=>({bindings:[{itemId:"kept",identity:"first"}],value:"partial"}),
    async submit(){ effects.push("submit"); },
    async verify(){ effects.push("verify"); return ["kept"]; },
    promote(){ effects.push("promote"); },failure:"not verified",
  })).rejects.toThrow("Incomplete staged publication inventory");
  expect(effects).toEqual([]);
});

test("handoff failure cannot undo committed promotion and remaining work",async()=>{
  const effects:string[] = [];
  await expect(activateVerified({
    batch:{scope:["one","two"],finish(){ effects.push("finish"); },
      partial:{missing:()=>["two"],enqueue(items){ effects.push(...items); }}},
    bindings:()=>[{itemId:"one",identity:"file"}],
    transaction(commit){ const result = commit(); effects.push("commit"); return result; },
    async verify(){ return true; },
    unverified(){ throw Error("not verified"); },
    promote(){ effects.push("promote"); return "receipt"; },
    async handoff(receipt){ effects.push(receipt); throw Error("view unavailable"); },
  })).rejects.toThrow("view unavailable");
  expect(effects).toEqual(["promote","finish","two","commit","receipt"]);
});

test("losing ownership while verifying prevents selection", async () => {
  let active = true, promoted = false;
  await expect(activateVerified({
    bindings:() => [{itemId:"item",identity:"path"}], transaction:commit => commit(),
    assertActive() { if (!active) throw new Error("withdrawn"); },
    async verify() { active = false; return true; },
    promote() { promoted = true; },
    unverified() {},
  })).rejects.toThrow("withdrawn");
  expect(promoted).toBe(false);
});

for (const media of ["movie", "tv"] as const) test(media + " pending verification keeps the old copy and skips cleanup", async () => {
  const calls: string[] = [];
  const dir = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(),"plex-view-")));
  try {
    const contentRoot = path.join(dir,"files"), viewRoot = path.join(dir,"view");
    await initializeManagedContent(contentRoot);
    const files = ["old","new"].map((name,i)=>({
      relativePath:name,contentPath:path.join(contentRoot,name),sizeBytes:3,versionId:i+1,itemIds:["item"],
    }));
    for (const file of files) await fs.writeFile(file.contentPath,file.relativePath);
    let selected = 1;
    const attempt = (verified: boolean) => publishToPlex({
      media,roots:{contentRoot,viewRoot,serverViewRoot:viewRoot},targetId:1,versionId:2,
      repo:{
        transaction:commit=>commit(),
        publications:()=>[{target_id:1,version_id:2,expected_revision:7}],
        clearPublication(){ calls.push("clear"); },
      },
      stage(){ calls.push("stage"); },
      entries:()=>files.filter(file=>file.versionId>=selected),
      onReconcile:()=>calls.push("view"),
      evidence:()=>({value:"new",paths:["new"],bindings:[{itemId:"item",identity:"new"}]}),
      async requestScan(name){ calls.push("scan:"+name); },
      async verify(name){
        expect(await fs.readFile(path.join(viewRoot,name),"utf8")).toBe("new");
        calls.push("check:"+name);
        return verified;
      },
      pendingIsExpected:true,failure:"pending",
      promote(revision){ selected=2; calls.push("select:"+revision); },
      complete(){ calls.push("ready"); },
    });
    expect(await attempt(false)).toBe(false);
    expect(calls.splice(0)).toEqual(["stage","view","scan:new","check:new"]);
    expect(await fs.readFile(path.join(viewRoot,"old"),"utf8")).toBe("old");
    expect(await attempt(true)).toBe(true);
    expect(calls).toEqual(["stage","view","scan:new","check:new","select:7","clear","ready","view"]);
    await expect(fs.lstat(path.join(viewRoot,"old"))).rejects.toMatchObject({code:"ENOENT"});
    expect(await fs.readFile(files[0]!.contentPath,"utf8")).toBe("old");
  } finally { await fs.rm(dir,{recursive:true,force:true}); }
});
