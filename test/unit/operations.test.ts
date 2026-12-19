import { observeTransfers } from "@podible/engine/observation";
import { providerStep } from "../../src/worker/provider-step";
import { ProviderFailure } from "../../src/media/provider-failure";
import { acquisitionTurn, transferAttachment } from "../../src/worker/transfer-wait";
import type { TransferWait } from "../../src/worker/transfer-wait";
import { observeOne } from "../fixtures/observe-one";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { initializeApplication } from "../../src/db";
import { LostLease } from "../../src/runtime/lease";
import { OperationStore, type Claim } from "../../src/db/operations";

async function withTransferWait<T>(store: OperationStore, claim: Claim, read: (wait: TransferWait) => Promise<T>, now: () => number) {
  const outcome = await acquisitionTurn(store, claim, waits => read(waits.transferWait), now);
  if (!outcome.parked) return outcome;
  store.advance(claim, () => outcome.next);
  return {parked:true};
}

const limits = { concurrency: 1, leaseMs: 10 };
const kind = "fixture";
test.each(["transfer","provider"] as const)("a %s wait keeps its lease until the last effect exits", async reason => {
  using f = fixture();
  const claim = f.a.claim(kind,limits)!;
  let status: string | undefined;
  let competing;
  const result = await acquisitionTurn(f.a,claim,async waits => {
    try {
      if (reason === "transfer") {
        const wait = waits.transferWait.location("copy",{clientId:"client",nativeId:"id"}, {rootId:"root",relativePath:"path"});
        wait.subscribe();
        wait.park([{offline:false,progress:{lastBytes:1,progressedAt:100,startedAt:100}}],1000);
      }
      return waits.deferProvider(1000);
    } finally {
      await Promise.resolve();
      status = f.b.get(claim.id)?.status;
      competing = f.b.claim(kind,limits);
    }
  });
  expect(status).toBe("running");
  expect(competing).toBeNull();
  if (!result.parked) throw new Error("Expected suspension");
  f.a.advance(claim,() => result.next);
  expect(f.b.get(claim.id)).toMatchObject({status:"waiting",lease:null});
});

test("stage state survives retry and lease loss but never bleeds into another stage", () => {
  using f = fixture();
  const first = f.a.claim(kind, limits)!;
  f.a.advance(first, () => ({ to: "waiting", stage: "search", deadline: 120, state: { v: 1, round: 110 } }));
  f.tick(20);
  const stale = f.b.claim(kind, limits)!;
  f.tick(10);
  const fresh = f.a.claim(kind, limits)!;
  expect(() => f.b.checkpoint(stale, { n: 1 }, "other")).toThrow(LostLease);
  expect(() => f.b.advance(stale, () => ({ to: "done" }))).toThrow(LostLease);
  f.a.advance(fresh, () => ({ to: "retry", reason: "timeout", limit: 2, at: 140 }));
  f.tick(10);
  const retry = f.b.claim(kind, limits)!;
  expect(retry.input_json).toBe(first.input_json);
  expect(JSON.parse(retry.state_json!)).toEqual({ v: 1, round: 110 });
  expect(() => f.b.advance(retry, () => ({ to: "ready", stage: "invalid", state: { n: NaN } }))).toThrow();
  expect(() => f.b.advance(retry, () => ({ to: "waiting", stage: "invalid", deadline: Infinity }))).toThrow();
  f.b.advance(retry, () => ({ to: "ready", stage: "publish" }));
  expect(f.a.claim(kind, limits)!.state_json).toBeNull();
});

function fixture() {
  const root = mkdtempSync(join(tmpdir(), "operation-"));
  const file = join(root, "app.sqlite");
  const db = new Database(file);
  initializeApplication(db);
  db.exec("CREATE TABLE effects (id TEXT PRIMARY KEY)");
  const second = new Database(file);
  let now = 100;
  const store = (conn: Database) => new OperationStore(conn, () => {}, () => now);
  const a = store(db), b = store(second);
  a.enqueue("one", kind, "observe", { id: 1 });
  return { a, b, db, tick: (ms: number) => { now += ms; },
    [Symbol.dispose]() { second.close(); db.close(); rmSync(root, { recursive: true, force: true }); } };
}

test("a sleeping transfer keeps its clock and attachment across startup", async () => {
  using f = fixture();
  const attachment = {selection:"original",files:[1,2]};
  const saved = {offline:true,progress:{lastBytes:4,startedAt:10,progressedAt:30,awaitingStart:true}};
  const owner = f.a.claim(kind,limits)!;
  const outcome = await acquisitionTurn(f.a,owner,async waits => {
    waits.carry(attachment);
    const wait = waits.transferWait.location("first",{clientId:"daemon",nativeId:"ABCD"},{rootId:"media",relativePath:"pack"});
    wait.subscribe();
    wait.park([saved],400);
  }, () => 100);
  if (!outcome.parked) throw Error("Expected transfer wait");
  f.a.advance(owner,() => outcome.next);
  const current = f.b.get("one")!;
  expect(current).toMatchObject({status:"waiting",due_ms:500,stage:"observe-transfer"});
  expect(JSON.parse(current.state_json!)).toMatchObject({v:2,attachment,members:[{saved}]});
  initializeApplication(f.db);
  expect(f.a.get("one")).toEqual(current);
  expect(f.b.signalTransfers("torrent:abcd")).toBe(1);
  const claim = f.a.claim(kind,limits)!;
  expect(transferAttachment(claim)).toEqual(attachment);
  await expect(acquisitionTurn(f.a,claim,async waits => {
    waits.transferWait.location("first",{clientId:"daemon",nativeId:"ABCD"},
      {rootId:"media",relativePath:"other"}).subscribe();
  })).rejects.toThrow("changed identity");
  expect(f.b.get(claim.id)?.state_json).toBe(claim.state_json);
  await acquisitionTurn(f.a,claim,async waits => {
    waits.carry(attachment);
    expect(waits.transferWait.location("first",{clientId:"daemon",nativeId:"ABCD"},
      {rootId:"media",relativePath:"pack"}).subscribe()).toEqual([saved]);
  });
});

test("one observed group can advance idle siblings but not absorb a concurrent signal or lease", () => {
  using f = fixture();
  const {a,b} = f;
  a.enqueue("two",kind,"observe",{id:2});
  const owner = a.claim(kind,limits)!;
  const wait = {to:"waiting",stage:"observe",deadline:200,state:{part:2}} as const;
  expect(a.shareObservation(owner,a.get("two")!,wait)).toBe(true);
  const asleep = b.get("two")!;
  expect(asleep).toMatchObject({status:"waiting",due_ms:200});
  expect(b.wake("two")).toBe(true);
  expect(a.shareObservation(owner,asleep,wait)).toBe(false);
  expect(b.get("two")!.due_ms).toBe(100);
  const due = a.get("two")!;
  const own = b.claim(kind,{...limits,concurrency:2,id:"two"})!;
  expect(a.shareObservation(owner,due,wait)).toBe(false);
  expect(a.shareObservation(owner,b.get("two")!,wait)).toBe(false);
  expect(b.advance(own,() => ({to:"retry",reason:"offline",at:103,limit:2}))).toBe("ready");
  f.tick(4);
  expect(a.shareObservation(owner,a.get("two")!,wait)).toBe(false);
  expect(a.get("two")).toMatchObject({due_ms:103,failures:1});
  b.cancel("two");
  expect(a.shareObservation(owner,a.get("two")!,wait)).toBe(false);
  f.tick(6);
  expect(() => a.shareObservation(owner,due,wait)).toThrow(LostLease);
});

test("two connections share limits, renewal, reclaim, cancellation and fencing", () => {
  using f = fixture();
  const { a, b } = f;
  expect(a.enqueue("one", kind, "observe", { id: 1 })).toBe(false);
  expect(() => a.enqueue("one", kind, "observe", { id: 2 })).toThrow("Conflicting");
  const old = a.claim(kind, limits)!;
  b.enqueue("two", kind, "start", {});
  expect(b.claim(kind, limits)).toBeNull();
  f.tick(7);
  expect(a.renew(old, 10)).toBe(true);
  f.tick(4);
  expect(b.claim(kind, limits)).toBeNull();
  f.tick(6);
  const fresh = b.claim(kind, { ...limits, id: "one" })!;
  expect(fresh.lease).not.toBe(old.lease);
  expect(a.renew(old, 10)).toBe(false);
  expect(() => a.advance(old, () => ({ to: "done" }))).toThrow(LostLease);
  expect(a.cancel("one")).toBe(true);
  expect(() => b.advance(fresh, () => ({ to: "done" }))).toThrow(LostLease);
  expect(a.claim(kind, limits)?.id).toBe("two");
});

test("no lost wake either side of committing a wait; deadline also resumes", () => {
  using f = fixture();
  for (const signal of ["before", "after", "timeout"]) {
    const claim = f.a.claim(kind, limits)!;
    if (signal === "before") f.b.wake("one");
    f.a.advance(claim, () => ({ to: "waiting", stage: signal, deadline: 200 }));
    if (signal !== "before") expect(f.b.claim(kind, limits)).toBeNull();
    if (signal === "after") f.b.wake("one");
    if (signal === "timeout") f.tick(100);
    expect(f.b.get("one")?.stage).toBe(signal);
  }
  const last = f.b.claim(kind, limits)!;
  f.b.advance(last, () => ({ to: "done" }));
  expect(f.a.wake("one")).toBe(false);
  expect(f.a.prune(201)).toBe(1);
});

test("domain writes roll back with failed or expired advances; retries respect time and budget", () => {
  using f = fixture();
  const claim = f.a.claim(kind, limits)!;
  expect(() => f.a.advance(claim, () => {
    f.db.exec("INSERT INTO effects VALUES ('before')");
    throw new Error("crash");
  })).toThrow("crash");
  expect(() => f.a.advance(claim, () => {
    f.db.exec("INSERT INTO effects VALUES ('late')");
    f.tick(10);
    return { to: "done" };
  })).toThrow(LostLease);
  expect(f.db.query("SELECT * FROM effects").all()).toEqual([]);
  const retry = () => f.b.advance(f.b.claim(kind, limits)!, () => ({ to: "retry", at: 150, limit: 2, reason: "offline" }));
  retry();
  f.a.wake("one");
  expect(f.a.claim(kind, limits)).toBeNull();
  f.tick(40);
  retry();
  expect(f.a.get("one")).toMatchObject({ status: "failed", failures: 2, failure: "offline" });
  expect(f.b.claim(kind, limits)).toBeNull();
  expect(f.a.prune(200)).toBe(0);
});

test("ordered registrations subscribe before the batch read and park independent clocks without inspecting", async () => {
  using f = fixture();
  const parts = ["a","b"].map(id => ({id,clientId:"daemon",nativeId:id.repeat(40)}));
  const claim = f.a.claim(kind,limits)!;
  const outcome = await acquisitionTurn(f.a,claim,waits => observeTransfers({
    parts,wait:waits.group(parts,{rankingId:42}),
    assertActive() { expect(f.b.get(claim.id)?.status).toBe("running"); },
    async read() {
      for (const part of parts) expect(f.b.signalTransfers("torrent:"+part.nativeId)).toBe(1);
      return parts.map(({id},i) => ({
        id,state:i ? "downloading" as const : "seeding" as const,complete:i === 0,
        bytesDone:20-i,downloadBytesPerSecond:0,observedAt:new Date(100+i).toISOString(),
      }));
    },
    validate(part,row) { expect(part.id).toBe(row.id); },
    async readyForInspection() { throw new Error("Incomplete group"); },
  }),() => 100);
  if (!outcome.parked) throw new Error("Expected suspension");
  f.a.advance(claim,() => outcome.next);
  const op = f.b.get(claim.id)!;
  expect(op.due_ms).toBe(100);
  expect(JSON.parse(op.state_json!)).toMatchObject({
    attachment:{rankingId:42},
    members:parts.map((part,i) => ({...part,saved:{progress:{startedAt:100+i,lastBytes:20-i}}})),
  });
});

test("replacement authenticates the interrupted group and survives lease loss before parking", async () => {
  using f = fixture();
  const original = ["a","b"].map(id => ({id,clientId:"daemon",nativeId:id.repeat(40)}));
  const replacement = [original[1]!,{...original[0]!,id:"new"}];
  const clocks = original.map((_,i) => ({offline:false,progress:{startedAt:10,progressedAt:20,lastBytes:i+1}}));
  const owner = f.a.claim(kind,limits)!;
  const first = await acquisitionTurn(f.a,owner,async waits => {
    const wait = waits.group(original,{rankingId:1});
    wait.subscribe();
    return wait.park(clocks,100);
  },() => 100);
  if (!first.parked) throw Error("Expected suspension");
  f.a.advance(owner,() => first.next);
  f.tick(100);
  const retry = f.b.claim(kind,limits)!;
  const changed = [{...original[0]!,id:"new"},original[1]!];
  await expect(acquisitionTurn(f.b,retry,async waits => {
    waits.resumeGroup(changed);
  })).rejects.toThrow("changed identity");
  await expect(acquisitionTurn(f.b,retry,async waits => {
    waits.group(changed,{rankingId:2}).subscribe();
  })).rejects.toThrow("changed identity");
  expect(f.a.get(owner.id)?.state_json).toBe(retry.state_json);
  await expect(acquisitionTurn(f.b,retry,async waits => {
    waits.resumeGroup(original);
    const wait = waits.group(replacement,{rankingId:2});
    expect(wait.subscribe()).toEqual([clocks[1],undefined]);
    f.tick(limits.leaseMs);
    throw Error("interrupted read");
  })).rejects.toThrow("interrupted read");
  const recovered = f.a.claim(kind,limits)!;
  expect(transferAttachment(recovered)).toEqual({rankingId:2});
  await acquisitionTurn(f.a,recovered,async waits => {
    waits.resumeGroup(replacement);
    expect(waits.group(replacement,{rankingId:2}).subscribe()).toEqual([clocks[1],undefined]);
  });
});

test("SQLite subscribes before reading and rechecks completion after a deferred start on another worker", async () => {
  using f = fixture();
  const ref = {clientId:"fixture",nativeId:"a".repeat(40)}, location = {rootId:"tv",relativePath:"pack"};
  let starts = 0, reads = 0;
  const run = (ops:OperationStore) => withTransferWait(ops,ops.claim(kind,limits)!,transferWait =>
    observeOne({transferWait},"fixture",{
      ref,location,
      observe:async () => {
        expect(f.b.signalTransfers("torrent:" + ref.nativeId)).toBe(1);
        const complete = ++reads === 3;
        return {ref,location,state:complete ? "seeding" : "checking",complete,bytesDone:complete ? 100 : 0,
          sizeBytes:100,downloadBytesPerSecond:0,observedAt:new Date(100).toISOString(),message:null};
      },
      resume:async () => { throw new Error("Cannot start during verification"); },
      resumeWhenStable:async () => { starts++; },
    }),() => 100);
  expect(await run(f.a)).toEqual({parked:true});
  // Resume verifies the same registration under lock before starting.
  expect(reads).toBe(2);
  expect(starts).toBe(1);
  expect(f.b.get("one")?.due_ms).toBe(100);
  expect(await run(f.b)).toMatchObject({parked:false,result:{complete:true}});
  expect(reads).toBe(3);
  expect(starts).toBe(1);
});

test.each(["movie", "tv", "books"])("SQLite transfer signals survive a race and preserve %s progress", async rootId => {
  using f = fixture();
  const ref = { clientId: "managed", nativeId: "a".repeat(40) };
  const source = "torrent:" + ref.nativeId;
  const location = { rootId, relativePath: "owned" };
  let now = 100, reads = 0, bytes = 0, internet = true;
  const tick = (ms: number) => { now += ms; f.tick(ms); };
  async function run() {
    const claim = f.a.claim(kind, limits)!;
    expect(claim).not.toBeNull();
    return withTransferWait(f.a, claim, transferWait => observeOne({
      transferWait, downloadNetworkAvailable: async () => internet,
    }, "attempt:0", { ref, location, stallMs: 1000, observe: async () => {
      if (++reads === 1) {
        expect(f.b.signalTransfers("torrent:other")).toBe(0);
        expect(f.b.signalTransfers(source)).toBe(1);
      }
      return { ref, location, state: "downloading", complete: false, bytesDone: bytes,
        sizeBytes: 100, downloadBytesPerSecond: 0, observedAt: new Date(now).toISOString(), message: null };
    } }), () => now);
  }
  expect(await run()).toEqual({ parked: true });
  expect(reads).toBe(1);
  const checkpoint = JSON.parse(f.b.get("one")!.state_json!);
  expect(checkpoint.members).toMatchObject([{...ref,source,location,saved:{progress:{startedAt:100}}}]);
  expect(f.b.get("one")!.due_ms).toBe(now);
  expect(await run()).toEqual({ parked: true });
  tick(700);
  bytes++;
  expect(f.b.signalTransfers(source)).toBe(1);
  await run();
  expect(f.b.get("one")!.due_ms).toBe(now + 1000);
  tick(800);
  f.b.signalTransfers();
  await run();
  expect(f.b.get("one")!.due_ms).toBe(now + 200);
  tick(200);
  internet = false;
  await run();
  expect(f.b.get("one")!.due_ms).toBe(now + 60_000);
  tick(60_000);
  internet = true;
  await run();
  expect(f.b.get("one")!.due_ms).toBe(now + 1000);
  tick(1000);
  expect(await run()).toMatchObject({ parked: false, result: { complete: false } });
});

test("provider cooldown parks the job without spending attempts or holding the slot", async () => {
  using f = fixture();
  const claim = f.a.claim(kind, limits)!;
  const start = Date.now();
  let calls = 0;
  const result = await acquisitionTurn(f.a, claim, waits => providerStep(waits, async () => {
    calls++;
    throw new ProviderFailure("temporary", 90_000, true);
  }));
  if (!result.parked) throw new Error("Expected suspension");
  f.a.advance(claim, () => result.next);
  expect(calls).toBe(1);
  const row = f.b.get(claim.id)!;
  expect(row).toMatchObject({ stage: "wait-provider", status: "waiting", failures: 0, lease: null });
  expect(row.due_ms).toBeGreaterThanOrEqual(start + 90_000);
  expect(f.b.signalTransfers()).toBe(0);
});
