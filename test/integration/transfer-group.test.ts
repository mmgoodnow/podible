import { claimOperation } from "../fixtures/operation-row";
import { readFileSync } from "node:fs";
import {expect,spyOn,test} from "bun:test";
import { join } from "node:path";
import { provenFiles } from "@podible/lifecycle/store";
import { journal } from "@podible/lifecycle/engine-journal";
import { restore } from "../../src/runtime/lifecycle-session";
import { LostLease } from "../../src/runtime/lease";
import { createOperationRuntime } from "../../src/worker/operation-runtime";
import {assertAssemblyReplay} from "../architecture/lifecycle-assembly-replay";
import {threeVolumes,recording as fixture} from "../fixtures/three-volumes";

test.each(["manual","automatic","withdrawn","lost origin","exhausted"])(
  "a first edition waits for publication after the file claim: %s", async scenario => {
    using f = threeVolumes();
    const manual = scenario==="manual" || scenario==="exhausted";
    const writer = manual ? (await f.one(0,"manual")).receipt : await f.automatic(1);
    f.complete(0);
    f.due(0);
    // Fail only the publication transaction. The file must survive, but
    // neither the library nor a reader should see the candidate yet.
    f.db.exec(`CREATE TEMP TRIGGER interrupt_promotion BEFORE UPDATE OF preferred_score ON manifestation_keys
      WHEN NEW.preferred_score>=0 BEGIN SELECT raise(ABORT,'interrupted promotion'); END`);
    await expect(f.tick()).rejects.toThrow("interrupted promotion");
    // The current writer persists its proof before activation. Both the
    // asset and the public edition are created in the activation transaction.
    const published = () => f.db.query<{proof:string},[string]>(`
      SELECT event->>'$.receipt.result.value.result.proof' AS proof FROM lifecycle_engine_events
      WHERE acquisition_id=? AND event->>'$.receipt.result.kind'='publication'
        AND event->>'$.receipt.result.value.result.kind'='ready'`).all(f.owner(0));
    const proofs = published();
    expect(proofs).toHaveLength(1);
    const original = JSON.parse(proofs[0]!.proof).output.objects[0].path;
    expect(readFileSync(original,"utf8")).toStartWith("%PDF-");
    const visible = () => f.repo.assets.editions(f.book.id).ebook?.manifestation.id;
    expect(visible()).toBeUndefined();
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(0);
    if (scenario === "exhausted") {
      for (let i=0;i<6 && f.op(0).status==="ready";i++) {
        f.expireBackoff(0);
        await expect(f.tick()).rejects.toThrow("interrupted promotion");
      }
      expect(f.job(0).status).toBe("failed");
    }
    f.reopen();
    expect(visible()).toBeUndefined();
    if (scenario === "lost origin")
      expect(f.db.run("DELETE FROM lifecycle_source_pairs WHERE acquisition_id=?",[f.owner(0)]).changes).toBe(1);

    if (scenario==="manual") expect(f.queue([0])).toMatchObject({idempotent:true,receipt:writer});
    if (scenario==="manual" || scenario==="withdrawn") expect(f.withdraw()).toBe(true);
    if (scenario==="withdrawn") {
      expect(f.op(0).status).toBe("cancelled");
      expect(await f.tick()).toBe(false);
    } else {
      if (scenario==="exhausted") {
        expect(f.repo.operations.retryFailed("acquisition",f.op(0).id)).toBe(true);
        expect(f.job(0)).toMatchObject({id:writer,status:"queued"});
      } else f.expireBackoff(0);
      if (scenario==="lost origin") await expect(f.tick()).rejects.toThrow("Missing registered transfer");
      else expect(await f.tick()).toBe(true);
    }
    f.reopen();
    if (scenario==="withdrawn" || scenario==="lost origin") {
      expect(visible()).toBeUndefined();
      expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(0);
    } else {
      expect(f.repo.jobs.getJobStatus(writer)).toBe("succeeded");
      expect(visible()).toBeDefined();
      const copies = f.repo.assets.listAssetsByBook(f.book.id);
      expect(copies).toHaveLength(1);
      expect(f.repo.assets.getAssetFiles(copies[0]!.id)[0]!.path).toBe(original);
      expect(f.db.query("SELECT publisher_id FROM lifecycle_publications WHERE status='active'").values())
        .toEqual([[f.owner(0)]]);
      if (manual) expect(f.queue([0])).toMatchObject({idempotent:true,receipt:writer});
    }
    expect(published()).toEqual(proofs);
    expect(f.client.adds).toEqual([f.hashes[0]!]);
    if (scenario==="manual") {
      const {journals}=await assertAssemblyReplay(f.db);
      expect(journals).toMatchObject([{adds:1,delivered:0,activated:["ebook:"+f.book.id]}]);
      expect(f.db.query("SELECT facts->'$.audience' FROM lifecycle_engine_events WHERE event->>'$.receipt.result.kind'='publication'").values())
        .toEqual([["[]"]]);
    }
  });

test("book activity shows a pending publication across restart until the ready receipt arrives", async () => {
  using f=threeVolumes();
  const writer=await f.automatic(1);
  const stage=()=>f.repo.activityReads.bookJobs([writer]).get(writer)?.stage;
  expect(stage()).toBe("run");
  f.complete(0);
  f.due(0);
  f.db.exec(`CREATE TEMP TRIGGER stop_receipt BEFORE INSERT ON lifecycle_engine_events
    WHEN NEW.event->>'$.receipt.result.kind'='publication' BEGIN SELECT raise(ABORT,'lost receipt'); END`);
  await expect(f.tick()).rejects.toThrow("lost receipt");
  f.reopen();
  expect(stage()).toBe("inspect");
  f.expireBackoff(0);
  expect(await f.tick()).toBe(true);
  expect(f.op(0).status).toBe("done");
  expect(stage()).toBe("run");
  expect(f.client.adds).toEqual([f.hashes[0]!]);
});

test.each(["before admission","before first turn","while downloading"])(
  "an independent selection publishes without inventing a viewer after withdrawal %s", async timing => {
    using f = threeVolumes();
    if (timing==="before admission") expect(f.withdraw()).toBe(true);
    const {acquisitionId}=f.queue([0]);
    if (timing==="before first turn") expect(f.withdraw()).toBe(true);
    f.reopen();
    expect(await f.tick()).toBe(true);
    if (timing==="while downloading") expect(f.withdraw()).toBe(true);
    else expect(f.db.query("SELECT facts->'$.demands' FROM lifecycle_engine_events WHERE acquisition_id=? AND turn=0")
      .values(acquisitionId)).toEqual([["[]"]]);
    f.complete(0);
    f.reopen();
    f.due(0);
    expect(await f.tick()).toBe(true);
    expect(f.op(0).status).toBe("done");
    const {journals}=await assertAssemblyReplay(f.db);
    expect(journals).toMatchObject([{adds:1,delivered:0,activated:["ebook:"+f.book.id]}]);
    expect(f.repo.assets.editions(f.book.id).ebook).toBeDefined();
    expect(f.searches).toBe(0);
    expect(f.client.adds).toEqual([f.hashes[0]!]);
  });

test("an independent import settles a pending notice after its viewer withdraws",async ()=>{
  using f = threeVolumes();
  await f.one(0,"manual");
  f.complete(0);
  f.due(0);
  f.db.exec(`CREATE TEMP TRIGGER interrupt_notice BEFORE INSERT ON app_state
    WHEN NEW.key GLOB 'notifications:delivery:v1:*' BEGIN SELECT raise(ABORT,'outbox interrupted'); END`);
  await expect(f.tick()).rejects.toThrow("outbox interrupted");
  const edition=f.repo.assets.editions(f.book.id).ebook?.manifestation.id;
  expect(edition).toBeDefined();
  f.reopen();
  expect(f.withdraw()).toBe(true);
  f.expireBackoff(0);
  expect(await f.tick()).toBe(true);
  expect(f.op(0).status).toBe("done");
  expect(f.repo.assets.editions(f.book.id).ebook?.manifestation.id).toBe(edition);
  expect(f.db.query("SELECT 1 FROM app_state WHERE key GLOB 'notifications:delivery:v1:*'").values()).toEqual([]);
  const {journals}=await assertAssemblyReplay(f.db);
  expect(journals).toMatchObject([{adds:1,delivered:0,activated:["ebook:"+f.book.id]}]);
});

test.each(["authority","selection"])("an independent import cannot inherit changed %s after restart",async fault=>{
  using f = threeVolumes();
  const {acquisitionId}=await f.one(0,"manual");
  expect(f.withdraw()).toBe(true);
  f.complete(0);
  f.reopen();
  f.due(0);
  if (fault==="authority") {
    expect(f.db.run("UPDATE lifecycle_acquisitions SET authority='request' WHERE id=?",[acquisitionId]).changes).toBe(1);
  } else {
    const {decision}=f.db.query<{decision:string},[string]>("SELECT decision_json AS decision FROM lifecycle_acquisitions WHERE id=?").get(acquisitionId)!;
    const saved=JSON.parse(decision);
    const previous=f.repo.rankings.read(saved.fixedSelection) as {acquisitionId:string};
    const other={...previous,selectionNote:"another choice"};
    const replacement=f.db.transaction(()=>f.repo.rankings.save(other))();
    expect(f.db.run("UPDATE lifecycle_acquisitions SET decision_json=json_set(decision_json,'$.fixedSelection',?) WHERE id=?",[replacement,acquisitionId]).changes).toBe(1);
  }
  await expect(f.tick()).rejects.toThrow(fault==="authority" ? "Missing independent import authority" : "selection changed");
  expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
  expect(f.searches).toBe(0);
  expect(f.client.adds).toEqual([f.hashes[0]!]);
});

test.each(["matching","reversed","withdrawn matching","withdrawn reversed"])("a manual release group publishes only in the selected order after restart: %s", async order => {
  using f = fixture();
  const reversed=order.endsWith("reversed");
  f.queue(reversed ? [2,1,0] : [0,1,2]);
  if (order.startsWith("withdrawn")) expect(f.withdraw()).toBe(true);
  await f.tick();
  f.expectGroup();
  for (const i of [2,0,1]) {
    expect(f.repo.assets.editions(f.book.id).audio).toBeNull();
    f.complete(i);
    f.reopen();
    expect(f.signal(i)).toBe(1);
    expect(await f.tick()).toBe(true);
  }
  expect(f.searches).toBe(0);
  f.expectGroup();
  const edition = f.repo.assets.editions(f.book.id).audio;
  if (reversed) {
    f.reopen();
    const owner=f.owner(0);
    const saved=restore(owner,journal(f.db,owner).read());
    expect(saved.state.acquisitions).toMatchObject([{phase:"exhausted"}]);
    expect(saved.last?.reasons.some(r=>r.reason==="pin")).toBe(true);
    expect(saved.last?.effects).toEqual([]);
    expect(f.op(0)).toMatchObject({status:"done",failures:0});
    expect(edition).toBeNull();
    expect(f.db.query("SELECT 1 FROM lifecycle_publications WHERE status='active'").values()).toEqual([]);
  } else {
    expect(edition?.containers).toHaveLength(3);
    for (const [i,asset] of edition!.containers.entries()) {
      const source = f.client.records.get(f.hashes[i]!)!.files[0]!.path;
      expect(readFileSync(f.repo.assets.getAssetFiles(asset.id)[0]!.path)).toEqual(readFileSync(source));
    }
  }
});

test("a recording publishes all three original files in part order across restarts", async () => {
  using f = fixture();
  await f.automatic();
  for (let i=0;i<3;i++) {
    expect(f.repo.assets.editions(f.book.id).audio).toBeNull();
    f.complete(i);
    f.reopen();
    f.due(i);
    expect(await f.tick()).toBe(true);
  }
  f.reopen();
  expect(f.op(0).status).toBe("done");
  expect(f.client.adds).toEqual(f.hashes);
  const edition = f.repo.assets.editions(f.book.id).audio!;
  expect(edition.containers).toHaveLength(3);
  for (const [i,asset] of edition.containers.entries()) {
    const source = f.client.records.get(f.hashes[i]!)!.files[0]!.path;
    expect(readFileSync(f.repo.assets.getAssetFiles(asset.id)[0]!.path)).toEqual(readFileSync(source));
  }
});

test.each(["registration","first","later"])("a wake racing the %s group read survives restart without parking on stale progress", async when => {
  using f = fixture();
  f.queue([0,1,2]);
  if (when==="later") {
    expect(await f.tick()).toBe(true);
    f.expectGroup();
    expect(f.signal(2)).toBe(1);
  }
  // Capture the last member before completion. The stale response must
  // never acknowledge the signal arriving while that response is in flight.
  const inspect = f.client.inspect.bind(f.client);
  let raced = false;
  using observation = spyOn(f.client,"inspect").mockImplementation(async ref => {
    const snapshot = structuredClone(await inspect(ref));
    if (!raced && ref.nativeId === f.hashes[2]) {
      // The registration read and the pre-start read straddle the custody commit.
      const registered = f.db.query("SELECT 1 FROM lifecycle_transfers WHERE native_id=?").get(ref.nativeId);
      if (when==="first" && !registered) return snapshot;
      if (when==="registration") expect(registered).toBeNull();
      raced = true;
      const {kind,id,lease,due_ms} = f.op(0);
      f.complete(2);
      expect(f.signal(2)).toBe(1);
      expect(f.signal(2)).toBe(0);
      expect(f.op(0)).toMatchObject({lease,due_ms,status:"running"});
      expect(claimOperation(f.repo.operations, kind, {id,concurrency:4,leaseMs:30_000})).toBeNull();
    }
    return snapshot;
  });
  expect(await f.tick()).toBe(true);
  expect(raced).toBe(true);
  f.expectGroup();
  expect(f.op(2).due_ms).toBeLessThanOrEqual(Date.now());
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
  f.reopen();
  observation.mockClear();
  expect(await f.tick()).toBe(true);
  if (when==="registration") {
    // The pre-start read already saw completion, so no start or extra poll is due.
    expect(f.client.resumes).toEqual(f.hashes.slice(0,2));
    expect(observation).not.toHaveBeenCalled();
    expect(f.db.query(`SELECT event->>'$.receipt.result.value.state' FROM lifecycle_engine_events
      WHERE event->>'$.receipt.result.kind'='transfer' AND event->>'$.receipt.result.value.id'=?
      ORDER BY turn DESC LIMIT 1`).values("torrent:"+f.client.id+":"+f.hashes[2])).toEqual([["seeding"]]);
  } else expect(observation.mock.calls.map(([ref])=>ref.nativeId)).toEqual([f.hashes[2]!]);
  expect(f.signal(2)).toBe(0);
  expect(f.op(2).status).toBe("waiting");
  expect(f.repo.assets.editions(f.book.id).audio).toBeNull();
  expect(f.client.adds).toEqual(f.hashes);
});

test("each part can signal completion on its first read without a redundant poll", async () => {
  using f = fixture();
  f.queue([0,1,2]);
  const inspect = f.client.inspect.bind(f.client);
  const signalled = new Set<string>();
  const verified = new Set<string>();
  f.client.inspect = async ref => {
    const row = structuredClone(await inspect(ref));
    if (!signalled.has(ref.nativeId)) {
      const i = f.hashes.indexOf(ref.nativeId);
      f.complete(i);
      expect(f.signal(i)).toBe(1);
      expect(f.signal(i)).toBe(0);
      signalled.add(ref.nativeId);
    } else {
      expect(row.complete).toBe(true);
      expect(verified.has(ref.nativeId)).toBe(false);
      verified.add(ref.nativeId);
    }
    return row;
  };
  expect(await f.tick()).toBe(true);
  f.reopen();
  expect(await f.tick()).toBe(false);
  expect(signalled).toEqual(new Set(f.hashes));
  expect(verified).toEqual(signalled);
  expect(f.client.adds).toEqual(f.hashes);
  expect(f.client.resumes).toEqual([]);
  expect(f.repo.assets.editions(f.book.id).audio!.containers).toHaveLength(3);
});

test("the completion watcher rechecks pending transfers once on startup without trusting a completion", async () => {
  using f = fixture();
  await f.automatic();
  f.expectGroup();
  const original = f.op(0);
  // A hint with no matching bytes cannot authorize import.
  expect(f.signal(1)).toBe(1);
  expect(f.signal(1)).toBe(0);
  expect(f.op(0).wake_seq).toBe(original.wake_seq + 1);
  f.reopen();
  using reads = spyOn(f.client,"inspect");
  expect(await f.tick()).toBe(true);
  expect(reads.mock.calls.map(([ref])=>ref.nativeId)).toEqual([f.hashes[1]!]);
  expect(f.repo.assets.editions(f.book.id).audio).toBeNull();
  expect(await f.tick()).toBe(false);
  reads.mockClear();
  for (const i of [0,1,2]) f.complete(i);
  f.reopen();
  const runtime = createOperationRuntime({db:f.db,getSettings:()=>f.settings},join(f.root,"events"));
  await runtime.stop();
  expect(f.repo.operations.signalTransfers()).toBe(0);
  f.reopen();
  expect(await f.tick()).toBe(true);
  expect(reads.mock.calls.map(([ref])=>ref.nativeId).sort()).toEqual([...f.hashes].sort());
  expect(f.repo.assets.editions(f.book.id).audio!.containers).toHaveLength(3);
  expect(f.client.adds).toEqual(f.hashes);
  expect(f.signal(1)).toBe(0);
  expect(f.repo.operations.signalTransfers()).toBe(0);
});

test("a queued completion cannot outlive its registered source", async () => {
  using f = fixture();
  await f.automatic();
  f.complete(2);
  expect(f.signal(2)).toBe(1);
  f.reopen();
  const owner = f.owner(2);
  expect(f.db.run(`DELETE FROM lifecycle_source_pairs WHERE acquisition_id=? AND transfer_id IN
    (SELECT id FROM lifecycle_transfers WHERE native_id=?)`,[owner,f.hashes[2]!]).changes).toBe(1);
  using reads = spyOn(f.client,"inspect");
  await expect(f.tick()).rejects.toThrow("Transfer signal lost its registration");
  expect(reads).not.toHaveBeenCalled();
  expect(f.repo.assets.editions(f.book.id).audio).toBeNull();
});

test("withdrawal during a transfer read prevents publication and further starts", async () => {
  using f = fixture();
  await f.automatic();
  f.complete(1);
  f.client.records.get(f.hashes[2]!)!.snapshot.state="inactive";
  const resumed = [...f.client.resumes];
  expect(f.signal(1)).toBe(1);
  expect(f.signal(2)).toBe(1);
  const inspect = f.client.inspect.bind(f.client);
  using reads = spyOn(f.client,"inspect").mockImplementationOnce(async ref => {
    const snapshot = await inspect(ref);
    expect(f.withdraw()).toBe(true);
    return snapshot;
  });
  await expect(f.tick()).rejects.toBeInstanceOf(LostLease);
  f.reopen();
  expect(f.op(1).status).toBe("cancelled");
  expect(f.signal(1)).toBe(0);
  expect(await f.tick()).toBe(false);
  expect(reads).toHaveBeenCalledTimes(1);
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
  expect(f.client.resumes).toEqual(resumed);
  expect(f.client.adds).toEqual(f.hashes);
});

test.each(["a sibling torrent","a moved torrent"])("%s cannot supply the wrong part after restart", async source => {
  using f = fixture();
  await f.start();
  for (const i of [0,1,2]) f.complete(i);
  const inspect = f.client.inspect.bind(f.client);
  using reads = spyOn(f.client,"inspect").mockImplementation(async ref => {
    if (ref.nativeId !== f.hashes[2]) return inspect(ref);
    if (source==="a sibling torrent") return inspect({...ref,nativeId:f.hashes[1]!});
    const snapshot = await inspect(ref);
    return {...snapshot,location:{...snapshot.location,relativePath:"moved"}};
  });
  expect(f.signal(2)).toBe(1);
  for (const failures of [1,2]) {
    f.reopen();
    await expect(f.tick()).rejects.toThrow("Transfer identity or destination mismatch");
    expect(f.op(2)).toMatchObject({status:"ready",failures});
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
    expect(f.repo.assets.editions(f.book.id).audio).toBeNull();
    f.expireBackoff(2);
  }
  expect(reads.mock.calls.map(([ref])=>ref.nativeId)).toEqual([f.hashes[2]!,f.hashes[2]!]);
  reads.mockRestore();
  f.reopen();
  expect(await f.tick()).toBe(true);
  for (const i of [0,1]) expect(f.signal(i)).toBe(1);
  expect(await f.tick()).toBe(true);
  expect(f.repo.assets.editions(f.book.id).audio!.containers).toHaveLength(3);
  expect(f.db.query(`SELECT native_id FROM (${provenFiles}) WHERE version_acquisition_id=?
    ORDER BY position`).values(f.owner(0)).flat()).toEqual(f.hashes);
  expect(f.client.adds).toEqual(f.hashes);
  expect(f.client.resumes).toEqual(f.hashes);
});

test("a changed client identity invalidates a queued completion before any transfer read", async () => {
  using f = fixture();
  await f.start();
  f.complete(0);
  expect(f.signal(0)).toBe(1);
  expect(f.db.run("UPDATE lifecycle_transfers SET client_id='changed' WHERE native_id=?",[f.hashes[0]!]).changes).toBe(1);
  f.reopen();
  using reads = spyOn(f.client,"inspect");
  await expect(f.tick()).rejects.toThrow("Transfer signal lost its registration");
  expect(reads).not.toHaveBeenCalled();
  expect(f.client.resumes).toEqual(f.hashes);
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
});

test("a complete part waits for verification and retains its selection through storage outages", async () => {
  using f = fixture();
  await f.start();
  for (const i of [0,1,2]) f.complete(i);
  const middle = f.client.records.get(f.hashes[1]!)!.snapshot;
  middle.state = "checking";
  for (const i of [0,1,2]) expect(f.signal(i)).toBe(1);
  expect(await f.tick()).toBe(true);
  expect(f.op(1).status).toBe("waiting");
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
  middle.state = "seeding";
  middle.errorKind = "storage";
  for (let day=0;day<5;day++) {
    middle.observedAt = new Date(Date.parse(middle.observedAt)+86_400_000).toISOString();
    f.reopen();
    f.due(1);
    expect(await f.tick()).toBe(true);
    expect(f.op(1)).toMatchObject({status:"waiting",failures:0});
    expect(f.client.adds).toEqual(f.hashes);
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
  }
  middle.errorKind = null;
  f.reopen();
  expect(f.signal(1)).toBe(1);
  expect(await f.tick()).toBe(true);
  expect(f.repo.assets.editions(f.book.id).audio!.containers).toHaveLength(3);
  expect(f.client.adds).toEqual(f.hashes);
});

test("each part can wake the same writer after restart", async () => {
  using f = fixture();
  await f.automatic();
  f.expectGroup();
  const owner = f.op(0).id;
  using reads = spyOn(f.client,"inspect");
  for (const index of [1, 2, 0]) {
    f.reopen();
    expect(f.op(index).id).toBe(owner);
    expect(f.op(index).due_ms).toBeGreaterThan(Date.now());
    expect(f.repo.operations.signalTransfers("torrent:unrelated")).toBe(0);
    f.complete(index);
    expect(f.signal(index)).toBe(1);
    expect(f.signal(index)).toBe(0);
    reads.mockClear();
    expect(await f.tick()).toBe(true);
    expect(f.client.adds).toEqual(f.hashes);
    expect(reads.mock.calls.map(([ref])=>ref.nativeId)).toEqual([f.hashes[index]!]);
    if (index !== 0) {
      expect(f.repo.assets.editions(f.book.id).audio).toBeNull();
      expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
      expect(await f.tick()).toBe(false);
    }
  }
  f.reopen();
  expect(f.op(0).status).toBe("done");
  expect(f.repo.assets.editions(f.book.id).audio!.containers).toHaveLength(3);
  expect(f.db.query(`SELECT native_id FROM (${provenFiles}) WHERE version_acquisition_id=?
    ORDER BY position`).values(f.owner(0)).flat()).toEqual(f.hashes);
  expect(f.client.resumes).toEqual(f.hashes);
});
