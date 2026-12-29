import { readFileSync } from "node:fs";
import {expect,spyOn,test} from "bun:test";
import { join } from "node:path";
import { createOperationRuntime } from "../../src/worker/operation-runtime";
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

test("one dispatcher turn observes three transfers and routes completed siblings to their original importers", async () => {
  using f = fixture();
  const writer = await f.start();
  expect(f.client.batches).toEqual([f.hashes]);
  expect(f.op(0).due_ms).toBeGreaterThan(Date.now());
  const members = JSON.parse(f.op(0).state_json!).members;
  expect(members).toMatchObject(f.hashes.map(hash=>({nativeId:hash,source:"torrent:"+hash,
    clientId:f.client.id,id:"torrent:"+f.repo.bookTorrents.get(hash)!.registrationId})));
  expect(await f.tick()).toBe(false);
  f.reopen();
  f.complete(1);
  expect(f.signal(0)).toBe(1);
  expect(await f.tick()).toBe(true);
  const middle = f.repo.assets.findAssetByProducer(writer,1)!;
  expect(middle.source_release_id).toBe(f.repo.bookReleases.byInfoHash(f.hashes[1]!)!.id);
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(1);
  expect(f.repo.assets.editions(f.book.id).audio).toBeNull();
  expect(f.op(1)).toMatchObject({stage:"run",status:"waiting"});
  f.reopen();
  f.complete(0);
  f.complete(2);
  expect(f.signal(2)).toBe(1);
  expect(await f.tick()).toBe(true);
  expect(f.client.batches).toEqual([f.hashes,f.hashes,f.hashes]);
  f.reopen();
  const files = f.repo.assets.editions(f.book.id).audio!.containers;
  expect(files.map(asset=>asset.id)).toEqual([0,1,2].map(i=>f.repo.assets.findAssetByProducer(writer,i)!.id));
  expect(files[1]!.id).toBe(middle.id);
  expect(f.repo.jobs.getJobStatus(writer)).toBe("succeeded");
  expect(f.client.adds).toEqual(f.hashes);
  expect(f.client.resumes).toEqual(f.hashes);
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
      expect(f.repo.operations.claim(kind,{id,concurrency:4,leaseMs:30_000})).toBeNull();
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

test("withdrawal during a group read cannot start sibling imports or resume a torrent", async () => {
  using f = fixture();
  await f.automatic();
  f.expectGroup();
  f.complete(1);
  f.client.records.get(f.hashes[2]!)!.snapshot.state="inactive";
  const resumed = [...f.client.resumes];
  expect(f.signal(0)).toBe(1);
  f.client.duringRead = () => {expect(f.withdraw()).toBe(true);};
  await f.tick();
  f.reopen();
  expect(f.op(1).status).toBe("cancelled");
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
  expect(f.client.resumes).toEqual(resumed);
});

test("paused parts restart together under one lease without repeating the group read", async () => {
  using f = fixture();
  await f.start();
  expect(f.client.resumes).toEqual(f.hashes);
  expect(f.client.batches).toEqual([f.hashes]);
  f.reopen();
  expect(await f.tick()).toBe(false);
  expect(f.signal(1)).toBe(1);
  await f.tick();
  expect(f.client.batches).toEqual([f.hashes,f.hashes]);
  expect(f.client.resumes).toEqual(f.hashes);
});

test("a misdirected last member rejects the whole response before any inspection handoff", async () => {
  using f = fixture();
  const writer = await f.start();
  f.complete(1);
  f.client.misroute = true;
  expect(f.signal(0)).toBe(1);
  await expect(f.tick()).rejects.toThrow("Torrent observation changed identity or layout");
  f.reopen();
  expect(f.op(0)).toMatchObject({stage:"run",status:"ready",failures:1});
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
  expect(f.repo.bookReleases.byInfoHash(f.hashes[1]!)?.status).toBe("downloading");
  f.client.misroute=false;
  f.expireBackoff(0);
  expect(await f.tick()).toBe(true);
  expect(f.repo.assets.findAssetByProducer(writer,1)).not.toBeNull();
});

test("a moved sibling cannot redirect a completed file across restart", async () => {
  using f = fixture();
  const writer = await f.start();
  f.complete(0);
  const moved = f.client.records.get(f.hashes[2]!)!.snapshot;
  const expected = moved.location;
  moved.location = {...expected,relativePath:"moved"};
  expect(f.signal(0)).toBe(1);
  await expect(f.tick()).rejects.toThrow("Torrent observation changed identity or layout");
  f.reopen();
  f.expireBackoff(0);
  await expect(f.tick()).rejects.toThrow("Torrent observation changed identity or layout");
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
  moved.location=expected;
  f.reopen();
  f.expireBackoff(0);
  await f.tick();
  expect(f.repo.assets.findAssetByProducer(writer,0)).not.toBeNull();
  expect(f.repo.assets.findAssetByProducer(writer,2)).toBeNull();
  expect(f.repo.assets.editions(f.book.id).audio).toBeNull();
  expect(f.client.adds).toEqual(f.hashes);
});

test("a restarted acquisition authenticates every subscribed registration before reading the client", async () => {
  using f = fixture();
  await f.start();
  f.complete(0);
  expect(f.signal(0)).toBe(1);
  expect(f.db.run(`UPDATE operations SET state_json=json_set(state_json,
    '$.members[2].id',json_extract(state_json,'$.members[1].id')) WHERE id=?`,[f.op(0).id]).changes).toBe(1);
  f.reopen();
  await expect(f.tick()).rejects.toThrow("Transfer subscription changed identity");
  expect(f.client.batches).toEqual([f.hashes]);
  expect(f.client.resumes).toEqual(f.hashes);
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
});

test("each part can wake the same writer after restart", async () => {
  using f = fixture();
  await f.automatic();
  f.expectGroup();
  const owner = f.op(0).id;
  for (const index of [1, 2, 0]) {
    f.reopen();
    expect(f.op(index).id).toBe(owner);
    expect(f.op(index).due_ms).toBeGreaterThan(Date.now());
    expect(f.repo.operations.signalTransfers("torrent:unrelated")).toBe(0);
    f.complete(index);
    expect(f.signal(index)).toBe(1);
    expect(await f.tick()).toBe(true);
    expect(f.client.adds).toEqual(f.hashes);
    if (index !== 0) expect(f.repo.assets.editions(f.book.id).audio).toBeNull();
  }
  f.reopen();
  expect(f.op(0).status).toBe("done");
  expect(f.repo.assets.editions(f.book.id).audio!.containers).toHaveLength(3);
});
