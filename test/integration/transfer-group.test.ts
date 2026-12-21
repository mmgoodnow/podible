import {expect,test} from "bun:test";
import {threeVolumes as fixture} from "../fixtures/three-volumes";

test.each(["manual","automatic","withdrawn","lost origin","exhausted"])(
  "a first edition waits for publication after the file claim: %s", async scenario => {
    using f = fixture();
    const manual = scenario==="manual" || scenario==="exhausted";
    const writer = manual ? (await f.one(0,"manual")).jobId : await f.automatic(1);
    f.complete(0);
    if (!manual) expect(f.signal(0)).toBe(1);
    // Fail only the publication transaction. The file must survive, but
    // neither the library nor a reader should see the candidate yet.
    f.db.exec(`CREATE TEMP TRIGGER interrupt_promotion BEFORE UPDATE OF preferred_score ON manifestation_keys
      WHEN NEW.preferred_score>=0 BEGIN SELECT raise(ABORT,'interrupted promotion'); END`);
    await expect(f.tick()).rejects.toThrow("interrupted promotion");
    const asset = f.repo.assets.findAssetByProducer(writer)!;
    const id = asset.manifestation_id!;
    const visible = () => f.repo.assets.editions(f.book.id).ebook?.manifestation.id;
    expect(visible()).toBeUndefined();
    expect(f.repo.assets.getManifestationWithContainers(id)).toBeNull();
    expect(f.repo.assets.reviews.get("book:" + id, "upgrade")).toMatchObject({status:"staged",parts:1});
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
      expect(f.db.run("DELETE FROM lifecycle_version_origins WHERE version_id=?",["book:"+id]).changes).toBe(1);

    if (scenario==="manual") expect(f.queue([0])).toMatchObject({idempotent:true,jobId:writer});
    if (scenario==="manual" || scenario==="withdrawn") expect(f.withdraw()).toBe(true);
    if (scenario==="exhausted") {
      expect(f.repo.jobs.retryJob(writer)).toMatchObject({id:writer,status:"queued"});
    } else f.expireBackoff(0);
    expect(await f.tick()).toBe(true);
    f.reopen();
    if (scenario==="withdrawn" || scenario==="lost origin") {
      expect(visible()).toBeUndefined();
      expect(f.repo.assets.getManifestationWithContainers(id)).toBeNull();
    } else {
      expect(f.repo.jobs.getJobStatus(writer)).toBe("succeeded");
      expect(visible()).toBe(id);
      expect(f.repo.assets.reviews.get("book:"+id,"upgrade")).toMatchObject({status:"active"});
      expect(f.db.query("SELECT publisher_id FROM lifecycle_publications WHERE status='active'").values())
        .toEqual([["discovery:"+writer]]);
      if (manual) expect(f.queue([0])).toMatchObject({idempotent:true,jobId:writer});
    }
    expect(f.repo.assets.listAssetsByBook(f.book.id).map(row=>row.id)).toEqual([asset.id]);
    expect(f.client.adds).toEqual([f.hashes[0]!]);
  });

test.each(["redirect","duplicate"])("a job payload cannot %s a recorded destination", async mode => {
  using f = fixture();
  const {jobId} = await f.one(0,"manual");
  const grant = f.repo.jobs.acquisitionParts.destination(f.job(0))!;
  const other = f.repo.assets.addManifestation({bookId:f.book.id,kind:"ebook",label:"Other"});
  expect(f.db.run(`UPDATE jobs SET payload_json=json_set(payload_json,
    '$.manifestationId',?,'$.sequenceInManifestation',?) WHERE id=?`,
    [mode==="redirect" ? other.id : grant.manifestationId,grant.sequenceInManifestation,jobId]).changes).toBe(1);
  f.reopen();
  f.complete(0);
  expect(await f.tick()).toBe(true);
  expect(f.repo.assets.editions(f.book.id).ebook?.manifestation.id).toBe(grant.manifestationId!);
  expect(f.repo.assets.listAssetsByManifestation(other.id)).toEqual([]);
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(1);
});

test.each(["redirect","missing assignment","reassigned during commit"])("a single download cannot publish after %s", async failure => {
  using f = fixture();
  await f.one(0,"manual");
  f.complete(0);
  const writer = f.job(0).id;
  const other = f.repo.assets.addManifestation({bookId:f.book.id,kind:"ebook",label:"Other"});
  if (failure === "reassigned during commit") {
    f.db.exec(`CREATE TEMP TRIGGER move_destination AFTER INSERT ON assets BEGIN
      UPDATE lifecycle_contributions SET version_id='book:${other.id}' WHERE job_id=${writer};
    END`);
  } else if (failure === "redirect") {
    expect(f.db.run("UPDATE lifecycle_contributions SET version_id=? WHERE job_id=?",
      ["book:"+other.id,writer]).changes).toBe(1);
  } else {
    expect(f.db.run("DELETE FROM lifecycle_contributions WHERE job_id=?",[writer]).changes).toBe(1);
  }
  if (failure !== "reassigned during commit") f.reopen();
  await expect(f.tick()).rejects.toThrow(failure==="reassigned during commit" ? "destination" : "Book source changed");
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(0);
  if (failure === "reassigned during commit") {
    expect(f.repo.jobs.acquisitionParts.destination(f.job(0))!.manifestationId).not.toBe(other.id);
    f.db.exec("DROP TRIGGER move_destination");
  }
  expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
  expect(f.client.adds).toHaveLength(1);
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
  expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
  expect(f.op(1)).toMatchObject({stage:"observe-transfer",status:"waiting"});
  f.reopen();
  f.complete(0);
  f.complete(2);
  expect(f.signal(2)).toBe(1);
  expect(await f.tick()).toBe(true);
  expect(f.client.batches).toEqual([f.hashes,f.hashes,f.hashes]);
  f.reopen();
  const files = f.repo.assets.editions(f.book.id).ebook!.containers;
  expect(files.map(asset=>asset.id)).toEqual([0,1,2].map(i=>f.repo.assets.findAssetByProducer(writer,i)!.id));
  expect(files[1]!.id).toBe(middle.id);
  expect(f.repo.jobs.getJobStatus(writer)).toBe("succeeded");
  expect(f.client.adds).toEqual(f.hashes);
  expect(f.client.resumes).toEqual(f.hashes);
});

test.each(["first","later"])("a wake racing the %s group read survives restart without parking on stale progress", async when => {
  using f = fixture();
  const {jobId} = f.queue([0,1,2]);
  if (when==="later") {
    expect(await f.tick()).toBe(true);
    expect(f.signal(0)).toBe(1);
  }
  f.client.duringRead = () => {
    f.complete(2);
    expect(f.signal(2)).toBe(1);
    const {kind,id} = f.op(0);
    expect(f.repo.operations.claim(kind,{id,concurrency:4,leaseMs:30_000})).toBeNull();
  };
  expect(await f.tick()).toBe(true);
  expect(f.op(2).due_ms).toBeLessThanOrEqual(Date.now());
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
  f.client.duringRead = () => {};
  f.reopen();
  expect(await f.tick()).toBe(true);
  expect(f.repo.assets.findAssetByProducer(jobId,2)).not.toBeNull();
  expect(f.job(0).status).toBe("queued");
});

test("withdrawal during a group read cannot start sibling imports or resume a torrent", async () => {
  using f = fixture();
  await f.automatic();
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
  expect(f.op(0)).toMatchObject({stage:"observe-transfer",status:"ready",failures:1});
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
  expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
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
