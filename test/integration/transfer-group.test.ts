import { upgradeInstallation } from "../../scripts/prepare-multipart";
import {expect,test} from "bun:test";
import bencode from "bencode";
import {mkdtempSync,realpathSync,rmSync,writeFileSync} from "node:fs";
import {join} from "node:path";
import {tmpdir} from "node:os";
import {openDatabase} from "../../src/db";
import {runSnatch,runSnatchGroup,triggerAutoAcquire} from "../../src/library/service";
import {bookUpgradeKey} from "../../src/library/quality-state";
import {inspectMetainfo} from "../../src/media/metainfo";
import {torrentCacheKeyFor} from "../../src/media/torrent-cache";
import type {TorrentRef} from "../../src/media/torrent-client";
import {BooksRepo} from "../../src/repo";
import {defaultSettings} from "../../src/settings";
import {operationDispatcher} from "../../src/worker/operation-dispatcher";
import {MockBookTorrentClient} from "../mocks/book-torrents";
import {legacyWriterCommands} from "../fixtures/jobs";

class BatchClient extends MockBookTorrentClient {
  batches:string[][] = [];
  misroute = false;
  duringRead = () => {};
  async inspectGroup(refs:readonly TorrentRef[]) {
    this.batches.push(refs.map(ref => ref.nativeId));
    const snapshot = refs.map(ref => structuredClone(this.records.get(ref.nativeId)!.snapshot));
    if (this.misroute) snapshot[2] = snapshot[1]!;
    this.duringRead();
    return snapshot;
  }
}

function fixture() {
  const root = realpathSync(mkdtempSync(join(tmpdir(),"transfer-group-")));
  const file = join(root,"app.sqlite");
  let db = openDatabase(file);
  let repo = new BooksRepo(db);
  const settings = defaultSettings({libraryRoot:root});
  repo.ensureSettings();
  repo.updateSettings(settings);
  const client = new BatchClient(join(root,".podible","downloads"));
  const reader = repo.identity.upsertUser({provider:"local",providerUserId:"reader",username:"reader"});
  const book = repo.catalog.createBook({title:"Three volumes",author:"An Author"});
  repo.catalog.recordRequest(book.id,reader.id);
  const bytes = Buffer.from("%PDF-1.4\nAn example.");
  const parts = ["one","two","three"].map(title => {
    const torrentBytes = bencode.encode({info:{name:title+".pdf",length:bytes.length,
      "piece length":16384,pieces:Buffer.alloc(20)}});
    const infoHash = inspectMetainfo(torrentBytes).infoHash;
    const source = {provider:"fixture",providerGuid:title,url:"https://fixture.invalid/"+title,infoHash};
    repo.registrationCache.put({...source,key:torrentCacheKeyFor(source),torrentBytes});
    return {...source,title,torrentBytes};
  });
  const hashes = parts.map(part => part.infoHash);
  const job = (i:number) => repo.listReleaseDownloadJobs(repo.bookReleases.byInfoHash(hashes[i]!)!.id)[0]!;
  const op = (i:number) => repo.operations.get(repo.getJobExecution(job(i).id)!.run_id)!;
  const tick = () => operationDispatcher({repo,getSettings:()=>settings,bookTorrentClient:client,
    downloadNetworkAvailable:async () => true,onLog(){}})();
  return {client,hashes,op,job,tick,book,
    get db() {return db;},
    get repo() {return repo;},
    async one(index:number, mode:"automatic"|"manual"|"join") {
      const {torrentBytes,...part} = parts[index]!;
      const item = {bookId:book.id,mediaType:"ebook" as const};
      if (mode === "automatic") {
        const result = await runSnatchGroup(repo,settings,{...item,parts:[part],
          manifestation:{label:null,editionNote:null,selectionNote:"First choice"}},
          {automatic:true,requiresDemand:true,bookTorrentClient:client});
        return result.results[0]!;
      }
      return runSnatch(repo,settings,{...item,...part},{bookTorrentClient:client,
        registration:mode === "join" ? {restore:()=>torrentBytes,pin(){},bound(){}} : undefined});
    },
    renew() {
      repo.catalog.recordRequest(book.id,reader.id);
      return triggerAutoAcquire(repo,book.id,["ebook"]);
    },
    async start(state:"downloading"|"inactive" = "downloading") {
      await runSnatchGroup(repo,settings,{bookId:book.id,mediaType:"ebook",manifestation:{label:null,editionNote:null},parts},
        {automatic:true,requiresDemand:true,bookTorrentClient:client});
      for (const hash of hashes) client.records.get(hash)!.snapshot.state = state;
      expect(client.batches).toHaveLength(0);
    },
    reopen() {db.close();db=openDatabase(file);repo=new BooksRepo(db);},
    complete(i:number) {
      const record = client.records.get(hashes[i]!)!;
      writeFileSync(record.files[0]!.path,bytes);
      Object.assign(record.snapshot,{state:"seeding",complete:true,bytesDone:bytes.length});
    },
    signal(i:number) {return repo.operations.signalTransfers("torrent:"+hashes[i]);},
    expireBackoff(i:number) {
      expect(db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready' AND failures>0",[op(i).id]).changes).toBe(1);
    },
    withdraw() {return repo.catalog.withdrawRequest(book.id,reader.id);},
    [Symbol.dispose]() {db.close();rmSync(root,{recursive:true,force:true});},
  };
}

test.each(["automatic","manual","withdrawn","joined","late join","exhausted","other choice","lost origin"])(
  "a first edition waits for publication after the file claim: %s", async scenario => {
    using f = fixture();
    const first = await f.one(0,scenario === "manual" ? "manual" : "automatic");
    expect(await f.tick()).toBe(true);
    f.complete(0);
    expect(f.signal(0)).toBe(1);
    // Fail only the publication transaction. The file must survive, but
    // neither the library nor a reader should see the candidate yet.
    f.db.exec(`CREATE TEMP TRIGGER interrupt_promotion BEFORE UPDATE OF preferred_score ON manifestation_keys
      WHEN NEW.preferred_score>=0 BEGIN SELECT raise(ABORT,'interrupted promotion'); END`);
    await expect(f.tick()).rejects.toThrow("interrupted promotion");
    const asset = f.repo.assets.findAssetByProducer(first.jobId!)!;
    const id = asset.manifestation_id!;
    const visible = () => f.repo.assets.editions(f.book.id).ebook?.manifestation.id;
    expect(visible()).toBeUndefined();
    expect(f.repo.assets.getManifestationWithContainers(id)).toBeNull();
    expect(f.repo.getJsonState(bookUpgradeKey(id))).toMatchObject({status:"staged",parts:1});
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
      expect(f.db.run("DELETE FROM lifecycle_version_transfers WHERE version_id=?",["book:"+id]).changes).toBe(1);
    if (scenario === "joined") expect(await f.one(0,"join")).toMatchObject({idempotent:true,jobId:first.jobId});
    if (scenario === "other choice") await f.one(1,"manual");
    if (["withdrawn","joined","late join","manual"].includes(scenario)) expect(f.withdraw()).toBe(true);
    if (scenario === "exhausted") {
      expect((await f.one(0,"join")).jobId).toBe(first.jobId);
      expect(f.repo.listJobsByType("acquire")).toHaveLength(0);
      expect(f.withdraw()).toBe(true);
    } else f.expireBackoff(0);
    for (let n=0;n<3 && f.job(0).status!=="succeeded";n++) expect(await f.tick()).toBe(true);
    expect(f.job(0).status).toBe("succeeded");
    if (scenario === "withdrawn" || scenario === "late join") {
      expect(visible()).toBeUndefined();
      f.reopen();
      const next = scenario === "withdrawn" ? f.renew() : (await f.one(0,"join")).jobId!;
      if (scenario === "late join") {
        expect(next).toBeGreaterThan(first.jobId!);
        f.reopen();
        expect((await f.one(0,"join")).jobId).toBe(next);
        expect(f.repo.listJobsByType("acquire")).toHaveLength(1);
      }
      expect(await f.tick()).toBe(true);
      expect(f.repo.getJobStatus(next)).toBe("succeeded");
    }
    if (scenario === "other choice" || scenario === "lost origin") {
      expect(visible()).toBeUndefined();
      expect(f.repo.getJsonState(bookUpgradeKey(id))).toMatchObject({status:"retained"});
      if (scenario === "lost origin") expect(f.repo.assets.getManifestationWithContainers(id)).toBeNull();
    } else {
      expect(visible()).toBe(id);
      expect(f.repo.getJsonState(bookUpgradeKey(id))).toMatchObject({status:"active"});
      expect(f.db.query<{publisher_id:string|null},[string]>("SELECT publisher_id FROM lifecycle_publications WHERE version_id=? AND status='active'")
        .get("book:"+id)?.publisher_id).toBe(scenario === "manual" ? "book:"+first.release.id : null);
    }
    expect(f.repo.assets.listAssetsByBook(f.book.id).map(row => row.id)).toEqual([asset.id]);
    expect(f.client.adds).toEqual(f.hashes.slice(0,scenario === "other choice" ? 2 : 1));
  });

test.each(["lost","redirect","hash only","intact"])("upgrading a pending download: %s", async scenario => {
  using f = fixture();
  await f.one(0,"automatic");
  const [edition] = f.repo.assets.listManifestationsByBook(f.book.id);
  const other = f.repo.assets.addManifestation({bookId:f.book.id,kind:"ebook",label:"Other",preferredScore:0});
  const id = f.job(0).id;
  legacyWriterCommands(f.db);
  f.db.exec("DROP TABLE lifecycle_source_pairs; DROP TABLE lifecycle_writer_destinations; UPDATE lifecycle_installation SET revision=31");
  if (scenario === "lost") f.db.run("UPDATE jobs SET payload_json=NULL WHERE id=?",[id]);
  if (scenario === "redirect") f.db.run("UPDATE jobs SET payload_json=json_set(payload_json,'$.manifestationId',?) WHERE id=?",[other.id,id]);
  if (scenario === "hash only") f.db.run("UPDATE jobs SET payload_json=json_object('infoHash',?) WHERE id=?",[f.hashes[0]!,id]);
  if (scenario === "intact") f.db.run("UPDATE jobs SET payload_json=json_set(payload_json,'$.preferAgentImport',json('true')) WHERE id=?",[id]);
  upgradeInstallation(f.db);
  f.reopen();
  if (scenario === "intact") {
    f.db.run("UPDATE jobs SET payload_json=NULL WHERE id=?",[id]);
    f.reopen();
    expect(f.repo.acquisitionParts!.requireDestination(f.job(0))).toMatchObject({manifestationId:edition!.id,preferAgentImport:true});
  } else {
    expect(f.repo.acquisitionParts!.destination(f.job(0))).toBeNull();
    f.complete(0);
    await expect(f.tick()).rejects.toThrow("destination");
    expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(0);
    expect(f.repo.assets.listManifestationsByBook(f.book.id)).toHaveLength(2);
  }
});

test.each([1,3])("a restart uses the recorded destinations for %i parts without job instructions", async count => {
  using f = fixture();
  if (count === 1) await f.one(0,"automatic");
  else await f.start();
  const [edition] = f.repo.assets.listManifestationsByBook(f.book.id);
  expect(f.db.run("UPDATE jobs SET payload_json=NULL WHERE type='download'").changes).toBe(count);
  f.reopen();
  for (let i=0;i<count;i++) f.complete(i);
  for (let n=0;n<count+3 && await f.tick();n++) f.reopen();
  const active = f.repo.assets.editions(f.book.id).ebook!;
  expect(active?.manifestation.id).toBe(edition!.id);
  expect(active.containers.map(asset => f.repo.assets.producerForAsset(asset.id)))
    .toEqual(Array.from({length:count},(_,i) => f.job(i).id));
  expect(f.repo.assets.listManifestationsByBook(f.book.id)).toHaveLength(1);
  expect(f.client.adds).toEqual(f.hashes.slice(0,count));
});

test.each(["redirect","missing assignment","reassigned during commit"])("a single download cannot publish after %s", async failure => {
  using f = fixture();
  await f.one(0,"automatic");
  expect(await f.tick()).toBe(true);
  f.complete(0);
  expect(f.signal(0)).toBe(1);
  const writer = f.job(0).id;
  const other = f.repo.assets.addManifestation({bookId:f.book.id,kind:"ebook",label:"Other"});
  if (failure === "reassigned during commit") {
    f.db.exec(`CREATE TEMP TRIGGER move_destination AFTER INSERT ON assets BEGIN
      UPDATE lifecycle_writer_destinations SET version_id='book:${other.id}' WHERE job_id=${writer};
    END`);
  } else if (failure === "redirect") {
    expect(f.db.run("UPDATE jobs SET payload_json=json_set(payload_json,'$.manifestationId',?) WHERE id=?",
      [other.id,writer]).changes).toBe(1);
  } else {
    expect(f.db.run("DELETE FROM lifecycle_writer_destinations WHERE job_id=?",[writer]).changes).toBe(1);
    f.db.run("UPDATE jobs SET payload_json=NULL WHERE id=?",[writer]);
  }
  if (failure !== "reassigned during commit") f.reopen();
  await expect(f.tick()).rejects.toThrow("destination");
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toHaveLength(0);
  if (failure === "reassigned during commit") {
    expect(f.repo.acquisitionParts!.requireDestination(f.job(0)).manifestationId).not.toBe(other.id);
    f.db.exec("DROP TRIGGER move_destination");
  }
  expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
  expect(f.client.adds).toHaveLength(1);
});

test("one dispatcher turn observes three transfers and routes completed siblings to their original importers", async () => {
  using f = fixture();
  await f.start();
  expect(await f.tick()).toBe(true);
  expect(f.client.batches).toHaveLength(1);
  expect([...f.client.batches[0]!].sort()).toEqual([...f.hashes].sort());
  for (const i of [0,1,2]) expect(f.op(i)).toMatchObject({stage:"observe-transfer",status:"waiting"});
  expect(await f.tick()).toBe(false);
  f.reopen();
  f.complete(1);
  expect(f.signal(0)).toBe(1);
  await f.tick();
  expect(f.op(1)).toMatchObject({stage:"inspect",status:"ready"});
  expect(f.op(2).status).toBe("waiting");
  f.reopen();
  await f.tick();
  expect(f.job(1).status).toBe("succeeded");
  expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
  f.complete(0);
  f.complete(2);
  expect(f.signal(2)).toBe(1);
  await f.tick();
  expect(f.op(0).stage).toBe("inspect");
  expect(f.client.batches.map(batch => batch.length)).toEqual([3,3,2]);
  f.reopen();
  await f.tick();
  const files = f.repo.assets.editions(f.book.id).ebook?.containers;
  expect(f.db.query("SELECT publisher_id IS NULL FROM lifecycle_publications WHERE status='active'").values()).toEqual([[1]]);
  expect(files?.map(asset => asset.id)).toEqual([0,1,2].map(i => f.repo.assets.findAssetByProducer(f.job(i).id)!.id));
  expect(f.client.adds).toEqual(f.hashes);
  expect(f.client.resumes).toEqual([]);
});

test.each(["first","later"])("a wake racing the %s group read survives restart without parking on stale progress", async when => {
  using f = fixture();
  await f.start();
  if (when === "later") {
    await f.tick();
    expect(f.signal(0)).toBe(1);
  }
  f.client.duringRead = () => {
    f.complete(2);
    expect(f.signal(2)).toBe(1);
  };
  await f.tick();
  expect(f.op(2).due_ms).toBeLessThanOrEqual(Date.now());
  f.client.duringRead = () => {};
  f.reopen();
  await f.tick();
  expect(f.job(2).status).toBe("succeeded");
  expect(f.job(0).status).toBe("queued");
});

test("withdrawal during a group read cannot start sibling imports or resume a torrent", async () => {
  using f = fixture();
  await f.start();
  await f.tick();
  f.complete(1);
  expect(f.signal(0)).toBe(1);
  f.client.duringRead = () => {expect(f.withdraw()).toBe(true);};
  await f.tick();
  f.reopen();
  expect(f.op(1).stage).not.toBe("inspect");
  expect(f.repo.assets.listAssetsByBook(f.book.id)).toEqual([]);
  expect(f.client.resumes).toEqual([]);
});

test("paused parts restart under their own leases without repeating the group read", async () => {
  using f = fixture();
  await f.start("inactive");
  await f.tick();
  expect(f.client.resumes).toHaveLength(1);
  f.reopen();
  await f.tick();
  expect(f.client.resumes).toHaveLength(2);
  await f.tick();
  expect([...f.client.resumes].sort()).toEqual([...f.hashes].sort());
  expect(f.client.batches).toHaveLength(1);
  expect(await f.tick()).toBe(false);
  expect(f.signal(1)).toBe(1);
  await f.tick();
  expect(f.client.batches.map(batch => batch.length)).toEqual([3,3]);
  expect(f.client.resumes).toHaveLength(3);
});

test("a sibling claimed during a read keeps its lease and the right to inspect its own transfer", async () => {
  using f = fixture();
  await f.start();
  await f.tick();
  f.complete(1);
  f.complete(2);
  expect(f.signal(0)).toBe(1);
  f.client.duringRead = () => {
    expect(f.signal(1)).toBe(1);
    const {kind,id} = f.op(1);
    expect(f.repo.operations.claim(kind,{id,concurrency:4,leaseMs:30_000})).not.toBeNull();
  };
  await f.tick();
  f.reopen();
  expect(f.op(1)).toMatchObject({stage:"observe-transfer",status:"running"});
  expect(f.repo.bookReleases.byInfoHash(f.hashes[1]!)?.status).toBe("downloading");
  expect(f.op(2)).toMatchObject({stage:"inspect",status:"ready"});
});

test("a misdirected last member rejects the whole response before any inspection handoff", async () => {
  using f = fixture();
  await f.start();
  await f.tick();
  f.complete(1);
  f.client.misroute = true;
  expect(f.signal(0)).toBe(1);
  await expect(f.tick()).rejects.toThrow("Transfer group changed identity or layout");
  f.reopen();
  for (const i of [1,2]) expect(f.op(i)).toMatchObject({stage:"observe-transfer",status:"waiting",failures:0});
  expect(f.repo.bookReleases.byInfoHash(f.hashes[1]!)?.status).toBe("downloading");
});

test("a moved sibling cannot exhaust a completed writer's retry budget across restart", async () => {
  using f = fixture();
  await f.start();
  await f.tick();
  f.complete(0);
  const moved = f.client.records.get(f.hashes[2]!)!.snapshot;
  moved.location = {...moved.location,relativePath:"moved"};
  expect(f.signal(0)).toBe(1);
  await expect(f.tick()).rejects.toThrow("Transfer group changed identity or layout");
  expect(f.op(0)).toMatchObject({status:"ready",failures:1});
  f.reopen();
  f.expireBackoff(0);
  await f.tick();
  expect(f.job(0).status).toBe("succeeded");
  expect(f.client.batches).toHaveLength(2);
  expect(f.repo.assets.findAssetByProducer(f.job(0).id)).not.toBeNull();
  expect(f.repo.assets.editions(f.book.id).ebook).toBeNull();
  expect(f.signal(2)).toBe(1);
  await expect(f.tick()).rejects.toThrow("Transfer group changed identity or layout");
  f.reopen();
  f.expireBackoff(2);
  await expect(f.tick()).rejects.toThrow("Book torrent identity or location changed");
  expect(f.repo.assets.findAssetByProducer(f.job(2).id)).toBeNull();
  expect(f.client.adds).toEqual(f.hashes);
});
