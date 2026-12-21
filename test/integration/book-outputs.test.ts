import { forBookPartWriters } from "../fixtures/inputs";
import { InventoryStore, ReleaseStore } from "@podible/lifecycle/store";
import { threeVolumes } from "../fixtures/three-volumes";
import { bookPartWriters } from "../../src/library/book-parts";
import { expect, spyOn, test } from "bun:test";
import * as observation from "../../src/media/download-observation";
import type { TorrentRef } from "../../src/media/torrent-client";
import type { Database } from "bun:sqlite";
import { initializeApplication, openDatabase } from "../../src/db";
import { reviewProducer } from "../../src/db/lifecycle/book-attempts";
import { assignDestination } from "../../src/db/lifecycle/writer-destinations";
import { testStores } from "../fixtures/stores";

function fixture(db: Database) {
  const repo = testStores(db);
  const bookId = repo.catalog.createBook({title:"Book",author:"Author"}).id;
  const release = (hash: string) => repo.bookReleases.create({
    bookId, provider:"fixture", title:"Book", mediaType:"ebook", url:"fixture",
    infoHash:hash.repeat(40), status:"imported",
  }).id;
  const releaseId = release("a");
  const job = (source = releaseId) =>
    repo.jobs.createJob({type:"import",bookId,releaseId:source}).id;
  const manifestationId = repo.assets.addManifestation({bookId,kind:"ebook"}).id;
  const input = (path: string) => ({
    bookId, sourceReleaseId:releaseId, manifestationId, kind:"single" as const, mime:"application/pdf",
    totalSize:10, files:[{path,size:10,start:0,end:9,durationMs:0}],
  });
  return {repo,job,release,input};
}

test("book outputs: only recorded producers survive restart regardless of import keys", () => {
  using db = openDatabase(":memory:");
  const {repo,job,release,input} = fixture(db);
  const parent = job(), child = job(), direct = job();
  const newer = job(), other = job(release("b"));
  const add = (path:string, importKey?:string) => repo.assets.addAsset({...input(path),importKey}).id;
  const first = repo.assets.addAsset({...input("child"),producerJobId:child}).id;
  const second = repo.assets.addAsset({...input("direct"),producerJobId:direct}).id;
  const unknown = [add("manual"),add("missing","import:9999"),add("wrong","import:"+other),
    add("noncanonical","import:0"+newer)];
  // Historical state only: the old job already finished with a committed file.
  const run = repo.jobs.getJobExecution(direct)!.run_id;
  const oldRun = run.replace(":import:",":download:");
  db.run("UPDATE operations SET id=?,kind='download',status='done' WHERE id=?",[oldRun,run]);
  db.run("UPDATE job_executions SET run_id=? WHERE job_id=?",[oldRun,direct]);
  db.run("UPDATE jobs SET type='download' WHERE id=?",[direct]);
  // Removing the old keys cannot erase a claim, nor can adding one create it.
  db.run("UPDATE assets SET import_key=NULL");
  db.run("UPDATE assets SET import_key=? WHERE id=?",["import:"+parent,unknown[0]!]);
  initializeApplication(db);
  expect(repo.jobs.getJob(direct)).toMatchObject({type:"download",status:"succeeded"});
  expect(db.query("SELECT c.job_id,a.id FROM assets a JOIN lifecycle_contributions c ON c.id=a.contribution_id ORDER BY c.job_id").values())
    .toEqual([[child,first],[direct,second]]);
  for (const [producer,asset] of [[child,first],[direct,second]] as const) {
    expect(repo.assets.findAssetByProducer(producer)?.id).toBe(asset);
    expect(repo.assets.producerForAsset(asset)).toBe(producer);
    expect(reviewProducer(db,job(),[asset])).toBe(producer);
  }
  expect(reviewProducer(db,job(),[first,second])).toBeUndefined();
  for (const id of unknown) expect(repo.assets.producerForAsset(id)).toBeNull();
  for (const id of [parent,newer,other]) expect(repo.assets.findAssetByProducer(id)).toBeNull();
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("one operation can commit separate contributions and retry them out of order", () => {
  using db = openDatabase(":memory:");
  const {repo,job,input} = fixture(db);
  const producerJobId = job();
  const first = {...input("first"),producerJobId};
  const second = {...input("second"),producerJobId,producerPart:1,sequenceInManifestation:1};
  expect(() => repo.assets.addAsset(second)).toThrow("destination");
  db.transaction(() => expect(assignDestination(db,producerJobId,{},1)).toBe(true))();
  const b = repo.assets.addAsset(second);
  initializeApplication(db);
  expect(repo.assets.findAssetByProducer(producerJobId)).toBeNull();
  const a = repo.assets.addAsset(first);
  expect(repo.assets.addAsset(first)).toEqual(a);
  expect(repo.assets.addAsset(second)).toEqual(b);
  expect(repo.assets.findAssetByProducer(producerJobId,1)?.id).toBe(b.id);
  expect(repo.assets.producerForAsset(a.id)).toBe(producerJobId);
  expect(repo.assets.producerForAsset(b.id)).toBe(producerJobId);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("removing a transfer preserves its contribution but revokes permission to write", () => {
  using db = openDatabase(":memory:");
  const {repo,job,input} = fixture(db);
  const producerJobId = job();
  const asset = repo.assets.addAsset({...input("file"),producerJobId});
  const writer = repo.jobs.getJob(producerJobId)!;
  const grant = repo.jobs.acquisitionParts.destination(writer)!;
  db.exec("INSERT INTO lifecycle_transfers(id,client_id,native_id) VALUES('old','client','hash')");
  db.run("UPDATE lifecycle_contributions SET transfer_id='old' WHERE id=?", [grant.contributionId]);
  db.run("DELETE FROM lifecycle_transfers WHERE id='old'");
  initializeApplication(db);
  expect(repo.assets.producerForAsset(asset.id)).toBe(producerJobId);
  expect(repo.assets.findAssetByProducer(producerJobId)?.id).toBe(asset.id);
  expect(repo.jobs.acquisitionParts.destination(writer)).toBeNull();
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("book outputs: import commits once with its asset and files", () => {
  using db = openDatabase(":memory:");
  const {repo,job,release,input} = fixture(db);
  const producerJobId = job();
  const write = {...input("new"),producerJobId};
  expect(() => repo.assets.addAsset({...write,producerJobId:job(release("b"))}))
    .toThrow("does not match its producer");
  db.exec(`CREATE TRIGGER reject_files BEFORE INSERT ON asset_file_keys
    WHEN EXISTS(SELECT 1 FROM assets WHERE contribution_id IS NOT NULL)
    BEGIN SELECT RAISE(ABORT,'file claim failed'); END`);
  expect(() => repo.assets.addAsset(write)).toThrow("file claim failed");
  expect(db.query("SELECT * FROM assets").all()).toEqual([]);
  expect(db.query("SELECT * FROM assets WHERE contribution_id IS NOT NULL").all()).toEqual([]);
  db.exec("DROP TRIGGER reject_files");
  const asset = repo.assets.addAsset(write);
  expect(repo.assets.addAsset(write).id).toBe(asset.id);
  expect(() => repo.assets.addAsset({...write,sequenceInManifestation:1})).toThrow("Import identity reused");
  expect(repo.assets.findAssetByProducer(producerJobId)?.id).toBe(asset.id);
  expect(repo.assets.producerForAsset(asset.id)).toBe(producerJobId);
  db.run("UPDATE assets SET import_key=NULL");
  expect(() => repo.assets.addAsset({...input("second"),producerJobId})).toThrow();
  expect(repo.assets.findAssetByProducer(producerJobId)?.id).toBe(asset.id);
  const fake = repo.assets.addAsset({...input("fake"),importKey:"import:"+producerJobId});
  expect(repo.assets.producerForAsset(fake.id)).toBeNull();
  expect(() => repo.assets.addAsset(write)).toThrow("Import identity reused");
  db.run("DELETE FROM assets WHERE id=?",[asset.id]);
  expect(repo.assets.findAssetByProducer(producerJobId)).toBeNull();
  expect(db.query("SELECT * FROM assets WHERE contribution_id IS NOT NULL").all()).toEqual([]);
});

test("inline downloads follow slot custody, not the original registration offer", async () => {
  using f = threeVolumes();
  const writer = await f.start();
  expect(f.db.query(`SELECT p.position,c.owner_job_id,p.writer_job_id FROM lifecycle_choice_parts p
    JOIN lifecycle_choices c ON c.id=p.choice_id ORDER BY p.position`).values())
    .toEqual([0,1,2].map(position=>[position,writer,writer]));
  const slots = f.db.query<{offer:string;acquisition_id:string;transfer_id:string},[]>(
    "SELECT offer,acquisition_id,transfer_id FROM lifecycle_choice_parts JOIN lifecycle_release_sources USING(release_id)").all();
  f.repo.jobs.transaction(()=>{
    const releases = new ReleaseStore(f.db);
    const inventory = new InventoryStore(f.db);
    for (const slot of slots) {
      const alias = "offer:"+slot.offer;
      releases.reserve(alias);
      releases.attach(slot.acquisition_id,alias);
      inventory.pair(slot.acquisition_id,slot.transfer_id,alias);
    }
  });
  f.db.run("UPDATE lifecycle_transfers SET offer_key=CASE WHEN native_id=? THEN '' ELSE 'prior-offer' END",[f.hashes[0]!]);
  const rows = f.repo.downloads.listDownloads();
  expect(rows.filter(row => row.current)).toHaveLength(3);
  const other = f.repo.jobs.createJob({type:"import",bookId:f.book.id,releaseId:rows[0]!.release_id!});
  expect(f.db.run("UPDATE lifecycle_choice_parts SET writer_job_id=? WHERE position=0",[other.id]).changes).toBe(1);
  expect(f.repo.downloads.getDownload(undefined,rows[0]!.contribution_id)?.current).toBe(false);
});

test("partial and final batches seal only outstanding volumes before import", async () => {
  using f = threeVolumes();
  Object.assign(f.client.capabilities,{canonicalDownloads:true});
  const sealed:string[] = [];
  Object.assign(f.client,{async sealDownload(ref:TorrentRef) {
    f.client.records.get(ref.nativeId)!.snapshot.seedOnly = true;
    sealed.push(ref.nativeId);
  }});
  const writer = await f.start();
  using seal = spyOn(observation,"sealObservedDownload");
  const files = f.client.files.bind(f.client);
  const reads:{hash:string;sealed:string[]}[] = [];
  f.client.files = async ref => {
    reads.push({hash:ref.nativeId,sealed:[...sealed]});
    return files(ref);
  };
  f.complete(2);
  expect(f.signal(2)).toBe(1);
  await f.tick();
  expect(f.repo.assets.findAssetByProducer(writer,2)).not.toBeNull();
  const first = {hash:f.hashes[2]!,sealed:[f.hashes[2]!]};
  expect(reads.splice(0)).toEqual([first,first]);
  f.reopen();
  f.complete(0);
  f.complete(1);
  expect(f.signal(0)).toBe(1);
  await f.tick();
  const order = [f.hashes[2]!,f.hashes[0]!,f.hashes[1]!];
  expect(sealed).toEqual(order);
  expect(seal.mock.calls.map(call=>call[3].ref.nativeId)).toEqual(order);
  expect(reads.map(row => row.hash).sort()).toEqual(order.slice(1).flatMap(hash => [hash,hash]).sort());
  for (const read of reads) expect(read.sealed).toEqual(order);
  expect(f.repo.jobs.getJobStatus(writer)).toBe("succeeded");
});

test("inspection replay without in-memory receipts revalidates each source through sealing", async () => {
  using f = threeVolumes();
  const writer = await f.start();
  using seal = spyOn(observation,"sealObservedDownload");
  using files = spyOn(f.client,"files").mockRejectedValueOnce(Error("Interrupted file proof"));
  for (const index of [0,1,2]) f.complete(index);
  expect(f.signal(0)).toBe(1);
  await expect(f.tick()).rejects.toThrow("Interrupted file proof");
  expect(f.op(0).stage).toBe("inspect");
  expect(seal.mock.calls.map(call=>call[3].ref.nativeId)).toEqual(f.hashes);
  f.reopen();
  f.expireBackoff(0);
  await f.tick();
  expect(seal.mock.calls.map(call=>call[3].ref.nativeId)).toEqual([...f.hashes,...f.hashes]);
  expect(files).toHaveBeenCalledTimes(4);
  expect(f.repo.jobs.getJobStatus(writer)).toBe("succeeded");
});

test("a registration replaced after the partial snapshot cannot supply import files", async () => {
  using f = threeVolumes();
  const writer = await f.start();
  const record = f.client.records.get(f.hashes[1]!)!;
  record.snapshot.registrationDigest = "a".repeat(64);
  f.client.duringRead = () => { record.snapshot.registrationDigest = "b".repeat(64); };
  using files = spyOn(f.client,"files");
  f.complete(1);
  expect(f.signal(1)).toBe(1);
  await expect(f.tick()).rejects.toThrow("Book registration changed after sealing");
  expect(files).not.toHaveBeenCalled();
  expect(f.repo.assets.findAssetByProducer(writer,1)).toBeNull();
});

test("one acquisition publishes distinct ordered releases across restarts without child jobs", async () => {
  using f = threeVolumes();
  const bookId = f.book.id;
  const writer = await f.start();
  f.reopen();
  const candidateId = f.repo.jobs.acquisitionParts.destination(f.job(0))!.manifestationId!;
  const offers = f.db.query<{offer:string},[]>("SELECT offer FROM lifecycle_choice_parts ORDER BY position").all().map(row=>row.offer);
  expect(offers).toHaveLength(3);
  const publication = () => bookPartWriters(forBookPartWriters(f.repo),{bookId,candidateId,parts:offers.length},
    f.repo.assets.listAssetsByManifestation(candidateId));
  const downloads = f.repo.downloads.listDownloads();
  const sources = f.parts.map(part=>f.repo.bookReleases.byInfoHash(part.infoHash)!.id);
  expect(downloads.map(row=>row.release_id)).toEqual(sources);
  for (const [position,part] of f.parts.entries()) {
    const offer = offers[position]!;
    const grant = f.repo.jobs.acquisitionParts.destination(f.repo.jobs.getJob(writer)!,position)!;
    expect(downloads[position]).toMatchObject({job_id:writer,job_type:"acquire",part:position,current:true,
      contribution_id:grant.contributionId,registration_id:f.repo.bookTorrents.get(part.infoHash)!.registrationId});
    expect(f.repo.downloads.getDownload(undefined,grant.contributionId)).toEqual(downloads[position]!);
    if (position) {
      expect(f.repo.downloads.getDownload(writer)).toBeNull();
      expect(f.repo.downloads.retryDownload(writer)).toBeNull();
    }
    if (position === 2) {
      const run = f.repo.jobs.getJobExecution(writer)!.run_id;
      const stage = f.repo.operations.get(run)!.stage;
      f.db.run("UPDATE operations SET status='failed',failure='stopped' WHERE id=?",[run]);
      expect(f.repo.downloads.getDownload(writer,grant.contributionId)).toMatchObject({
        stage,job_status:"failed",release_status:"downloading"});
      f.db.run("UPDATE lifecycle_choice_parts SET offer='wrong' WHERE position=2");
      expect(f.repo.downloads.retryDownload(writer,grant.contributionId)).toBeNull();
      expect(f.repo.jobs.getJob(writer)?.status).toBe("failed");
      f.db.run("UPDATE lifecycle_choice_parts SET offer=? WHERE position=2",[offer]);
      expect(f.repo.downloads.retryDownload(writer,grant.contributionId)).toMatchObject({id:writer,status:"queued"});
    }
    expect(publication().kind).toBe("mismatch");
    if (position) expect(() => f.repo.assets.addAsset({bookId,sourceReleaseId:sources[0]!,
      producerJobId:writer,producerPart:position,manifestationId:candidateId,sequenceInManifestation:position,
      kind:"single",mime:"application/pdf",totalSize:10,files:[{path:offer,size:10,start:0,end:9,durationMs:0}]}))
      .toThrow("does not match its producer");
  }
  const ids:number[]=[];
  for (const position of [0,1,2]) {
    f.complete(position);
    if (position) expect(f.signal(position)).toBe(1);
    expect(await f.tick()).toBe(true);
    ids.push(f.repo.assets.findAssetByProducer(writer,position)!.id);
    f.reopen();
    expect(f.repo.assets.listAssetsByManifestation(candidateId).map(a=>a.id)).toEqual(ids);
    expect(f.repo.assets.editions(bookId).ebook?.manifestation.id).toBe(position+1===offers.length ? candidateId : undefined);
  }
  expect(f.db.query("SELECT type FROM jobs WHERE type IN ('acquire','import','download')").values()).toEqual([["acquire"]]);
  expect(publication()).toMatchObject({kind:"mapped",choice:{publisher:{acquisition:"discovery:"+writer}}});
  const review = f.repo.jobs.createJob({type:"import",bookId,releaseId:sources[1]!});
  const middle = f.repo.assets.findAssetByProducer(writer,1)!;
  expect(reviewProducer(f.db,review.id,[middle.id])).toBe(writer);
  expect(reviewProducer(f.db,review.id,[f.repo.assets.findAssetByProducer(writer,0)!.id])).toBeUndefined();
  f.db.run("UPDATE lifecycle_choice_parts SET offer='wrong' WHERE position=1");
  expect(publication().kind).toBe("mismatch");
});
