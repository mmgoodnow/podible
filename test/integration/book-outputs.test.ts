import { stageBookUpgrade } from "../../src/library/quality-state";
import { bookImportStages } from "../../src/worker/imports";
import { RejectedRelease } from "@podible/engine/acquisition";
import { threeVolumes } from "../fixtures/three-volumes";
import { registerBookDownload } from "../../src/media/book-torrents";
import { bookPartWriters } from "../../src/library/book-parts";
import { expect, test } from "bun:test";
import type { Database } from "bun:sqlite";
import { initializeApplication, openDatabase } from "../../src/db";
import { reviewProducer } from "../../src/db/lifecycle/book-attempts";
import { assignDestination } from "../../src/db/lifecycle/writer-destinations";
import { BooksRepo } from "../../src/repo";

function fixture(db: Database) {
  const repo = new BooksRepo(db);
  const bookId = repo.catalog.createBook({title:"Book",author:"Author"}).id;
  const release = (hash: string) => repo.bookReleases.create({
    bookId, provider:"fixture", title:"Book", mediaType:"ebook", url:"fixture",
    infoHash:hash.repeat(40), status:"imported",
  }).id;
  const releaseId = release("a");
  const job = (type: "import" | "download", source = releaseId) =>
    repo.createJob({type,bookId,releaseId:source}).id;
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
  const parent = job("download"), child = job("import"), direct = job("download");
  const newer = job("download"), other = job("import",release("b"));
  const add = (path:string, importKey?:string) => repo.assets.addAsset({...input(path),importKey}).id;
  const first = repo.assets.addAsset({...input("child"),producerJobId:child}).id;
  const second = repo.assets.addAsset({...input("direct"),producerJobId:direct}).id;
  const unknown = [add("manual"),add("missing","import:9999"),add("wrong","import:"+other),
    add("noncanonical","import:0"+newer)];
  // Removing the old keys cannot erase a claim, nor can adding one create it.
  db.run("UPDATE assets SET import_key=NULL");
  db.run("UPDATE assets SET import_key=? WHERE id=?",["import:"+parent,unknown[0]!]);
  initializeApplication(db);
  expect(db.query("SELECT c.job_id,a.id FROM assets a JOIN lifecycle_contributions c ON c.id=a.contribution_id ORDER BY c.job_id").values())
    .toEqual([[child,first],[direct,second]]);
  for (const [producer,asset] of [[child,first],[direct,second]] as const) {
    expect(repo.assets.findAssetByProducer(producer)?.id).toBe(asset);
    expect(repo.assets.producerForAsset(asset)).toBe(producer);
    expect(reviewProducer(db,job("import"),[asset])).toBe(producer);
  }
  expect(reviewProducer(db,job("import"),[first,second])).toBeUndefined();
  for (const id of unknown) expect(repo.assets.producerForAsset(id)).toBeNull();
  for (const id of [parent,newer,other]) expect(repo.assets.findAssetByProducer(id)).toBeNull();
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("one operation can commit separate contributions and retry them out of order", () => {
  using db = openDatabase(":memory:");
  const {repo,job,input} = fixture(db);
  const producerJobId = job("import");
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
  const producerJobId = job("download");
  const asset = repo.assets.addAsset({...input("file"),producerJobId});
  const writer = repo.getJob(producerJobId)!;
  const grant = repo.acquisitionParts.requireDestination(writer);
  db.exec("INSERT INTO lifecycle_transfers(id,client_id,native_id) VALUES('old','client','hash')");
  db.run("UPDATE lifecycle_contributions SET transfer_id='old' WHERE id=?", [grant.contributionId]);
  db.run("DELETE FROM lifecycle_transfers WHERE id='old'");
  initializeApplication(db);
  expect(repo.assets.producerForAsset(asset.id)).toBe(producerJobId);
  expect(repo.assets.findAssetByProducer(producerJobId)?.id).toBe(asset.id);
  expect(repo.acquisitionParts.destination(writer)).toBeNull();
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

for (const type of ["import","download"] as const) {
  test(`book outputs: ${type} commits once with its asset and files`, () => {
    using db = openDatabase(":memory:");
    const {repo,job,release,input} = fixture(db);
    const producerJobId = job(type);
    const write = {...input("new"),producerJobId};
    expect(() => repo.assets.addAsset({...write,producerJobId:job(type,release("b"))}))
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
}

test("delegated downloads follow slot custody, not the original registration offer", async () => {
  using f = threeVolumes();
  await f.start();
  expect(f.db.query("SELECT position FROM lifecycle_choice_parts WHERE role='delegate'").all()).toHaveLength(3);
  f.db.run("UPDATE lifecycle_transfers SET offer_key=CASE WHEN native_id=? THEN '' ELSE 'prior-offer' END",[f.hashes[0]!]);
  const rows = f.repo.listDownloads();
  expect(rows.filter(row => row.current)).toHaveLength(3);
  f.db.run("UPDATE lifecycle_choice_parts SET role='replaced' WHERE position=0");
  expect(f.repo.getDownload(f.job(0).id)?.current).toBe(false);
});

test("one acquisition publishes distinct ordered releases across restarts without child jobs", async () => {
  using f = threeVolumes();
  const bookId = f.book.id;
  const writer = f.renew();
  const candidateId = f.repo.assets.addManifestation({bookId,kind:"ebook"}).id;
  const id = "book:"+candidateId;
  const offers = f.parts.map(p => p.providerGuid);
  stageBookUpgrade(f.repo,{bookId,media:"ebook",candidateId,parts:offers.length,baseline:null,preflight:null});
  f.repo.transaction(() => f.repo.acquisitionParts.start({id,owner:writer,version:id,offers}));
  const publication = () => bookPartWriters(f.repo,{bookId,candidateId,parts:offers.length},
    f.repo.assets.listAssetsByManifestation(candidateId));
  const sources:number[] = [];
  for (const [position,part] of f.parts.entries()) {
    const offer = offers[position]!;
    const releaseId = await registerBookDownload(f.repo,f.settings,bookId,part.torrentBytes,
      {offerKey:offer,bookTorrentClient:f.client}, () => f.repo.transaction(() => {
        const release = f.repo.bookReleases.create({...part,bookId,mediaType:"ebook",status:"snatched"});
        f.repo.bookTorrents.attach(part.infoHash,release.id);
        const {transfer} = f.repo.acquisitionParts.delegatedReceipt(null,"book:"+release.id,part.infoHash);
        f.repo.acquisitionParts.assignSource({id,writer,position,offer,releaseId:release.id,transfer},
          {infoHash:part.infoHash,manifestationId:candidateId,sequenceInManifestation:position});
        return release.id;
      }),"ebook");
    sources.push(releaseId);
    f.reopen();
    const downloads = f.repo.listDownloads();
    expect(downloads.map(row => row.release_id)).toEqual(sources);
    const grant = f.repo.acquisitionParts.destination(f.repo.getJob(writer)!,position)!;
    expect(downloads[position]).toMatchObject({job_id:writer,job_type:"acquire",part:position,current:true,
      contribution_id:grant.contributionId,registration_id:f.repo.bookTorrents.get(part.infoHash)!.registrationId});
    expect(f.repo.getDownload(undefined,grant.contributionId)).toEqual(downloads[position]!);
    if (position) {
      expect(f.repo.getDownload(writer)).toBeNull();
      expect(f.repo.retryDownload(writer)).toBeNull();
    }
    if (position === 2) {
      const run = f.repo.getJobExecution(writer)!.run_id;
      const stage = f.repo.operations.get(run)!.stage;
      f.db.run("UPDATE operations SET status='failed',failure='stopped' WHERE id=?",[run]);
      expect(f.repo.getDownload(writer,grant.contributionId)).toMatchObject({
        stage,job_status:"failed",release_status:"snatched"});
      f.db.run("UPDATE lifecycle_choice_parts SET offer='wrong' WHERE position=2");
      expect(f.repo.retryDownload(writer,grant.contributionId)).toBeNull();
      expect(f.repo.getJob(writer)?.status).toBe("failed");
      f.db.run("UPDATE lifecycle_choice_parts SET offer=? WHERE position=2",[offer]);
      expect(f.repo.retryDownload(writer,grant.contributionId)).toMatchObject({id:writer,status:"queued"});
    }
    expect(publication().kind).toBe("mismatch");
    if (position) expect(() => f.repo.assets.addAsset({bookId,sourceReleaseId:sources[0]!,
      producerJobId:writer,producerPart:position,manifestationId:candidateId,sequenceInManifestation:position,
      kind:"single",mime:"application/pdf",totalSize:10,files:[{path:offer,size:10,start:0,end:9,durationMs:0}]}))
      .toThrow("does not match its producer");
    f.complete(position);
    const commit = async () => {
      const job = f.repo.getJob(writer)!;
      const release = f.repo.bookReleases.get(releaseId)!;
      const grant = f.repo.acquisitionParts.destination(job,position)!;
      const stages = bookImportStages({repo:f.repo,getSettings:()=>f.settings,bookTorrentClient:f.client,onLog(){}},
        job,release,grant);
      const inspected = await stages.inspect(release);
      if (inspected instanceof RejectedRelease) throw inspected;
      const version = await stages.claim(inspected);
      if (version === "done" || version instanceof RejectedRelease) throw Error("No version");
      await stages.publish(version);
      return f.repo.assets.findAssetByProducer(writer,position)!.id;
    };
    const asset = await commit();
    f.reopen();
    expect(await commit()).toBe(asset);
    expect(f.repo.assets.editions(bookId).ebook?.manifestation.id).toBe(position+1===offers.length ? candidateId : undefined);
  }
  expect(publication()).toMatchObject({kind:"mapped",choice:{publisher:{acquisition:"discovery:"+writer}}});
  const review = f.repo.createJob({type:"import",bookId,releaseId:sources[1]!});
  const middle = f.repo.assets.findAssetByProducer(writer,1)!;
  expect(reviewProducer(f.db,review.id,[middle.id])).toBe(writer);
  expect(reviewProducer(f.db,review.id,[f.repo.assets.findAssetByProducer(writer,0)!.id])).toBeUndefined();
  f.db.run("UPDATE lifecycle_choice_parts SET offer='wrong' WHERE position=1");
  expect(publication().kind).toBe("mismatch");
});
