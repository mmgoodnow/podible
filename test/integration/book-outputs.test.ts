import { expect, test } from "bun:test";
import { archivedImport } from "../fixtures/archived-book";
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
  // Completed imports can still own published output after the queue was retired.
  const job = (source = releaseId) => archivedImport(db, bookId, source);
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
  db.run("UPDATE operations SET kind='download' WHERE id=?", [run]);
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
