import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { finalizeJobJournalMigration, openDatabase } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { reviewProducer } from "../../src/db/lifecycle/book-attempts";
import { installBookOutputs } from "../../src/db/lifecycle/book-outputs";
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

for (const legacy of [true,false]) {
  test(`book outputs: exact historic producers on ${legacy ? "conversion" : "shared upgrade"}`, () => {
    using db = legacy ? new Database(":memory:") : openDatabase(":memory:");
    if (legacy) {
      db.exec("PRAGMA foreign_keys=ON");
      runMigrations(db);
      finalizeJobJournalMigration(db);
    } else db.exec("DROP TABLE book_import_outputs");
    const {repo,job,release,input} = fixture(db);
    const parent = job("download"), child = job("import"), direct = job("download");
    const newer = job("download"), other = job("import",release("b"));
    const add = (path:string, importKey?:string) => repo.assets.addAsset({...input(path),importKey}).id;
    const first = add("child","import:"+child), second = add("direct","import:"+direct);
    const unknown = [add("manual"),add("missing","import:9999"),add("wrong","import:"+other),
      add("noncanonical","import:0"+newer)];
    if (legacy) {
      expect(repo.assets.findAssetByProducer(child)?.id).toBe(first);
      expect(repo.assets.producerForAsset(first)).toBeNull();
      convertApplication(db);
    } else {
      expect(() => db.transaction(() => {
        installBookOutputs(db);
        throw new Error("interrupted upgrade");
      })()).toThrow("interrupted upgrade");
      expect(db.query("SELECT 1 FROM sqlite_schema WHERE name='book_import_outputs'").get()).toBeNull();
      installBookOutputs(db);
    }
    // Removing the old keys cannot erase a claim, nor can adding one create it.
    db.run("UPDATE assets SET import_key=NULL");
    db.run("UPDATE assets SET import_key=? WHERE id=?",["import:"+parent,unknown[0]!]);
    installBookOutputs(db);
    expect(db.query("SELECT job_id,asset_id FROM book_import_outputs ORDER BY job_id").values())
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
}

for (const type of ["import","download"] as const) {
  test(`book outputs: ${type} commits once with its asset and files`, () => {
    using db = openDatabase(":memory:");
    const {repo,job,release,input} = fixture(db);
    const producerJobId = job(type);
    const write = {...input("new"),producerJobId};
    expect(() => repo.assets.addAsset({...write,producerJobId:job(type,release("b"))}))
      .toThrow("does not match its producer");
    db.exec(`CREATE TRIGGER reject_files BEFORE INSERT ON asset_file_keys
      WHEN EXISTS(SELECT 1 FROM book_import_outputs)
      BEGIN SELECT RAISE(ABORT,'file claim failed'); END`);
    expect(() => repo.assets.addAsset(write)).toThrow("file claim failed");
    expect(db.query("SELECT * FROM assets").all()).toEqual([]);
    expect(db.query("SELECT * FROM book_import_outputs").all()).toEqual([]);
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
    expect(db.query("SELECT * FROM book_import_outputs").all()).toEqual([]);
  });
}
