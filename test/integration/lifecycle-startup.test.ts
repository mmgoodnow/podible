import { forBookAdmission, forQueueBookSelection } from "../fixtures/inputs";
import { queueBookSelection } from "../../src/media/book-selection";
import { Database } from "bun:sqlite";
import { AttemptStore, InventoryStore } from "@podible/lifecycle/store";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { initializeApplication, openDatabase } from "../../src/db";
import { revision } from "../../src/db/lifecycle/installation";
import { testStores } from "../fixtures/stores";
import { admitBookFormats } from "../../src/library/service";
import { acquisitionWork, scheduleAcquisition } from "../../src/db/lifecycle/acquisition-schedule";
import { acquisitionFamily, persistedScope } from "../../src/db/lifecycle/admission-scope";
import { application, bridge, previousBook } from "../fixtures/application";
import { fingerprint } from "@podible/lifecycle/rankings";
import { releaseOfferFromResult } from "../../src/media/release-offer";

function fixture() {
  const root = mkdtempSync(join(tmpdir(), "podible-first-boot-"));
  return {
    file: join(root, "app.sqlite"),
    [Symbol.dispose]() { rmSync(root, { recursive: true, force: true }); },
  };
}

function schema(db: Database) {
  return db.query<{ name: string; type: string; sql: string }, []>(`
    SELECT name,type,sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY type,name`)
    .all().map(row => {
      // SQLite quotes the referenced table when migrating a foreign key via RENAME.
      row.sql = row.sql.replaceAll('REFERENCES "operations"(receipt)', 'REFERENCES operations(receipt)');
      // ALTER TABLE appends these columns on upgraded databases. Compare their full definitions separately.
      const appended = row.name === "lifecycle_transfers" ? /,\s*(layout_json TEXT CHECK\(layout_json IS NULL OR json_valid\(layout_json\)\))/ :
        row.name === "lifecycle_acquisitions" ? /,\s*(decision_json TEXT)/ : null;
      if (!appended) return row;
      return { ...row, column: row.sql.match(appended)?.[1],
        sql: row.sql.replace(appended,"").replace(/\s*,\s*/g,",").replace(/\s+\)/g,")") };
    });
}

test("startup refuses to install tables when SQLite cannot enable foreign keys", () => {
  using db = new Database(":memory:");
  db.exec("PRAGMA foreign_keys=OFF");
  db.transaction(() => {
    // SQLite ignores changes to foreign_keys inside an existing transaction.
    expect(() => initializeApplication(db)).toThrow("requires foreign keys");
    expect(schema(db)).toEqual([]);
  })();
});

test("first boot and offline conversion install identical application objects and job constraints", () => {
  using f = fixture();
  using converted = application(f.file + ".baseline", "converted");
  using fresh = openDatabase(f.file);
  expect(fresh.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[revision]]);
  expect(fresh.query("SELECT name FROM sqlite_schema WHERE name IN ('movie_versions','tv_versions','media_torrents')").all()).toEqual([]);
  // Older installations may retain the unused TV layout cache at this revision.
  expect(schema(fresh)).toEqual(schema(converted).filter(row => row.name !== "lifecycle_reuse_layouts"));
  expect(converted.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[revision]]);
  expect(fresh.query("PRAGMA foreign_keys").values()).toEqual([[1]]);
  expect(fresh.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
  expect(fresh.query("PRAGMA foreign_key_check").values()).toEqual([]);
  const repo = testStores(fresh);
  const job = repo.jobs.schedule({ type:"metadata_hydration" });
  expect(() => fresh.run("UPDATE operations SET acquisition_id='missing' WHERE receipt=?", [job.id])).toThrow(/FOREIGN KEY/);
  using worker = openDatabase(f.file);
  expect(testStores(worker).jobs.getJob(job.id)).toEqual(job);
  expect(worker.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[revision]]);
});

test.each(["fresh","51"])("opaque transfer registrations survive restart: %s", prior => {
  using f = fixture();
  const id = "part:opaque", client = "fixture", native = "a".repeat(40);
  {
    using db = application(f.file, prior === "51" ? "converted" : "fresh");
    if (prior === "51") {
      db.exec(`DROP INDEX lifecycle_registration;
        ALTER TABLE lifecycle_transfers DROP COLUMN registration_id;
        ALTER TABLE lifecycle_transfers ADD COLUMN registration_id INTEGER CHECK(
          (registration_id IS NULL AND location_json IS NULL AND offer_key IS NULL AND observation_json IS NULL)
          OR (registration_id IS NOT NULL AND registration_id>0 AND id='torrent:'||registration_id
            AND location_json IS NOT NULL AND offer_key IS NOT NULL));
        CREATE UNIQUE INDEX lifecycle_registration ON lifecycle_transfers(registration_id);
        UPDATE lifecycle_installation SET revision=51;`);
    }
    db.transaction(() => {
      const store = new InventoryStore(db);
      store.register({id,clientId:client,nativeId:native});
      store.reserveRegistration(client,"b".repeat(40),"{}","old");
      db.run("UPDATE lifecycle_transfers SET observation_json='[]' WHERE registration_id=1");
      db.run("INSERT INTO tv_acquisition_pack_evidence VALUES (1,'{}')");
      db.run("UPDATE lifecycle_transfer_sequence SET issued=8");
    })();
  }
  if (prior==="51") bridge(f.file);
  {
    using db = openDatabase(f.file);
    expect(db.query("SELECT id,location_json,offer_key,observation_json FROM lifecycle_transfers WHERE registration_id=1")
      .values()).toEqual([["torrent:1","{}","old","[]"]]);
    expect(db.query("SELECT * FROM tv_acquisition_pack_evidence").values()).toEqual([[1,"{}"]]);
    for (const table of ["tv_acquisition_pack_evidence","tv_acquisition_rejections"])
      expect(db.query(`SELECT "table","to" FROM pragma_foreign_key_list(?) WHERE "from"='torrent_id'`)
        .values(table)).toEqual([["lifecycle_transfers","registration_id"]]);
    expect(() => db.run("DELETE FROM lifecycle_transfers WHERE registration_id=1")).toThrow(/FOREIGN KEY/);
    db.transaction(() => {
      const store = new InventoryStore(db);
      expect(() => store.registerReservedTransfer("missing",client,native,"{}","offer")).toThrow();
      expect(() => store.registerReservedTransfer(id,"wrong",native,"{}","offer")).toThrow();
      expect(() => store.registerReservedTransfer(id,client,"wrong","{}","offer")).toThrow();
      expect(store.registerReservedTransfer(id,client,native,"{}","offer")).toBe(9);
      expect(() => store.registerReservedTransfer(id,client,native,"[]","offer")).toThrow();
      expect(() => store.registerReservedTransfer(id,client,native,"{}","wrong")).toThrow();
      for (const change of ["id=''","registration_id=0","registration_id=1","registration_id=NULL","location_json=NULL","offer_key=NULL"])
        expect(() => db.run("UPDATE lifecycle_transfers SET "+change+" WHERE registration_id=9")).toThrow(/constraint/i);
    })();
  }
  using reopened = openDatabase(f.file);
  reopened.transaction(() => {
    expect(new InventoryStore(reopened).registerReservedTransfer(id,client,native,"{}","offer")).toBe(9);
  })();
  expect(reopened.query("SELECT issued FROM lifecycle_transfer_sequence").values()).toEqual([[9]]);
  expect(reopened.query("PRAGMA foreign_key_check").values()).toEqual([]);
});

test.each([5, 20, 30, 31, 32, 33, 34, 38, 51, 55, revision + 1])("rejects revision %i before changing journal mode", value => {
  using f = fixture();
  {
    using db = openDatabase(f.file);
    db.run("UPDATE lifecycle_installation SET revision=?", [value]);
    db.exec("PRAGMA journal_mode=DELETE");
  }
  expect(() => openDatabase(f.file)).toThrow("Unsupported lifecycle installation");
  using original = new Database(f.file, { readonly:true });
  expect(original.query("PRAGMA journal_mode").values()).toEqual([["delete"]]);
  expect(original.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[value]]);
});

test.each(["lifecycle_file_sources","lifecycle_version_origins"])("the revision marker cannot conceal a missing part column on %s", table => {
  using f = fixture();
  using db = openDatabase(f.file);
  // Some SQLite builds reject the rename while a view joins USING(part).
  // Preserve the original view and damage only the underlying column.
  const view = db.query<{sql:string},[]>("SELECT sql FROM sqlite_schema WHERE type='view' AND name='lifecycle_transfer_files'").get()!;
  db.exec(`DROP VIEW lifecycle_transfer_files;
    ALTER TABLE ${table} RENAME COLUMN part TO lost_part;
    ${view.sql}`);
  expect(db.query("SELECT name FROM pragma_table_info(?) WHERE name='part'").get(table)).toBeNull();
  expect(()=>initializeApplication(db)).toThrow("Incomplete lifecycle installation");
});

test.each(["operation_cutover","lifecycle_choice_parts","lifecycle_contributions","lifecycle_source_pairs","lifecycle_version_origins"])("restart never reconstructs a lost %s from commands", table => {
  using f = fixture();
  {
    using db = openDatabase(f.file);
    db.exec("DROP TABLE " + table);
  }
  expect(() => openDatabase(f.file)).toThrow("Incomplete lifecycle installation");
  using original = new Database(f.file, { readonly:true });
  expect(original.query("SELECT 1 FROM sqlite_schema WHERE name=?").get(table)).toBeNull();
});

function readers(db: Database) {
  const repo = testStores(db);
  const reader = (username: string) => repo.identity.upsertUser({ provider:"local",providerUserId:username,username });
  const book = repo.catalog.createBook({ title:"Atlas",author:"Writer",addedByUserId:reader("first").id });
  return { repo, id:book.id, second:reader("second").id };
}

function cancel(db: Database, id:string) {
  db.transaction(() => {
    expect(testStores(db).operations.cancel("acquisition:"+id)).toBe(true);
    new AttemptStore(db).finish(id,new Date().toISOString(),"cancelled");
  })();
}

test.each(["discovery","specific-discovery"])("restart never infers acquisition intent from a %s job", reason => {
  using f = fixture();
  using db = openDatabase(f.file);
  const {repo, id} = readers(db);
  const audio = admitBookFormats(forBookAdmission(repo),id,["audio"],{priorFailure:reason==="specific-discovery"}).acquisitionId!;
  const ebook = repo.jobs.admit({kind:"book",bookId:id,formats:["ebook"],reason:"recovery"}).primary!.acquisition.id;
  db.run("UPDATE lifecycle_acquisitions SET reason=? WHERE id=?", [reason,audio]);
  db.run("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES ('unrelated:1','discovery','open','then')");
  const saved = (db:Database) => db.query("SELECT * FROM lifecycle_acquisitions ORDER BY id").all();
  const before = saved(db);
  using worker = openDatabase(f.file);
  expect(() => acquisitionFamily(worker,audio,repo.jobs.familyIdentities)).toThrow("Incomplete acquisition authorization");
  expect(() => persistedScope(worker,audio,{})).toThrow("Invalid acquisition reason");
  expect(persistedScope(worker,ebook,{}).action).toBe("recovery");
  expect(saved(worker)).toEqual(before);
});

test("restart does not repair unreadable book jobs or redirect their checkpoints", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const {repo, id} = readers(db);
  const audio = admitBookFormats(forBookAdmission(repo),id,["audio"]).acquisitionId!;
  const ebook = admitBookFormats(forBookAdmission(repo),id,["ebook"]).acquisitionId!;
  db.run("UPDATE operations SET input_json='{}' WHERE id=?", ["acquisition:"+audio]);
  db.run("UPDATE operations SET input_json=? WHERE id=?", [JSON.stringify({acquisitionId:audio}),"acquisition:"+ebook]);
  const before = db.query("SELECT * FROM operations ORDER BY id").all();
  using worker = openDatabase(f.file);
  expect(()=>testStores(worker)).toThrow("prevent SQLite worker startup");
  for (const attempt of [audio,ebook])
    expect(() => repo.operations.claimIndependent(acquisitionWork,"acquisition:"+attempt)).toThrow("Invalid independent operation");
  expect(()=>admitBookFormats(forBookAdmission(repo),id)).toThrow("Incomplete acquisition authorization");
  expect(worker.query("SELECT * FROM operations ORDER BY id").all()).toEqual(before);
});

test("another reader joins the active format after restart and only searches for missing formats", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id,second } = readers(db);
  const audio = admitBookFormats(forBookAdmission(repo),id,["audio"]).acquisitionId!;
  using worker = openDatabase(f.file);
  const next = testStores(worker);
  next.catalog.recordRequest(id,second);
  const both = admitBookFormats(forBookAdmission(next),id);
  const ebook = both.acquisitionId!;
  expect(both.acquisitionIds).toEqual([audio,ebook]);
  expect(persistedScope(worker,ebook,{}).items.map(item=>item.format)).toEqual(["ebook"]);
  expect(admitBookFormats(forBookAdmission(repo),id,["audio"]).acquisitionId).toBe(audio);
  expect(admitBookFormats(forBookAdmission(repo),id,["ebook"]).acquisitionId).toBe(ebook);
  expect(repo.jobs.listJobsByType("acquire")).toEqual([]);
  cancel(worker,audio);
  expect(repo.jobs.bookReservations(id,["audio"])).toEqual([]);
  const replacement = admitBookFormats(forBookAdmission(repo),id,["audio"]).acquisitionId;
  expect(replacement).not.toBe(audio);
  expect(()=>next.jobs.transaction(()=>scheduleAcquisition(worker,audio))).toThrow("closed acquisition");
  expect(repo.operations.get("acquisition:"+audio)?.status).toBe("cancelled");
  expect(repo.catalog.deleteBook(id)).toBe(true);
  expect(worker.query("SELECT id FROM lifecycle_acquisitions").all()).toEqual([]);
  expect(worker.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test.each(["cooldown","retry"])("another reader joins without bypassing an existing %s", reason => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id,second } = readers(db);
  const attempt = admitBookFormats(forBookAdmission(repo),id,["audio"]).acquisitionId!;
  const run = "acquisition:"+attempt;
  const claim = repo.operations.claimIndependent(acquisitionWork,run)!;
  const deadline = Date.now() + 60_000;
  repo.operations.advance(claim,() => reason === "cooldown"
    ? {to:"waiting",stage:"run",deadline}
    : {to:"retry",reason:"temporary",limit:2,at:deadline});
  const before = repo.operations.get(run);
  repo.catalog.recordRequest(id,second);
  expect(admitBookFormats(forBookAdmission(repo),id,["audio"]).acquisitionId).toBe(attempt);
  expect(repo.operations.get(run)).toEqual(before);
});

test("ending a discovery and handing its item to a transfer are fenced by the same transaction", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const search = admitBookFormats(forBookAdmission(repo),id,["ebook"]).acquisitionId!;
  expect(persistedScope(db,search,{}).items.map(item=>item.id)).toEqual(["ebook:"+id]);
  expect(() => persistedScope(db,search,{workId:"book:"+(id+1)})).toThrow(/mismatched acquisition coverage/i);
  const run = "acquisition:"+search;
  const claim = () => repo.operations.claimIndependent(acquisitionWork,run)!;
  const first = claim();
  repo.operations.advance(first,() => ({ to:"retry",reason:"fixture",limit:1,at:Date.now() }));
  expect(repo.jobs.bookReservations(id,["ebook"])).toEqual([]);
  repo.jobs.transaction(()=>scheduleAcquisition(db,search));
  const retry = claim();
  expect(()=>repo.operations.advance(first,()=>({to:"done"}))).toThrow(/lease/);
  db.exec(`CREATE TRIGGER interrupt BEFORE UPDATE OF status ON lifecycle_acquisitions
    WHEN NEW.status='finished' BEGIN SELECT RAISE(ABORT,'interrupted handoff'); END`);
  const handoff = () => repo.jobs.transaction(() => {
    const transfer = queueBookSelection(forQueueBookSelection(repo),{bookId:id,mediaType:"ebook",parts:[
      {mediaType:"ebook",title:"Atlas",provider:"fixture",infoHash:"a".repeat(40),url:"https://fixture.invalid/atlas"},
    ]});
    repo.operations.advance(retry,() => {
      new AttemptStore(db).finish(search,new Date().toISOString());
      return {to:"done"};
    });
    return transfer.acquisitionId;
  });
  expect(handoff).toThrow(/interrupted handoff/);
  expect(db.query("SELECT id FROM lifecycle_acquisitions").values()).toEqual([[search]]);
  expect(repo.operations.get(run)?.status).toBe("running");
  expect(admitBookFormats(forBookAdmission(repo),id,["ebook"]).acquisitionId).toBe(search);
  db.exec("DROP TRIGGER interrupt");
  const transfer = handoff();
  expect(repo.jobs.bookReservations(id,["ebook"]).map(row => row.acquisition)).toEqual([transfer]);
  expect(admitBookFormats(forBookAdmission(repo),id,["ebook"]).acquisitionId).toBe(transfer);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

function pinnedBook(job:number, mediaType:"audio"|"ebook") {
  const infoHash = "a".repeat(40), baseline = "b".repeat(64);
  const part = {mediaType,title:"Atlas",provider:"fixture",url:"https://example.invalid/book",
    guid:null,infoHash,sizeBytes:null,seeders:null,leechers:null,raw:{}};
  const plan = {
    acquisitionId:"discovery:"+job,baseline,first:0,position:0,
    attempts:[{ids:null,selection:{manifestation:{label:null,editionNote:null,language:null},parts:[part]}}],
    context:{backup:false,review:{mode:"deterministic" as const,trigger:"none" as const,confidence:1,reason:"fixture",error:null}},
  };
  const adding = {part:0,key:releaseOfferFromResult(part).key,cache:{row:1,keyDigest:baseline,infoHash},
    clientId:"fixture",rootToken:"token",rootPath:"/fixture",baseline};
  return {plan,adding};
}

test("offline conversion resumes a lost book add without duplicating either search", () => {
  using f = fixture();
  const {id,search,run,audio} = previousBook(f.file,"pending");
  // A key alone cannot distinguish a lost reply from an unrelated add.
  expect(() => openDatabase(f.file)).toThrow("Unsupported lifecycle installation");
  expect(() => bridge(f.file)).toThrow(/Unsafe book checkpoint/);
  const {plan,adding} = pinnedBook(search,"ebook");
  const saved = {v:1,...plan}, rankingId = fingerprint(saved);
  const selection = {rankingId,adding,approved:{position:0,assessment:null}};
  {
    using old = new Database(f.file);
    expect(old.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[38]]);
    expect(old.query("SELECT state_json ->> '$.ebook.adding.key' FROM operations WHERE id=?").values(run)).toEqual([["pending"]]);
    old.run("INSERT INTO app_state(key,value_json,updated_at) VALUES(?,?,?)",
      ["acquisition:ranking:"+rankingId,JSON.stringify(saved),new Date().toISOString()]);
    old.run("UPDATE operations SET state_json=? WHERE id=?",[JSON.stringify({v:1,book:id,ebook:selection}),run]);
  }
  bridge(f.file);
  using worker = openDatabase(f.file);
  const next = testStores(worker);
  const operation = next.operations.get(run)!;
  expect(operation.stage).toBe("register");
  expect(JSON.parse(operation.state_json!)).toEqual({v:1,book:id,selection});
  expect(next.jobs.bookReservations(id,["ebook"])).toEqual([{acquisition:"discovery:"+search,items:["ebook"],specific:false}]);
  expect(admitBookFormats(forBookAdmission(next),id,["ebook"]).acquisitionId).toBe("discovery:"+search);
  expect(next.operations.get("acquisition:discovery:"+search)?.input_json).toBe(JSON.stringify({acquisitionId:"discovery:"+search}));
  expect(admitBookFormats(forBookAdmission(next),id,["audio"]).acquisitionId).toBe("discovery:"+audio);
  expect(next.jobs.listJobsByType("acquire")).toEqual([]);
});

test("a checkpointed format is not reserved by its waiting sibling across restart and retry", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const [audio,ebook] = admitBookFormats(forBookAdmission(repo),id,["audio","ebook"]).acquisitionIds;
  const run = "acquisition:"+ebook;
  const initial = repo.operations.claimIndependent(acquisitionWork,run)!;
  const state = {v:1,book:id};
  repo.operations.checkpoint(initial,state);
  const finished = repo.operations.claimIndependent(acquisitionWork,"acquisition:"+audio)!;
  repo.operations.advance(finished,()=>{
    new AttemptStore(db).finish(audio!,new Date().toISOString());
    return {to:"done"};
  });
  repo.operations.advance(initial,() => ({to:"retry",reason:"fixture",limit:3,at:Date.now()}));
  using worker = openDatabase(f.file);
  const next = testStores(worker);
  const claim = next.operations.claimIndependent(acquisitionWork,run)!;
  expect(JSON.parse(claim.state_json!)).toEqual(state);
  expect(next.jobs.bookReservations(id,["audio"])).toEqual([]);
  expect(admitBookFormats(forBookAdmission(next),id,["ebook"]).acquisitionId).toBe(ebook);
  const replacement = admitBookFormats(forBookAdmission(next),id,["audio"]).acquisitionId!;
  expect(replacement).not.toBe(audio);
  next.operations.advance(claim,() => ({to:"retry",reason:"fixture",limit:1,at:Date.now()}));
  next.jobs.transaction(()=>scheduleAcquisition(worker,ebook!));
  expect(admitBookFormats(forBookAdmission(next),id,["ebook"]).acquisitionId).toBe(ebook);
  const retry = next.operations.claimIndependent(acquisitionWork,run)!;
  expect(persistedScope(worker,ebook!,{}).items.map(item=>item.format)).toEqual(["ebook"]);
  next.operations.checkpoint(retry,{...state,completed:true});
  expect(admitBookFormats(forBookAdmission(next),id,["ebook"]).acquisitionId).toBe(ebook);
  cancel(worker,ebook!);
  expect(next.jobs.bookReservations(id,["ebook"])).toEqual([]);
  expect(()=>next.jobs.transaction(()=>scheduleAcquisition(worker,ebook!))).toThrow("closed acquisition");
  expect(next.operations.get(run)?.status).toBe("cancelled");
  expect(next.jobs.bookReservations(id,["audio"]).map(row=>row.acquisition)).toEqual([replacement]);
});

test("manual selection retries reserve the format and exclude a competing search retry", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const search = admitBookFormats(forBookAdmission(repo),id,["audio"]).acquisitionId!;
  cancel(db,search);
  const choose = () => queueBookSelection(forQueueBookSelection(repo),{bookId:id,mediaType:"audio",parts:[
    {mediaType:"audio",title:"Atlas",provider:"fixture",infoHash:"a".repeat(40),url:"https://fixture.invalid/atlas"},
  ]}).acquisitionId;
  const first = choose();
  cancel(db,first);
  const selection = choose();
  expect(selection).not.toBe(first);
  expect(choose()).toBe(selection);
  expect(admitBookFormats(forBookAdmission(repo),id,["audio"]).acquisitionId).toBe(selection);
  expect(()=>repo.jobs.transaction(()=>scheduleAcquisition(db,search))).toThrow("closed acquisition");
  expect(repo.operations.get("acquisition:"+search)?.status).toBe("cancelled");
  cancel(db,selection);
  expect(admitBookFormats(forBookAdmission(repo),id,["audio"]).acquisitionId).not.toBe(selection);
  expect(()=>repo.jobs.transaction(()=>scheduleAcquisition(db,selection))).toThrow("closed acquisition");
  expect(repo.operations.get("acquisition:"+selection)?.status).toBe("cancelled");
});

test("neither a limited feed batch nor operator exclusions replace a full search", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const directed = admitBookFormats(forBookAdmission(repo),id,["ebook"],{rejectedGuids:["excluded"]}).acquisitionId;
  const full = admitBookFormats(forBookAdmission(repo),id);
  const audio = full.acquisitionId!;
  expect(full.acquisitionIds).toHaveLength(2);
  expect(full.acquisitionIds).not.toContain(directed);
  const ebook = admitBookFormats(forBookAdmission(repo),id,["ebook"]).acquisitionId!;
  expect(ebook).not.toBe(audio);
  expect(persistedScope(db,audio,{}).items.map(m=>m.format)).toEqual(["audio"]);
  expect(persistedScope(db,ebook,{}).items.map(m=>m.format)).toEqual(["ebook"]);
  // A delivery can signal only the existing owner. It cannot narrow the
  // admitted search to one page or attach it to an operator's exclusions.
  const before = repo.operations.get("acquisition:"+ebook)!;
  const feed = repo.jobs.admit({kind:"book",bookId:id,formats:["ebook"],signal:true});
  expect(feed.primary).toEqual({acquisition:{id:ebook},shared:true});
  expect(repo.operations.get("acquisition:"+ebook)!.wake_seq).toBe(before.wake_seq+1);
  expect(admitBookFormats(forBookAdmission(repo),id).acquisitionIds).toEqual(full.acquisitionIds);
});

test("offline conversion preserves search identity and keeps specific performances separate", () => {
  using f = fixture();
  const {id,cancelled,specific,ebook} = previousBook(f.file,"specific");
  bridge(f.file);
  using worker = openDatabase(f.file);
  const db = worker;
  const next = testStores(worker);
  expect(admitBookFormats(forBookAdmission(next),id,["ebook"]).acquisitionId).toBe("discovery:"+ebook);
  expect(next.jobs.bookReservations(id,["audio"])).toEqual([{acquisition:"discovery:"+specific.id,items:["audio"],specific:true}]);
  const audio = admitBookFormats(forBookAdmission(next),id,["audio"]).acquisitionId;
  expect(audio).not.toBe("discovery:"+specific.id);
  expect(audio).not.toBe("discovery:"+cancelled);
  expect(db.query("SELECT status FROM lifecycle_acquisitions WHERE id=?").values("discovery:" + cancelled)).toEqual([["cancelled"]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("startup refuses a pre-cutover database without changing even its journal mode", () => {
  using f = fixture();
  {
    using source = new Database(f.file);
    source.exec("CREATE TABLE app_state(key TEXT,value_json TEXT,updated_at TEXT); CREATE TABLE movie_requests(id INTEGER)");
    source.run("INSERT INTO app_state VALUES ('sentinel','untouched','test')");
    source.exec("PRAGMA journal_mode=DELETE");
  }
  expect(() => openDatabase(f.file)).toThrow("Missing lifecycle installation");
  using reopened = new Database(f.file,{readonly:true});
  expect(reopened.query("PRAGMA journal_mode").values()).toEqual([["delete"]]);
  expect(reopened.query("SELECT name FROM sqlite_schema WHERE name='lifecycle_installation'").get()).toBeNull();
  expect(reopened.query("SELECT type FROM sqlite_schema WHERE name='movie_requests'").values()).toEqual([["table"]]);
  expect(reopened.query("SELECT * FROM app_state").values()).toContainEqual(["sentinel","untouched","test"]);
});

for (const [name,sql] of [
  ["missing request store", "CREATE TABLE lifecycle_installation(revision INTEGER)"],
  ["inventory without installation marker", "CREATE TABLE lifecycle_requests(id TEXT)"],
  ["unknown revision", "CREATE TABLE lifecycle_requests(id TEXT); CREATE TABLE lifecycle_installation(revision INTEGER); INSERT INTO lifecycle_installation VALUES(999)"],
] as const) test("startup refuses " + name + " without attempting legacy migrations", () => {
  using f = fixture();
  using source = new Database(f.file);
  source.exec(sql);
  const before = schema(source);
  expect(() => openDatabase(f.file)).toThrow(/lifecycle/);
  expect(schema(source)).toEqual(before);
});
