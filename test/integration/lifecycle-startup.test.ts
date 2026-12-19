import { queueBookSelection } from "../../src/media/book-selection";
import { Database } from "bun:sqlite";
import { AttemptStore, InventoryStore } from "@podible/lifecycle/store";
import { journalDigest } from "@podible/lifecycle/registration";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { initializeApplication, openDatabase } from "../../src/db";
import { revision } from "../../src/db/lifecycle/installation";
import { BooksRepo } from "../../src/repo";
import { admitBookFormats } from "../../src/library/service";
import { application, previousBook } from "../fixtures/application";
import { bookRankings } from "../../src/media/book-ranking";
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
  expect(schema(fresh)).toEqual(schema(converted));
  expect(converted.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[revision]]);
  expect(fresh.query("PRAGMA foreign_keys").values()).toEqual([[1]]);
  expect(fresh.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
  expect(fresh.query("PRAGMA foreign_key_check").values()).toEqual([]);
  const repo = new BooksRepo(fresh);
  const job = repo.createJob({ type:"metadata_hydration" });
  expect(() => fresh.run("UPDATE jobs SET acquisition_id='missing' WHERE id=?", [job.id])).toThrow(/FOREIGN KEY/);
  using worker = openDatabase(f.file);
  expect(new BooksRepo(worker).getJob(job.id)).toEqual(job);
  expect(worker.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[revision]]);
});

// Revision 54 constrained each half separately, but did not require a
// version's chosen transfer and release to be a registered pair.
function revision54(db: Database) {
  db.exec(`
    DROP VIEW lifecycle_transfer_files;
    DROP TABLE lifecycle_version_origins;
    CREATE TABLE lifecycle_version_transfers(
      version_id TEXT NOT NULL REFERENCES lifecycle_versions ON DELETE CASCADE,
      acquisition_id TEXT NOT NULL, transfer_id TEXT NOT NULL,
      part INTEGER NOT NULL DEFAULT 0 CHECK(part>=0),
      PRIMARY KEY(version_id,acquisition_id,part),
      FOREIGN KEY(acquisition_id,transfer_id) REFERENCES lifecycle_acquisition_transfers
    ) STRICT;
    CREATE INDEX lifecycle_transfer_versions ON lifecycle_version_transfers(transfer_id,acquisition_id);
    CREATE TABLE lifecycle_version_releases(
      version_id TEXT NOT NULL, acquisition_id TEXT NOT NULL, release_id TEXT NOT NULL,
      part INTEGER NOT NULL DEFAULT 0 CHECK(part>=0),
      PRIMARY KEY(version_id,acquisition_id,part),
      FOREIGN KEY(version_id,acquisition_id,part) REFERENCES lifecycle_version_transfers ON DELETE CASCADE,
      FOREIGN KEY(acquisition_id,release_id) REFERENCES lifecycle_acquisition_releases ON DELETE CASCADE
    ) STRICT;
    CREATE INDEX lifecycle_release_versions ON lifecycle_version_releases(acquisition_id,release_id);
    CREATE VIEW lifecycle_transfer_files AS
      SELECT t.transfer_id,s.file_id FROM lifecycle_version_transfers t
      JOIN lifecycle_file_sources s USING(version_id,acquisition_id,part)
      UNION SELECT transfer_id,file_id FROM lifecycle_seed_files
        WHERE transfer_id IS NOT NULL AND file_id IS NOT NULL;
    UPDATE lifecycle_installation SET revision=54;
    INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES('a','request','open','now');
    INSERT INTO lifecycle_transfers(id,client_id,native_id) VALUES('t1','client','one'),('t2','client','two');
    INSERT INTO lifecycle_releases VALUES('r1','fixture',NULL),('r2','fixture',NULL);
    INSERT INTO lifecycle_acquisition_transfers VALUES('a','t1'),('a','t2');
    INSERT INTO lifecycle_acquisition_releases VALUES('a','r1'),('a','r2');
    INSERT INTO lifecycle_source_pairs VALUES('a','t1','r1'),('a','t2','r2');
    INSERT INTO lifecycle_versions(id,acquisition_id,created_at) VALUES('v','a','now');
    INSERT INTO lifecycle_version_transfers VALUES('v','a','t2',0),('v','a','t1',1);
    INSERT INTO lifecycle_version_releases VALUES('v','a','r1',1),('v','a','r2',0);
    INSERT INTO lifecycle_works VALUES('work','album');
    INSERT INTO lifecycle_items VALUES('item','work','track','default');
    INSERT INTO lifecycle_version_items VALUES('v','item');
    INSERT INTO lifecycle_files VALUES('first','first.flac',10),('second','second.flac',20);
    INSERT INTO lifecycle_version_files VALUES('v','item','first',0),('v','item','second',1);
    INSERT INTO lifecycle_file_sources VALUES('v','item','first','a',0),('v','item','second','a',1);
  `);
  expect(db.query("PRAGMA foreign_key_check").values()).toEqual([]);
}

test("revision 54 joins origins by part and preserves transfer file ownership across restart", () => {
  using f = fixture();
  const files = [["t2","first"],["t1","second"]];
  {
    using db = openDatabase(f.file);
    revision54(db);
    expect(db.query("SELECT * FROM lifecycle_transfer_files ORDER BY file_id").values()).toEqual(files);
  }
  using fresh = openDatabase(":memory:");
  for (let boot = 0; boot < 2; boot++) {
    using db = openDatabase(f.file);
    expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[revision]]);
    expect(schema(db)).toEqual(schema(fresh));
    expect(db.query("SELECT * FROM lifecycle_version_origins ORDER BY part").values())
      .toEqual([["v","a","t2","r2",0],["v","a","t1","r1",1]]);
    expect(db.query("SELECT * FROM lifecycle_transfer_files ORDER BY file_id").values()).toEqual(files);
    expect(() => db.run("UPDATE lifecycle_version_origins SET release_id='r1' WHERE part=0")).toThrow(/FOREIGN KEY/);
    expect(() => db.run("DELETE FROM lifecycle_source_pairs WHERE transfer_id='t1'")).toThrow(/FOREIGN KEY/);
    expect(db.query("PRAGMA foreign_key_check").values()).toEqual([]);
  }
});

function legacyOrigins(db: Database) {
  return {
    objects:schema(db),
    transfers:db.query("SELECT * FROM lifecycle_version_transfers ORDER BY part").values(),
    releases:db.query("SELECT * FROM lifecycle_version_releases ORDER BY part").values(),
    pairs:db.query("SELECT * FROM lifecycle_source_pairs ORDER BY transfer_id").values(),
    files:db.query("SELECT * FROM lifecycle_transfer_files ORDER BY file_id").values(),
    violations:db.query("PRAGMA foreign_key_check").values(),
  };
}

test.each([
  ["missing release","DELETE FROM lifecycle_version_releases WHERE part=1",/NOT NULL/],
  ["missing pair","DELETE FROM lifecycle_source_pairs WHERE transfer_id='t1'",/FOREIGN KEY/],
  ["mismatched pair","UPDATE lifecycle_version_releases SET release_id='r2' WHERE part=1",/FOREIGN KEY/],
  ["orphan release","INSERT INTO lifecycle_version_releases VALUES('v','a','r1',2)",/NOT NULL/],
] as const)("revision 54 rolls back origin conversion on %s", (scenario,damage,failure) => {
  using f = fixture();
  let before:ReturnType<typeof legacyOrigins>;
  {
    using db = openDatabase(f.file);
    revision54(db);
    if (scenario === "orphan release") {
      expect(() => db.run(damage)).toThrow(/FOREIGN KEY/);
      db.exec("PRAGMA foreign_keys=OFF");
      try { expect(db.run(damage).changes).toBe(1); }
      finally { db.exec("PRAGMA foreign_keys=ON"); }
      expect(db.query("PRAGMA foreign_keys").values()).toEqual([[1]]);
    } else expect(db.run(damage).changes).toBe(1);
    before = legacyOrigins(db);
    expect(before.violations).toHaveLength(scenario === "orphan release" ? 1 : 0);
  }
  expect(() => openDatabase(f.file)).toThrow(failure);
  using original = new Database(f.file,{readonly:true});
  expect(original.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[54]]);
  expect(legacyOrigins(original)).toEqual(before);
});

test.each(["fresh","51"])("opaque transfer registrations survive restart: %s", prior => {
  using f = fixture();
  const id = "part:opaque", client = "fixture", native = "a".repeat(40);
  {
    using db = openDatabase(f.file);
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

test.each(["inline","delegate","pending"])("upgrade preserves ordered slots or refuses unsupported work: %s", scenario => {
  using f = fixture();
  {
    using db = openDatabase(f.file);
    const repo = new BooksRepo(db);
    const writer = repo.createJob({type:"metadata_hydration"}).id;
    db.exec(`UPDATE lifecycle_installation SET revision=50;
      CREATE TABLE lifecycle_choice_recovery(id INTEGER PRIMARY KEY);
      ALTER TABLE lifecycle_choice_parts ADD COLUMN role TEXT;`);
    db.run("INSERT INTO lifecycle_choices(id,owner_job_id,parts) VALUES('group',?,2)",[writer]);
    db.run(`INSERT INTO lifecycle_choice_parts VALUES
      ('group',0,'first',?,'release','transfer',?),('group',1,'second',NULL,NULL,NULL,NULL)`,
      [writer,scenario === "delegate" ? "delegate" : "inline"]);
    if (scenario === "pending") db.exec("INSERT INTO lifecycle_choice_recovery VALUES(1)");
  }
  if (scenario !== "inline") {
    expect(() => openDatabase(f.file)).toThrow("Cannot upgrade delegated multipart work");
    using original = new Database(f.file);
    expect(original.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[50]]);
    expect(original.query("SELECT role FROM lifecycle_choice_parts WHERE position=0").values())
      .toEqual([[scenario === "delegate" ? "delegate" : "inline"]]);
    expect(original.query("SELECT count(*) FROM lifecycle_choice_recovery").values()).toEqual([[scenario === "pending" ? 1 : 0]]);
    return;
  }
  using upgraded = openDatabase(f.file);
  expect(upgraded.query("SELECT offer,transfer_id FROM lifecycle_choice_parts ORDER BY position").all())
    .toEqual([{offer:"first",transfer_id:"transfer"},{offer:"second",transfer_id:null}]);
  expect(upgraded.query("SELECT name FROM sqlite_schema WHERE name='lifecycle_choice_recovery'").all()).toEqual([]);
  expect(upgraded.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test.each([{adding:{attempt:0}}, {transfer:{metadata:{}}}])("old movie effects cannot be forgotten at upgrade: %j", decision => {
  using f = fixture();
  {
    using db = openDatabase(f.file);
    db.exec("UPDATE lifecycle_installation SET revision=43");
    db.run(`INSERT INTO lifecycle_acquisitions(id,reason,status,created_at,decision_json)
      VALUES('movie:1','initial','open','now',?)`,[JSON.stringify(decision)]);
  }
  expect(() => openDatabase(f.file)).toThrow("Finish pending movie registrations");
  using original = new Database(f.file);
  expect(original.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[43]]);
  expect(original.query("SELECT decision_json FROM lifecycle_acquisitions").values()).toEqual([[JSON.stringify(decision)]]);
});

test.each([44,45])("revision %i already moved the movie transfer checkpoint into the operation", prior => {
  using f = fixture();
  const decision = JSON.stringify({transfer:{downloadId:7}});
  {
    using db = openDatabase(f.file);
    db.run("UPDATE lifecycle_installation SET revision=?",[prior]);
    db.run(`INSERT INTO lifecycle_acquisitions(id,reason,status,created_at,decision_json)
      VALUES('movie:1','initial','open','now',?)`,[decision]);
  }
  using upgraded = openDatabase(f.file);
  expect(upgraded.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[revision]]);
  expect(upgraded.query("SELECT decision_json FROM lifecycle_acquisitions").values()).toEqual([[decision]]);
});

test("upgrade does not strand a performance request saved outside acquisitions", () => {
  using f = fixture();
  {
    using db = openDatabase(f.file);
    db.exec("UPDATE lifecycle_installation SET revision=47");
    new BooksRepo(db).setJsonState("book-audio-edition-request:1", { bookId: 1 });
  }
  expect(() => openDatabase(f.file)).toThrow("Legacy performance requests");
  using original = new Database(f.file);
  expect(original.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[47]]);
  expect(original.query("SELECT key FROM app_state WHERE key GLOB 'book-audio-edition*'").values()).toEqual([["book-audio-edition-request:1"]]);
});

test("upgrade preserves an interrupted removal and refuses a contradictory binding", () => {
  using f = fixture();
  const operationId = crypto.randomUUID(), id = crypto.randomUUID(), at = new Date().toISOString();
  const clientId = "fixture", infoHash = "a".repeat(40), bindingKey = "b".repeat(64);
  const prefix = "torrent-retirement:";
  const binding = prefix+"binding:v1:"+bindingKey;
  {
    using db = openDatabase(f.file);
    db.exec("DROP TABLE lifecycle_admissions; DROP TABLE lifecycle_removals; UPDATE lifecycle_installation SET revision=42");
    const save = (key:string,value:unknown) => db.run("INSERT INTO app_state VALUES(?,?,?)",[key,JSON.stringify(value),at]);
    save(prefix+"intent:v1:"+operationId,{operationId,clientId,infoHash,bindingKey,fenceId:id,
      fenceGeneration:1,phase:"uncertain",createdAt:at,updatedAt:at});
    save(prefix+"admission:v1:"+journalDigest([clientId,infoHash]),{users:[],generation:1,useRevision:2,retired:false,
      claim:{operationId,id,generation:1,bindingDigest:"b",configurationDigest:"c",consumerRevision:"1"}});
    save(binding,crypto.randomUUID());
  }
  expect(() => openDatabase(f.file)).toThrow("Conflicting retirement owner");
  {
    using db = new Database(f.file);
    expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[42]]);
    expect(db.query("SELECT count(*) FROM app_state WHERE key GLOB 'torrent-retirement:*'").values()).toEqual([[3]]);
    db.run("UPDATE app_state SET value_json=? WHERE key=?",[JSON.stringify(operationId),binding]);
  }
  using upgraded = openDatabase(f.file);
  const journal = new BooksRepo(upgraded).registrations;
  expect(journal.pending()).toMatchObject([{ref:{clientId,infoHash},claim:{operationId,id}}]);
  expect(journal.bindingOperation(bindingKey)).toBe(operationId);
  expect(() => journal.assertWritable({clientId,infoHash})).toThrow("retiring");
  expect(upgraded.query("SELECT key FROM app_state WHERE key GLOB 'torrent-retirement:*'").all()).toEqual([]);
});

test("test ownership survives upgrade, rejecting a conflicting key without losing any markers", () => {
  using f = fixture();
  const receipt: import("../../src/media/test-requests").TestRequest = {
    kind:"movie",itemId:3,userId:5,requestId:9,afterTorrent:10,createdAt:new Date().toISOString(),
    phase:"withdrawn",registrations:[{id:13,clientId:"fixture",hash:"c".repeat(40)}]};
  {
    using db = openDatabase(f.file);
    db.exec("DROP TABLE lifecycle_test_demands; UPDATE lifecycle_installation SET revision=41");
    for (const key of [3,4]) db.run("INSERT INTO app_state VALUES(?,?,?)",
      ["test-request:v1:movie:"+key,JSON.stringify(receipt),receipt.createdAt]);
  }
  expect(() => openDatabase(f.file)).toThrow("Test request identity changed");
  {
    using db = new Database(f.file);
    expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[41]]);
    expect(db.query("SELECT count(*) FROM app_state WHERE key GLOB 'test-request:v1:*'").values()).toEqual([[2]]);
    db.run("DELETE FROM app_state WHERE key='test-request:v1:movie:4'");
  }
  using upgraded = openDatabase(f.file);
  expect(new BooksRepo(upgraded).testRequests.pending()).toEqual([receipt]);
  expect(upgraded.query("SELECT key FROM app_state WHERE key GLOB 'test-request:v1:*'").all()).toEqual([]);
});

test.each([5, 20, 30, 31, 32, 33, 34, revision + 1])("rejects revision %i before changing journal mode", value => {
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
  const repo = new BooksRepo(db);
  const reader = (username: string) => repo.identity.upsertUser({ provider:"local",providerUserId:username,username });
  const book = repo.catalog.createBook({ title:"Atlas",author:"Writer",addedByUserId:reader("first").id });
  return { repo, id:book.id, second:reader("second").id };
}

test("another reader joins the active format after restart and only searches for missing formats", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id,second } = readers(db);
  const audio = admitBookFormats(repo,id,["audio"]).jobId;
  using worker = openDatabase(f.file);
  const next = new BooksRepo(worker);
  next.catalog.recordRequest(id,second);
  const ebook = admitBookFormats(next,id).jobId;
  expect(JSON.parse(next.getJob(ebook)!.payload_json!).media).toEqual(["ebook"]);
  expect(admitBookFormats(repo,id,["audio"]).jobId).toBe(audio);
  expect(admitBookFormats(repo,id,["ebook"]).jobId).toBe(ebook);
  expect(repo.listJobsByType("acquire")).toHaveLength(2);
  next.markJobCancelled(audio);
  expect(repo.bookReservations(id,["audio"])).toEqual([]);
  repo.retryJob(audio);
  expect(admitBookFormats(next,id,["audio"]).jobId).toBe(audio);
  next.markJobCancelled(audio);
  const replacement = admitBookFormats(repo,id,["audio"]).jobId;
  expect(replacement).not.toBe(audio);
  expect(() => next.retryJob(audio)).toThrow(/already owns/);
  expect(repo.getJob(audio)?.status).toBe("cancelled");
  expect(repo.catalog.deleteBook(id)).toBe(true);
  expect(worker.query("SELECT id FROM lifecycle_acquisitions").all()).toEqual([]);
  expect(worker.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test.each(["cooldown","retry"])("another reader joins without bypassing an existing %s", reason => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id,second } = readers(db);
  const job = admitBookFormats(repo,id,["audio"]).jobId;
  const run = repo.getJobExecution(job)!.run_id;
  const claim = repo.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000})!;
  const deadline = Date.now() + 60_000;
  repo.operations.advance(claim,() => reason === "cooldown"
    ? {to:"waiting",stage:"wait-provider",deadline}
    : {to:"retry",reason:"temporary",limit:2,at:deadline});
  const before = repo.operations.get(run);
  repo.catalog.recordRequest(id,second);
  expect(admitBookFormats(repo,id,["audio"]).jobId).toBe(job);
  expect(repo.operations.get(run)).toEqual(before);
});

test("ending a discovery and handing its item to a transfer are fenced by the same transaction", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const search = admitBookFormats(repo,id,["ebook"]).jobId;
  const job = repo.getJob(search)!;
  repo.assertBookReservation(job);
  expect(() => repo.assertBookReservation({ ...job,payload_json:JSON.stringify({ bookId:id,media:["audio"] }) }))
    .toThrow(/reservation/);
  const run = repo.getJobExecution(search)!.run_id;
  const claim = () => repo.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000})!;
  const first = claim();
  repo.operations.advance(first,() => ({ to:"retry",reason:"fixture",limit:1,at:Date.now() }));
  expect(repo.bookReservations(id,["ebook"])).toEqual([]);
  repo.retryJob(search);
  const retry = claim();
  db.exec(`CREATE TRIGGER interrupt BEFORE UPDATE OF status ON lifecycle_acquisitions
    WHEN NEW.status='finished' BEGIN SELECT RAISE(ABORT,'interrupted handoff'); END`);
  const handoff = () => repo.transaction(() => {
    const transfer = queueBookSelection(repo,{bookId:id,mediaType:"ebook",parts:[
      {mediaType:"ebook",title:"Atlas",provider:"fixture",infoHash:"a".repeat(40),url:"https://fixture.invalid/atlas"},
    ]});
    repo.operations.advance(retry,() => ({to:"done"}));
    return transfer.jobId;
  });
  expect(handoff).toThrow(/interrupted handoff/);
  expect(repo.listJobsByType("acquire").map(job => job.id)).toEqual([search]);
  expect(repo.operations.get(run)?.status).toBe("running");
  expect(admitBookFormats(repo,id,["ebook"]).jobId).toBe(search);
  db.exec("DROP TRIGGER interrupt");
  const transfer = handoff();
  expect(repo.bookReservations(id,["ebook"]).map(row => row.job)).toEqual([transfer]);
  expect(admitBookFormats(repo,id,["ebook"]).jobId).toBe(transfer);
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
  expect(() => openDatabase(f.file)).toThrow(/Unsafe book checkpoint/);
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
  using worker = openDatabase(f.file);
  const next = new BooksRepo(worker);
  const operation = next.operations.get(run)!;
  expect(operation.stage).toBe("register");
  expect(JSON.parse(operation.state_json!)).toEqual({v:1,book:id,selection});
  expect(next.bookReservations(id,["ebook"])).toEqual([{job:search,items:["ebook"],specific:false}]);
  expect(admitBookFormats(next,id,["ebook"]).jobId).toBe(search);
  expect(next.getJobExecution(search)!.run_id).toBe(run);
  expect(admitBookFormats(next,id,["audio"]).jobId).toBe(audio);
  expect(next.listJobsByType("acquire")).toHaveLength(2);
});

test("a checkpointed format is not reserved by its waiting sibling across restart and retry", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const state = {v:1,book:id};
  const search = repo.createJob({type:"acquire",bookId:id,payload:{bookId:id,media:["audio","ebook"]}}).id;
  const run = repo.getJobExecution(search)!.run_id;
  const initial = repo.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000})!;
  repo.operations.checkpoint(initial,{...state,audio:"queued",waiting:["ebook"]},"select");
  // Reproduce the already released reservation in a pre-split database.
  repo.transaction(() => new AttemptStore(db).handoff("discovery:"+search,["audio:"+id]));
  repo.operations.advance(initial,() => ({to:"retry",reason:"fixture",limit:3,at:Date.now()}));
  db.exec("UPDATE lifecycle_installation SET revision=52");
  using worker = openDatabase(f.file);
  const next = new BooksRepo(worker);
  const claim = next.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000})!;
  expect(JSON.parse(claim.state_json!)).toEqual(state);
  expect(next.bookReservations(id,["audio"])).toEqual([]);
  expect(admitBookFormats(next,id,["ebook"]).jobId).toBe(search);
  const replacement = admitBookFormats(next,id,["audio"]).jobId;
  expect(replacement).not.toBe(search);
  next.operations.advance(claim,() => ({to:"retry",reason:"fixture",limit:1,at:Date.now()}));
  next.retryJob(search);
  expect(admitBookFormats(next,id,["ebook"]).jobId).toBe(search);
  const retry = next.operations.claim("acquire",{id:run,concurrency:1,leaseMs:10000})!;
  next.assertBookReservation(next.getJob(search)!);
  next.operations.checkpoint(retry,{...state,completed:true},"select");
  expect(admitBookFormats(next,id,["ebook"]).jobId).toBe(search);
  next.markJobCancelled(search);
  expect(next.bookReservations(id,["ebook"])).toEqual([]);
  expect(() => next.retryJob(search)).toThrow(/already owns/);
  expect(next.getJob(search)?.status).toBe("cancelled");
});

test.each(["queued","ambiguous","wrong sibling"] as const)("upgrade checks both book reservations: %s", scenario => {
  using f = fixture();
  using db = openDatabase(f.file);
  const {repo,id} = readers(db);
  const job = repo.createJob({type:"acquire",bookId:id,payload:{bookId:id,media:["ebook","audio"]}});
  const run = repo.getJobExecution(job.id)!.run_id!;
  const state = {v:1,book:id,...(scenario === "ambiguous" ? {waiting:["audio","ebook"]} :
    scenario === "queued" ? {audio:"queued",ebook:"queued"} : {ebook:"queued"})};
  db.run("UPDATE operations SET stage='select',state_json=? WHERE id=?",[JSON.stringify(state),run]);
  if (scenario === "wrong sibling")
    repo.transaction(() => new AttemptStore(db).handoff("discovery:"+job.id,["audio:"+id]));
  db.exec("UPDATE lifecycle_installation SET revision=52");
  if (scenario !== "queued") {
    expect(() => openDatabase(f.file)).toThrow(/Unsafe book checkpoint/);
    expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[52]]);
    expect(JSON.parse(repo.operations.get(run)!.state_json!)).toEqual(state);
    return;
  }
  using worker = openDatabase(f.file);
  const next = new BooksRepo(worker);
  expect(JSON.parse(next.operations.get(run)!.state_json!)).toEqual({v:1,book:id,completed:true});
  expect(worker.query("SELECT item_id,reserved FROM lifecycle_acquisition_items WHERE acquisition_id=? ORDER BY item_id")
    .values("discovery:"+job.id)).toEqual([["audio:"+id,0],["ebook:"+id,0]]);
});

test.each(["select","settle-add","observe-transfer","wrong ranking","wrong add"])("upgrade preserves pinned book evidence: %s", stage => {
  using f = fixture();
  using db = openDatabase(f.file);
  const {repo,id} = readers(db);
  const job = repo.createJob({type:"acquire",bookId:id,payload:{bookId:id,media:["audio"]}});
  const run = repo.getJobExecution(job.id)!.run_id!;
  const {plan,adding:pin} = pinnedBook(job.id,"audio");
  const {key,baseline,cache:{infoHash}} = pin;
  const rankingId = repo.transaction(() => bookRankings.save(repo.rankings,plan));
  const approved = {position:0,assessment:null};
  const observing = stage === "observe-transfer";
  const adding = observing ? undefined : {...pin,key:stage === "wrong add" ? "other" : key};
  const attached = observing ? {key,position:0,parts:[{v:2,release:1,hash:infoHash,binding:null,part:0,registration:1}]} : undefined;
  const selection = {rankingId,approved,adding};
  const wrap = (state:unknown) => observing ? {v:2,members:[{id:"transfer",clientId:"fixture",nativeId:infoHash,
    source:"torrent:"+infoHash}],attachment:state} : state;
  const legacy = wrap({v:1,book:id,attached,audio:{...selection,approved:{...approved,
    remainingChoices:stage === "wrong ranking" ? baseline : rankingId}}});
  db.run("UPDATE operations SET stage=?,state_json=? WHERE id=?",
    [stage.startsWith("wrong") ? "select" : stage,JSON.stringify(legacy),run]);
  db.exec("UPDATE lifecycle_installation SET revision=52");
  if (stage.startsWith("wrong")) {
    expect(() => openDatabase(f.file)).toThrow(/Unsafe book checkpoint/);
    expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[52]]);
    return;
  }
  using worker = openDatabase(f.file);
  const operation = new BooksRepo(worker).operations.get(run)!;
  expect(operation.stage).toBe(stage === "select" ? "register" : stage);
  expect(JSON.parse(operation.state_json!)).toEqual(JSON.parse(JSON.stringify(wrap({v:1,book:id,attached,selection}))));
});

test("upgrade distinguishes retained registrations from rejected releases", () => {
  using db = openDatabase(":memory:");
  const {repo,id} = readers(db);
  const release = (digit:string, message:string) => {
    const row = repo.bookReleases.create({bookId:id,mediaType:"audio",title:"Atlas",provider:"fixture",
      infoHash:digit.repeat(40),url:"fixture"});
    repo.bookReleases.setStatus(row.id,"failed",message);
    return row.id;
  };
  const held = release("a","Registration retained without a download");
  const rejected = release("b","Wrong edition");
  db.exec(`DROP TRIGGER require_contribution_source;
    DROP INDEX lifecycle_source_writers;
    ALTER TABLE lifecycle_contributions DROP COLUMN release_id;
    DROP TABLE lifecycle_release_sources;
    UPDATE lifecycle_installation SET revision=45`);
  initializeApplication(db);
  expect(repo.bookReleases.get(held)).toMatchObject({status:"cancelled",error:null});
  expect(repo.bookReleases.get(rejected)).toMatchObject({status:"failed",error:"Wrong edition"});
  expect(db.query("SELECT status FROM lifecycle_acquisitions WHERE id=?").get("book:" + held))
    .toEqual({status:"cancelled"});
});

test("manual selection retries reserve the format and exclude a competing search retry", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const search = admitBookFormats(repo,id,["audio"]).jobId;
  repo.markJobCancelled(search);
  const {jobId:selection} = queueBookSelection(repo,{bookId:id,mediaType:"audio",parts:[
    {mediaType:"audio",title:"Atlas",provider:"fixture",infoHash:"a".repeat(40),url:"https://fixture.invalid/atlas"},
  ]});
  repo.markJobCancelled(selection);
  repo.retryJob(selection);
  expect(admitBookFormats(repo,id,["audio"]).jobId).toBe(selection);
  expect(() => repo.retryJob(search)).toThrow(/already owns/);
  expect(repo.getJob(search)?.status).toBe("cancelled");
  repo.markJobCancelled(selection);
  repo.retryJob(search);
  expect(() => repo.retryJob(selection)).toThrow(/already owns/);
  expect(repo.getJob(selection)?.status).toBe("cancelled");
});

test("neither a limited feed batch nor operator exclusions replace a full search", () => {
  using f = fixture();
  using db = openDatabase(f.file);
  const { repo,id } = readers(db);
  const feed = repo.createJob({type:"acquire",bookId:id,payload:{bookId:id,media:["audio"],feedCandidateIds:[11]}});
  const directed = admitBookFormats(repo,id,["ebook"],{rejectedGuids:["excluded"]}).jobId;
  const full = admitBookFormats(repo,id).jobId;
  expect(full).not.toBe(feed.id);
  expect(full).not.toBe(directed);
  const ebook = admitBookFormats(repo,id,["ebook"]).jobId;
  expect(ebook).not.toBe(directed);
  expect(ebook).not.toBe(full);
  expect(JSON.parse(repo.getJob(full)!.payload_json!).media).toEqual(["audio"]);
  expect(JSON.parse(repo.getJob(ebook)!.payload_json!).media).toEqual(["ebook"]);
  expect(admitBookFormats(repo,id).jobId).toBe(full);
});

test("offline conversion preserves search identity and keeps specific performances separate", () => {
  using f = fixture();
  const {id,cancelled,specific,ebook} = previousBook(f.file,"specific");
  using worker = openDatabase(f.file);
  const db = worker;
  const next = new BooksRepo(worker);
  expect(admitBookFormats(next,id,["ebook"]).jobId).toBe(ebook);
  expect(next.bookReservations(id,["audio"])).toEqual([{job:specific.id,items:["audio"],specific:true}]);
  const audio = admitBookFormats(next,id,["audio"]).jobId;
  expect(audio).not.toBe(specific.id);
  expect(audio).not.toBe(cancelled);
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
