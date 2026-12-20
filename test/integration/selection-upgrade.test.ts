import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { execFileSync } from "node:child_process";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SelectionStore, selectionsSchema } from "@podible/lifecycle/selections";
import { openDatabase } from "../../src/db";
import { requireCurrentInstallation } from "../../src/db/lifecycle/installation";
import { withPreviousWorker } from "../fixtures/application";

const scope = {media:"movie",targetId:16};
const selected = {key:"first",provider:"indexer",infoHash:null};
const alternatives = ["mirror-b","mirror-a"].map(key=>({...selected,key}));
const review = {reason:"ordered"};

function previousSelections(db:Database) {
  db.exec("DROP TABLE lifecycle_selected_copies; DROP TABLE lifecycle_selections; UPDATE lifecycle_installation SET revision=55;");
  db.exec(selectionsSchema.replace("acquisition_id TEXT NOT NULL CHECK(length(acquisition_id)>0)",
    "acquisition_id INTEGER NOT NULL CHECK(acquisition_id > 0)").replaceAll("_id TEXT GENERATED","_id INTEGER GENERATED"));
  return new SelectionStore(db).remember(scope,47,selected,alternatives,review);
}

test("55 selection upgrade retains copy IDs, row ordering and opaque review bytes",()=>{
  using db = openDatabase(":memory:");
  const group = previousSelections(db);
  const read = ()=>db.query("SELECT sequence,copy_json,id FROM lifecycle_selected_copies ORDER BY sequence").values();
  const before = read();
  requireCurrentInstallation(db);
  expect(read()).toEqual(before);
  expect(new SelectionStore(db).get(scope.media,47,selected.key)).toEqual(group);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[56]]);
});

test("55 conflicting typed selection identities abort the entire upgrade",()=>{
  using db = openDatabase(":memory:");
  previousSelections(db);
  db.run("UPDATE lifecycle_selected_copies SET copy_json=json_set(copy_json,'$.acquisitionId','47')");
  expect(()=>requireCurrentInstallation(db)).toThrow("Invalid selection identity");
  expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[55]]);
  expect(db.query("SELECT count(*) FROM lifecycle_selected_copies").values()).toEqual([[2]]);
});

test("38 selections migrate directly with their original identities and source order",()=>{
  const root = mkdtempSync(join(tmpdir(),"reuse-upgrade-")), file = join(root,"old.sqlite");
  try {
    withPreviousWorker(cwd=>execFileSync(process.execPath,["-e",
      'import {openDatabase} from "./src/db"; openDatabase(process.env.FILE).close()'],{cwd,env:{...process.env,FILE:file}}));
    using current = openDatabase(":memory:");
    const store = new SelectionStore(current);
    const group = store.remember(scope,47,selected,alternatives,review);
    const book = {media:"audio",targetId:19};
    const hash = (key:string)=>new Bun.CryptoHasher("sha256").update(key).digest("hex");
    const keys = ["first","second","third"].sort((a,b)=>hash(b).localeCompare(hash(a)));
    const selections = keys.map(key=>store.remember(book,51,{...selected,key},alternatives,{key}));
    const later = store.remember(book,52,selections[0]!.selected,[{...selected,key:"another"}],review);
    const source = [selections[0]!.copies[0]!,later.copies[0]!,selections[0]!.copies[1]!];
    {
      using db = new Database(file);
      expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[38]]);
      const put = (key:string,value:unknown)=>db.run("INSERT INTO app_state VALUES(?,?,?)",
        [key,JSON.stringify(value),new Date().toISOString()]);
      put("release-selection:movie:47:"+hash(selected.key),group);
      for (const copy of group.copies) put("cross-seed:selected-copy:"+copy.id,copy);
      put("release-selection:source:movie:16:"+hash(selected.key),group.copies.map(copy=>copy.id));
      put("book-release-selection:51",keys);
      put("book-release-selection:52",[later.selected.key]);
      for (const entry of [...selections].reverse().concat(later)) {
        const digest = hash(entry.selected.key);
        put("release-selection:audio:"+entry.copies[0]!.acquisitionId+":"+digest,entry);
        for (const copy of [...entry.copies].reverse()) put("cross-seed:selected-copy:"+copy.id,copy);
        if (entry!==later) put("release-selection:source:audio:19:"+digest,
          (entry===selections[0]?source:entry.copies).map(copy=>copy.id));
      }
    }
    using upgraded = openDatabase(file);
    const migrated = new SelectionStore(upgraded);
    expect(migrated.get(scope.media,47,selected.key)).toEqual(group);
    expect(migrated.keys("audio",51)).toEqual(keys);
    expect(migrated.keys("audio",52)).toEqual([later.selected.key]);
    for (const entry of selections) expect(migrated.get("audio",51,entry.selected.key)).toEqual(entry);
    expect(upgraded.query("SELECT copy_json FROM lifecycle_selected_copies WHERE media='audio' AND selected_key=? ORDER BY sequence")
      .values(keys[0]!)).toEqual(source.map(copy=>[JSON.stringify(copy)]));
    expect(upgraded.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[56]]);
    expect(upgraded.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally { rmSync(root,{recursive:true,force:true}); }
});
