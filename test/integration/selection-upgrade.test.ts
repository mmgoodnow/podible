import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { SelectionStore } from "@podible/lifecycle/selections";
import { openDatabase } from "../../src/db";
import { revision } from "../../src/db/lifecycle/installation";
import { historicalDatabase, bridge, previousInstallation } from "../fixtures/application";

const scope = {media:"movie",targetId:16};
const selected = {key:"first",provider:"indexer",infoHash:null};
const alternatives = ["mirror-b","mirror-a"].map(key=>({...selected,key}));
const review = {reason:"ordered"};

test("38 selections migrate via 56 with their original identities and source order",()=>{
  const root = mkdtempSync(join(tmpdir(),"reuse-upgrade-")), file = join(root,"old.sqlite");
  try {
    historicalDatabase(file);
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
    bridge(file);
    // The archived migration ends at 56. Current workers require a prepared installation.
    expect(() => openDatabase(file)).toThrow("Unsupported lifecycle installation");
    using upgraded = new Database(file, { readonly: true });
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

test("the worker upgrade from revision 61 preserves saved alternatives and their source order", () => {
  const root = mkdtempSync(join(tmpdir(), "selection-upgrade-"));
  const file = join(root, "previous.sqlite");
  try {
    previousInstallation(file);
    const saved = (() => {
      using prior = new Database(file);
      expect(prior.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[61]]);
      prior.exec("PRAGMA foreign_keys = ON");
      const store = new SelectionStore(prior);
      const first = store.remember(scope, 47, selected, alternatives, review);
      const later = store.remember(scope, 48, selected, [{ ...selected, key: "another" }]);
      return { first, later };
    })();
    using upgraded = openDatabase(file);
    expect(upgraded.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[revision]]);
    const store = new SelectionStore(upgraded);
    expect(store.get(scope.media, 47, selected.key)).toEqual(saved.first);
    expect(store.get(scope.media, 48, selected.key)).toEqual(saved.later);
    expect(store.forSource(scope, 49, selected.key)).toEqual([...saved.first.copies, ...saved.later.copies]);
    expect(store.forSource(scope, 48, selected.key)).toEqual([...saved.later.copies, ...saved.first.copies]);
    expect(upgraded.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } finally { rmSync(root, { recursive: true, force: true }); }
});
