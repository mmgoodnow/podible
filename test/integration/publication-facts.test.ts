import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { join } from "node:path";
import { LifecycleStore } from "@podible/lifecycle/store";
import { openDatabase } from "../../src/db";
import { observedTransfer, playbackRecord } from "../../src/db/lifecycle/playback-record";
import { revision } from "../../src/db/lifecycle/installation";
import { readActive, previousExtents } from "../../src/runtime/persistence/engine-request";
import { exercise } from "../architecture/lifecycle-book-upgrade";
import { part } from "../architecture/lifecycle-library";

// The only schema delta from 62 is these projections. Export the real
// worker's normalized records, journal and physical files exactly as written.
function prior(db: Database, path:string) {
  db.run("VACUUM INTO ?",[path]);
  const old = new Database(path);
  old.exec(`DROP TABLE lifecycle_playback_records;
    DROP TABLE lifecycle_source_observations;
    DROP TABLE lifecycle_publish_grants;
    UPDATE lifecycle_installation SET revision=62`);
  return old;
}

test("current publication facts survive conversion and append without completed decision payloads", () =>
  exercise("playback-current", async ({ app, item, id, original, active, sources, listen }, {db,root}) => {
    const key={active:original.version,publisher:original.owner,item};
    const first=playbackRecord(db,key);
    expect(first.inspections).toHaveLength(1);
    const path=join(root,"previous.sqlite");
    prior(db,path).close();
    {
      using converted=openDatabase(path);
      expect(converted.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[revision]]);
      expect(playbackRecord(converted,key)).toEqual(first);
      expect(converted.query("PRAGMA foreign_key_check").values()).toEqual([]);
    }
    const history=db.query<{id:number;decision:string},[string]>(
      "SELECT id,decision FROM lifecycle_engine_events WHERE acquisition_id=?").all(original.owner);
    using reopened = openDatabase(path);
    for (const connection of [db,reopened]) {
      const extents=previousExtents(connection,null,[item]);
      expect(extents.length).toBeGreaterThan(0);
      expect(connection.run("UPDATE lifecycle_engine_events SET decision='{}' WHERE acquisition_id=?",[original.owner]).changes)
        .toBeGreaterThan(0);
      expect(readActive(connection,item)).toEqual(first.version);
      expect(previousExtents(connection,null,[item])).toEqual(extents);
      expect(new LifecycleStore(connection).reuseFiles([item]).get(item)).toEqual(sources());
      const transfer=first.inspections[0]!.inspection.transfer!;
      expect(observedTransfer(connection,original.owner,transfer)?.id).toBe(transfer);
      for (const damage of ["ref=ref||'-other'","value=json_set(value,'$.item','other')","sequence=sequence+1"]) {
        expect(()=>connection.transaction(()=>{
          expect(connection.run("UPDATE lifecycle_source_observations SET "+damage+" WHERE kind='extent' AND acquisition_id=?",
            [original.owner]).changes).toBeGreaterThan(0);
          previousExtents(connection,null,[item]);
        })()).toThrow("Changed source observation");
      }
    }
    await app.present([part(2),part(1)]);
    await app.rpc("library.acquire",{bookId:id,media:["audio"]});
    await app.run();
    const latest=active()[0]!;
    expect(latest.version).toBe(original.version);
    expect(latest.owner).not.toBe(original.owner);
    const current=playbackRecord(db,{...key,publisher:latest.owner});
    expect(current.inspections).toHaveLength(2);
    expect(current.inspections[0]).toEqual(first.inspections[0]);
    expect(()=>playbackRecord(db,key)).toThrow("Unproven current version");
    expect(sources()).toHaveLength(2);
    expect(await listen()).toEqual([1,2]);
    // The fixture independently replays the journal when it exits. Restore
    // it only after playback, acquisition and multi-writer provenance passed.
    for (const row of history) db.run("UPDATE lifecycle_engine_events SET decision=? WHERE id=?",[row.decision,row.id]);
    const appended=join(root,"appended.sqlite");
    prior(db,appended).close();
    using upgraded=openDatabase(appended);
    expect(playbackRecord(upgraded,{...key,publisher:latest.owner})).toEqual(current);
    expect(upgraded.query("PRAGMA foreign_key_check").values()).toEqual([]);
  },{original:[part(1)]}),60_000);

test("missing or conflicting evidence cannot become a verified publication on upgrade or restart", () =>
  exercise("playback-missing", async ({item,original}, {db,root}) => {
    const path=join(root,"ambiguous.sqlite");
    {
      using old=prior(db,path);
      expect(old.run(`UPDATE lifecycle_engine_events SET decision=json_insert(decision,'$.changes[#]',json((
        SELECT c.value FROM json_each(decision,'$.changes') c WHERE c.value->>'$.kind'='activate' LIMIT 1)))
        WHERE acquisition_id=? AND EXISTS (SELECT 1 FROM json_each(decision,'$.changes') c
          WHERE c.value->>'$.kind'='activate')`,[original.owner]).changes).toBe(1);
    }
    using upgraded=openDatabase(path);
    expect(readActive(upgraded,item)).toBe("unverified");
    expect(upgraded.query("SELECT count(*) FROM lifecycle_playback_records WHERE item_id=?").values(item)).toEqual([[0]]);
    const key={active:original.version,publisher:original.owner,item};
    const current=playbackRecord(db,key);
    expect(current.inspections).toHaveLength(2);
    expect(db.run(`DELETE FROM lifecycle_source_observations WHERE acquisition_id=? AND kind='inspection' AND ref=?`,
      [original.owner,current.inspections[1]!.inspection.id]).changes).toBe(1);
    expect(readActive(db,item)).toBe("unverified");
    using restarted=openDatabase(db.filename);
    expect(readActive(restarted,item)).toBe("unverified");
    expect(()=>playbackRecord(restarted,key)).toThrow("Missing publication inspection");
  },{original:[part(1),part(2)]}),60_000);
