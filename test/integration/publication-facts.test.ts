import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { join } from "node:path";
import { LifecycleStore } from "@podible/lifecycle/store";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { observedTransfer, playbackRecord } from "../../src/db/lifecycle/playback-record";
import { revision } from "../../src/db/lifecycle/installation";
import { readActive, previousExtents, reportedDefects } from "../../src/runtime/persistence/engine-request";
import { previousDatabase } from "../fixtures/operation-upgrade";
import { credit, exercise, offer } from "../architecture/lifecycle-book-upgrade";
import { part } from "../architecture/lifecycle-library";
import { rpcToken } from "../fixtures/rpc";

test("current publication facts survive conversion and append without completed decision payloads", () =>
  exercise("playback-current", async ({ app, item, id, original, active, sources, listen }, {db,root,repo,user}) => {
    const key={active:original.version,publisher:original.owner,item};
    const first=playbackRecord(db,key);
    expect(first.inspections).toHaveLength(1);
    const token=rpcToken(repo,user.id);
    const url=(await app.rpc("library.get",{bookId:id})).book.playback.audio.streamUrl;
    const bytes=await app.download(url);
    const transfers=(db: Database)=>db.query(`SELECT id,registration_id,client_id,native_id
      FROM lifecycle_transfers WHERE registration_id IS NOT NULL ORDER BY id`).values();
    const registered=transfers(db);
    expect(registered.map(row=>row[0])).toContain(first.inspections[0]!.inspection.transfer!);
    for (const from of [62,63,64,65] as const) {
      const path=join(root,from+".sqlite");
      previousDatabase(db,path,from).close();
      using converted=openDatabase(path);
      expect(converted.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[revision]]);
      expect(playbackRecord(converted,key)).toEqual(first);
      expect(transfers(converted)).toEqual(registered);
      const serve=createPodibleFetchHandler(converted,Date.now());
      const response=await serve(new Request(new URL(url,"https://podible.invalid").href,{headers:{authorization:"Bearer "+token}}));
      expect(response.status).toBe(200);
      expect(Buffer.from(await response.arrayBuffer()).equals(bytes)).toBe(true);
      expect(converted.query("PRAGMA foreign_key_check").values()).toEqual([]);
    }
    const history=db.query<{id:number;decision:string},[string]>(
      "SELECT id,decision FROM engine_trace WHERE acquisition_id=?").all(original.owner);
    using reopened = openDatabase(join(root,"62.sqlite"));
    for (const connection of [db,reopened]) {
      const extents=previousExtents(connection,null,[item]);
      expect(extents.length).toBeGreaterThan(0);
      expect(connection.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_engine_events'").all()).toEqual([]);
      if (connection===db) expect(db.run("UPDATE engine_trace SET decision='{}' WHERE acquisition_id=?",
        [original.owner]).changes).toBeGreaterThan(0);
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
    for (const row of history) db.run("UPDATE engine_trace SET decision=? WHERE id=?",[row.decision,row.id]);
    const appended=join(root,"appended.sqlite");
    previousDatabase(db,appended,62).close();
    using upgraded=openDatabase(appended);
    expect(playbackRecord(upgraded,{...key,publisher:latest.owner})).toEqual(current);
    expect(upgraded.query("PRAGMA foreign_key_check").values()).toEqual([]);
  },{original:[part(1)]}),60_000);

test("missing or conflicting evidence cannot become a verified publication on upgrade or restart", () =>
  exercise("playback-missing", async ({item,original}, {db,root}) => {
    const path=join(root,"ambiguous.sqlite");
    {
      using old=previousDatabase(db,path,62);
      expect(old.run(`UPDATE lifecycle_engine_events SET decision=json_insert(decision,'$.changes[#]',json((
        SELECT c.value FROM json_each(decision,'$.changes') c WHERE c.value->>'$.kind'='activate' LIMIT 1)))
        WHERE acquisition_id=? AND EXISTS (SELECT 1 FROM json_each(decision,'$.changes') c
          WHERE c.value->>'$.kind'='activate')`,[original.owner]).changes).toBe(1);
    }
    using upgraded=openDatabase(path);
    expect(readActive(upgraded,item)).toBe("unverified");
    expect(upgraded.query("SELECT 1 FROM lifecycle_engine_checkpoints WHERE acquisition_id=?").values(original.owner)).toEqual([]);
    expect(upgraded.query("SELECT decided,pending_write,action_kind IS NULL FROM lifecycle_engine_work WHERE acquisition_id=?")
      .values(original.owner)).toEqual([[1,0,1]]);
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

test("an accepted book report survives an interrupted upgrade and restart without decision history", () =>
  exercise("report-upgrade", async ({app,id,item,original}, {db,root,user}) => {
    await app.rpc("library.reportImportIssue", {bookId:id,mediaType:"audio"});
    const report=reportedDefects(db,[item]);
    expect(report).toHaveLength(1);
    const version=playbackRecord(db,{active:original.version,publisher:original.owner,item}).version;
    expect(report[0]).toMatchObject({item,version:version.id,problem:"wrong-content",
      evidence:{kind:"report",actor:String(user.id)}});
    const path=join(root,"reported-64.sqlite");
    {
      using old=previousDatabase(db,path);
      old.exec(`CREATE TRIGGER interrupt_upgrade BEFORE UPDATE ON lifecycle_installation
        BEGIN SELECT RAISE(ABORT,'Interrupted upgrade'); END`);
    }
    expect(()=>openDatabase(path)).toThrow("Interrupted upgrade");
    {
      using failed=new Database(path);
      expect(failed.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[64]]);
      expect(failed.query(`SELECT name FROM sqlite_schema WHERE name IN
        ('lifecycle_reported_defects','lifecycle_shared_publications')`).values()).toEqual([]);
      failed.exec("DROP TRIGGER interrupt_upgrade");
    }
    {
      using converted=openDatabase(path);
      expect(reportedDefects(converted,[item])).toEqual(report);
      expect(converted.query("SELECT name FROM sqlite_schema WHERE name IN ('lifecycle_engine_events','engine_trace')").all()).toEqual([]);
    }
    using reopened=openDatabase(path);
    expect(reportedDefects(reopened,[item])).toEqual(report);
    expect(readActive(reopened,item)).toEqual(version);
    reopened.run("UPDATE lifecycle_reported_defects SET value=json_set(value,'$.evidence.actor','other')");
    expect(()=>reportedDefects(reopened,[item])).toThrow("Changed defect report");
  },{pending:true,original:[offer(credit,"m4b","part1.m4b")]}),45_000);
