import { PublicationSources } from "@podible/lifecycle/coordination";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { AttemptStore, InventoryStore, fileManifest } from "@podible/lifecycle/store";
import { initializeApplication, openDatabase } from "../../src/db";
import { type Selection } from "@podible/application/item-command";
import { testStores } from "../fixtures/stores";

const acquisitionId = crypto.randomUUID(), versionId = "version:" + acquisitionId;
const parts: Selection[] = ["z","a"].map(id => ({
  release:{id:"release:"+id,provider:"test",externalId:id},
  transfer:{id:"transfer:"+id,clientId:"test",nativeId:id},
}));
const file = (id:string) => ({id,path:"/"+id,sizeBytes:10});
const items = [{itemId:"track",files:[file("z2"),file("z1"),file("a")]}];
const sources = parts.map(({release,transfer},i) => ({
  transferId:transfer.id,releaseId:release.id,fileIds:i ? ["a"] : ["z2","z1"],
}));
const stage = {acquisitionId,versionId,items,transferId:"transfer:z",releaseId:"release:z",sources};
function stageChoice(db: Database, coverage = items) {
  db.transaction(() => {
    testStores(db).itemJobs.store.stage({...stage, items:coverage});
    const inventory = new InventoryStore(db);
    for (const {release, transfer} of parts)
      inventory.registerReservedTransfer(transfer.id, transfer.clientId, transfer.nativeId, "{}", release.id);
    new PublicationSources(db, () => {}).sealSources(versionId,acquisitionId,parts.map(({release,transfer}) => ({
      acquisition:acquisitionId, release:release.id, offer:release.id, transfer:transfer.id,
    })));
  })();
}

function fixture(through = 1, tracks = ["track"]) {
  const db = openDatabase(":memory:");
  const store = testStores(db).itemJobs.store;
  store.request({id:"request",userId:1,workId:"album",family:"album",
    items:tracks.map(id => ({id,format:"album-track",policyKey:"standard"}))});
  store.begin({id:acquisitionId,reason:"initial",itemIds:tracks});
  for (const part of parts.slice(0,through+1)) store.attach({acquisitionId,...part});
  return db;
}

test("a checkpoint cannot combine an attached release with another transfer from the same search", () => {
  using db = fixture();
  const jobs = testStores(db).itemJobs;
  const crossed = {...parts[0]!, transfer:parts[1]!.transfer};
  expect(() => jobs.assertSelection(acquisitionId,crossed)).toThrow("Mismatched selection checkpoint");
  expect(() => jobs.assertPartPrefix(acquisitionId,[crossed],0)).toThrow("Mismatched selection checkpoint");
});

test("restart never restores missing source pairs from event history", () => {
  using db = fixture();
  const jobs = testStores(db).itemJobs;
  expect(db.run("DELETE FROM lifecycle_source_pairs WHERE transfer_id=?", [parts[1]!.transfer.id]).changes).toBe(1);
  const first = parts[0]!;
  const witness = JSON.stringify([acquisitionId,first.transfer.id,first.release.id]);
  db.run("INSERT INTO lifecycle_events(item_id,event,reference,occurred_at) VALUES('track','source-pair',?,'then')",[witness]);
  initializeApplication(db);
  jobs.assertSelection(acquisitionId,first);
  expect(() => jobs.assertSelection(acquisitionId,parts[1]!)).toThrow("Mismatched selection checkpoint");
  expect(db.query("SELECT transfer_id,release_id FROM lifecycle_source_pairs").values())
    .toEqual([[first.transfer.id,first.release.id]]);
  db.exec("DELETE FROM lifecycle_source_pairs");
  initializeApplication(db);
  expect(() => jobs.assertSelection(acquisitionId,first)).toThrow("Mismatched selection checkpoint");
  expect(jobs.store.history("track").filter(event => event.event === "source-pair")).toHaveLength(1);
});

test("pending registration authenticates exactly the attached prefix without another decision", () => {
  using db = fixture(0);
  const jobs = testStores(db).itemJobs;
  jobs.assertPartPrefix(acquisitionId,parts,0);
  for (const through of [-1,1,2,0.5])
    expect(() => jobs.assertPartPrefix(acquisitionId,parts,through)).toThrow("Mismatched selection checkpoint");
  expect(() => jobs.store.stage(stage)).toThrow();
  jobs.store.attach({acquisitionId,...parts[1]!});
  expect(() => jobs.assertPartPrefix(acquisitionId,parts,0)).toThrow("Mismatched selection checkpoint");
  jobs.assertPartPrefix(acquisitionId,parts,1);
  expect(db.query("SELECT 1 FROM lifecycle_events WHERE event GLOB 'candidate-*'").all()).toEqual([]);
});

test.each([0,1])("an attached alternative cannot donate its release to part %i", index => {
  using db = fixture();
  const store = testStores(db).itemJobs.store;
  const other = {acquisitionId,release:{id:"release:c",provider:"test",externalId:"c"},
    transfer:{id:"transfer:c",clientId:"test",nativeId:"c"}};
  store.attach(other);
  store.attach(other);
  const crossed = sources.map((part,i) => i === index ? {...part,releaseId:other.release.id} : part);
  expect(() => store.stage({...stage,sources:undefined,transferId:crossed[index]!.transferId,releaseId:other.release.id}))
    .toThrow("Unrelated staged source");
  expect(() => store.stage({...stage,releaseId:crossed[0]!.releaseId,sources:crossed})).toThrow("Unrelated staged source");
  expect(store.item("track").staged).toBeNull();
  expect(db.query("SELECT 1 FROM lifecycle_events WHERE event GLOB 'candidate-*'").all()).toEqual([]);
  expect(db.query("SELECT count(*) FROM lifecycle_source_pairs").values()).toEqual([[3]]);
  stageChoice(db);
});

test("staging requires a complete disjoint file partition and rolls back all contributors on failure", () => {
  using db = fixture();
  const store = testStores(db).itemJobs.store;
  const [first,second] = sources;
  for (const invalid of [[],[second!,first!],[first!],[first!,{...second!,fileIds:["a","z1"]}],
    [first!,{...second!,fileIds:["extra"]}],[first!,{...second!,releaseId:first!.releaseId}]])
    expect(() => store.stage({...stage,sources:invalid})).toThrow();
  db.exec(`CREATE TRIGGER interrupt BEFORE INSERT ON lifecycle_version_origins
    WHEN NEW.release_id='release:a' BEGIN SELECT raise(ABORT,'interrupted'); END`);
  expect(() => store.stage(stage)).toThrow("interrupted");
  expect(db.query("SELECT id FROM lifecycle_acquisitions").values()).toEqual([[acquisitionId]]);
  expect(db.query("SELECT id FROM lifecycle_files").values()).toEqual([]);
  expect(store.item("track").staged).toBeNull();
  db.exec("DROP TRIGGER interrupt");
  stageChoice(db);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("an attached alternative is not an origin and cannot supply an extra unbound part", () => {
  using db = fixture();
  const repo = testStores(db);
  const store = repo.itemJobs.store;
  const alternative = {release:{id:"other",provider:"test",externalId:"other"},
    transfer:{id:"other",clientId:"test",nativeId:"other"}};
  store.attach({acquisitionId,...alternative});
  stageChoice(db);
  expect(store.versionSources(versionId,acquisitionId)).toHaveLength(2);
  const attempts = new AttemptStore(db);
  const at = new Date().toISOString();
  attempts.start({id:"extra",reason:"item-part",createdAt:at,itemIds:["track"]});
  store.attach({acquisitionId:"extra",...alternative});
  attempts.finish("extra",at);
  db.run("INSERT INTO lifecycle_version_origins VALUES(?,'extra','other','other',0)",[versionId]);
  expect(() => store.versionSources(versionId,acquisitionId)).toThrow("staged source");
});

test("a reported part blocks only reuse of items that use its files", () => {
  const tracks = ["track","other"];
  using db = fixture(1,tracks);
  const repo = testStores(db);
  const store = repo.itemJobs.store;
  stageChoice(db,[{itemId:"track",files:[file("z2"),file("z1")]},{itemId:"other",files:[file("a")]}]);
  store.activate(versionId,tracks);
  repo.settings.setJsonState("release-health:torrent:1", {
    version:1,status:"confirmed-nuked",source:{id:1,clientId:"test",nativeId:"a",offerKey:""},
    reports:[{reportId:crypto.randomUUID(),reportedByUserId:1,reason:"Damaged",reportedAt:new Date().toISOString()}],
  });
  expect(store.reuseFiles(["track"]).get("track")).toHaveLength(2);
  expect(()=>store.reuseFiles(["other"])).toThrow("confirmed defective release");
  expect(()=>store.reuseFiles(tracks)).toThrow("confirmed defective release");
});

test("two tracks can share a file but cannot name different sources for it", () => {
  const tracks = ["track","other"];
  using db = fixture(1,tracks);
  const store = testStores(db).itemJobs.store;
  stageChoice(db,[...items,{itemId:"other",files:[file("a"),file("z1")]}]);
  store.activate(versionId,tracks);
  expect(store.reuseFiles(tracks).get("other")).toHaveLength(2);
  // Even a consistent manifest cannot resolve conflicting source assignments.
  db.run(`UPDATE lifecycle_file_sources SET part=1 WHERE item_id='other' AND file_id='z1'`);
  db.run(`UPDATE lifecycle_versions AS v SET file_manifest=${fileManifest}`);
  expect(()=>store.reuseFiles(tracks)).toThrow("Missing active files or origins");
  expect(()=>store.versionSources(versionId,acquisitionId)).toThrow("Unrelated staged source");
  store.withdraw("request",1);
  expect(testStores(db).itemJobs.retirement.candidates("album")).toEqual([]);
});

test("a truncated file list cannot inherit an intact seal from surviving parts", () => {
  using db = fixture();
  const repo = testStores(db);
  stageChoice(db);
  db.run("DELETE FROM lifecycle_version_files WHERE file_id='z1'");
  expect(() => repo.itemJobs.store.versionSources(versionId,acquisitionId)).toThrow("staged source");
});

test("a multipart writer cannot claim a second item with no matching files even with a renewed reservation", () => {
  using db = fixture();
  const repo = testStores(db);
  const store = repo.itemJobs.store;
  stageChoice(db);
  store.request({id:"another",userId:1,workId:"album",family:"album",
    items:[{id:"other",format:"album-track",policyKey:"standard"}]});
  new AttemptStore(db).reserve(acquisitionId,["track","other"]);
  expect(() => store.versionSources(versionId,acquisitionId)).toThrow("staged source");
});
