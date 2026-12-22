import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { AttemptStore, VersionStore, fileManifest } from "@podible/lifecycle/store";
import { initializeApplication, openDatabase } from "../../src/db";
import type { ItemServices } from "../../src/media/item-family";
import { itemCommand, type Selection } from "@podible/application/item-command";
import { historicalWriter } from "../fixtures/jobs";
import { testStores, type TestStores } from "../fixtures/stores";
import { publicationSnapshot } from "../../src/worker/publish-versions";
import { incumbents } from "../../src/worker/ordered-selection";
import { albumIntegrations } from "../fixtures/album";
import { linkFamilies, orderedRegistration, productionFamilies } from "../../src/media/formats";
import { bindWorkerFamilies } from "../../src/runtime/family-host";
import { tickJob } from "../fixtures/native-worker";
import { fingerprint } from "../../src/media/ranking";
import { damageOrigin } from "../fixtures/origin-damage";

const acquisitionId = crypto.randomUUID(), versionId = "version:" + acquisitionId;
const command = {v:1,id:acquisitionId,action:"initial",workId:"album"} as const;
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
const writer = 1;
function snapshot({itemJobs, jobs: { acquisitionParts }}:TestStores, id:string = acquisitionId, owner = writer) {
  const {store} = itemJobs;
  return publicationSnapshot({
    itemJobs:{versionFiles:itemJobs.versionFiles.bind(itemJobs),store:{versionSources:store.versionSources.bind(store)}},
    acquisitionParts:{proof:acquisitionParts.proof.bind(acquisitionParts)},
  },owner,id,"version:"+id,["track"]);
}

function stageChoice(db:Database, coverage = items) {
  const repo = testStores(db);
  repo.jobs.transaction(() => {
    linkPublisher(db);
    recordChoice(repo,acquisitionId,coverage);
  });
}

function recordChoice(repo:TestStores, acquisitionId:string, coverage = items) {
  const versionId = "version:"+acquisitionId;
  const id = "choice:1:0";
  const choice = repo.jobs.acquisitionParts!;
  choice.start({id,owner:writer,offers:parts.map(p => p.release.id)});
  parts.forEach(({release,transfer},position) => choice.bind({
    id,writer,position,offer:release.id,release:release.id,transfer:transfer.id,
  }));
  repo.itemJobs.store.stage({...stage,acquisitionId,versionId,items:coverage});
  choice.linkVersion(id,writer,versionId);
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

function linkPublisher(db:Database) {
  expect(historicalWriter(db,{type:"item_lifecycle",acquisitionId,workId:command.workId})).toBe(writer);
}

for (const timing of ["before","after"] as const) test("changed incumbent "+timing+" restart cannot receive a new publication grant",()=>{
  using db = fixture();
  stageChoice(db);
  const replace = db.transaction(()=>{
    const versions = new VersionStore(db);
    versions.record({id:"other",acquisitionId:null,createdAt:"then",
      items:[{itemId:"track",files:[{id:"a",sequence:0}]}]});
    versions.publish("track","other");
  });
  if (timing==="before") replace();
  initializeApplication(db);
  if (timing==="after") replace();
  const store = testStores(db).itemJobs.store;
  expect(()=>store.activate(versionId,["track"])).toThrow("Selection changed during publication");
  expect(store.item("track")).toMatchObject({active:"other",staged:versionId});
});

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
  expect(new AttemptStore(db).decisions(acquisitionId)).toEqual([]);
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
  expect(new AttemptStore(db).decisions(acquisitionId)).toEqual([]);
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

test("singleton checkpoints keep the original source object and seal", () => {
  using db = fixture(0);
  const repo = testStores(db);
  expect(db.query("SELECT 1 FROM lifecycle_events WHERE event='source-pair'").get()).toBeNull();
  repo.itemJobs.store.stage({...stage,sources:undefined});
  expect(() => snapshot(repo)).toThrow("Publication changed");
  linkPublisher(db);
  const source = {key:"release:z",infoHash:"z",transferId:"transfer:z",clientId:"test"};
  expect(snapshot(repo).seal).toBe(fingerprint([versionId,source,items]));
  expect(() => snapshot(repo,acquisitionId,writer+1)).toThrow("Publication changed");
});

test("lost pairing evidence after staging blocks multipart recovery and activation", async () => {
  using db = openDatabase(":memory:");
  const {repo,acquisitionId,versionId} = stagedJob(db);
  damageOrigin(db,"DELETE FROM lifecycle_source_pairs WHERE acquisition_id=? AND transfer_id='transfer:a'",[acquisitionId]);
  await expect(resume(repo,{async submitted() { return ["track"]; }})).rejects.toThrow("Unrelated staged source");
  expect(() => repo.itemJobs.store.activate(versionId,["track"])).toThrow("Unrelated staged source");
});

type Publisher = Partial<Pick<ItemServices,"submitted"|"publish"|"retract"|"verify">>;

function stagedJob(db:Database, multipart = true) {
  const repo = testStores(db);
  const {jobId,requestId} = repo.itemJobs.request(1,"album",{
    workId:"album",items:[{id:"track",format:"album-track",policyKey:"standard"}],
  });
  expect(jobId).toBe(writer);
  const command = itemCommand.parse(JSON.parse(repo.jobs.getJob(writer)!.payload_json!));
  const acquisitionId = command.id, versionId = "version:"+acquisitionId;
  const {store} = repo.itemJobs;
  repo.jobs.transaction(()=>{
    for (const part of multipart ? parts : parts.slice(0,1)) store.attach({acquisitionId,...part});
    if (multipart) recordChoice(repo,acquisitionId);
    else store.stage({...stage,acquisitionId,versionId,sources:undefined});
  });
  const {seal,coverage} = snapshot(repo,acquisitionId);
  const baseline = incumbents(repo.itemJobs.scope(command,"reconcile"));
  const runId = repo.jobs.getJobExecution(writer)!.run_id;
  // Seed the persisted checkpoint from before interruption, never a running claim.
  function checkpoint(sealed:boolean) {
    const receipt = sealed ? {v:4,versionId,baseline,seal} : {v:2,versionId,baseline};
    expect(db.run("UPDATE operations SET stage='verify',state_json=?,due_ms=0 WHERE id=? AND status='ready'",
      [JSON.stringify(receipt),runId]).changes).toBe(1);
  }
  checkpoint(true);
  return {repo,acquisitionId,versionId,requestId,coverage,checkpoint,runId};
}

async function resume(repo:TestStores, publisher:Publisher) {
  const root = mkdtempSync(join(tmpdir(),"multipart-"));
  try {
    const {clients,policy} = albumIntegrations(root);
    // This fixture models a single track rather than the full concert catalog.
    const family = {...policy,catalog:()=>({
      workId:"album",items:[{id:"track",format:"album-track",policyKey:"standard"}],
    })};
    const unexpected = async ():Promise<never>=>{ throw Error("Unexpected publisher request"); };
    Object.assign(clients.publisher, {submitted:unexpected,publish:unexpected,verify:unexpected,retract:unexpected,...publisher});
    return await tickJob({db: repo.db,getSettings:()=>repo.settings.ensureSettings(),
      ...bindWorkerFamilies(linkFamilies([...productionFamilies, orderedRegistration(family)], clients))},writer);
  } finally { rmSync(root,{recursive:true,force:true}); }
}

test.each(["publish", "verify"])("in-place file mutation during %s cannot change the verified bindings", async phase => {
  using db = openDatabase(":memory:");
  const {repo,acquisitionId,versionId} = stagedJob(db);
  let accepted = false;
  let attempted = false;
  const run = async () => {
    await resume(repo,{
      async submitted() { return accepted ? ["track"] : []; },
      async publish(_,coverage) {
        if (phase === "publish") { attempted = true; coverage[0]!.files.reverse(); }
        accepted = true;
      },
      async verify(_,coverage) {
        if (phase === "verify") { attempted = true; coverage[0]!.files[0]!.path = "/other"; }
        return ["track"];
      },
    });
  };
  await expect(run()).rejects.toThrow();
  expect(attempted).toBe(true);
  expect(repo.itemJobs.store.item("track")).toMatchObject({active:null,staged:versionId});
  expect(snapshot(repo,acquisitionId).coverage).toEqual(items);
});

test("a reordered submission requires its original sealed receipt for withdrawal and cannot be promoted", async () => {
  using db = openDatabase(":memory:");
  const {repo,acquisitionId,versionId,coverage:published,requestId,checkpoint} = stagedJob(db,false);
  const original = published[0]!.files.map(file => file.id);
  const reordered = [...original].reverse().map(id => ({id,sourceId:acquisitionId}));
  db.transaction(() => new VersionStore(db).spliceFiles(versionId,"track",0,original,reordered))();
  expect(snapshot(repo,acquisitionId).coverage).not.toEqual(published);
  let accepted = ["track"];
  let checks = 0;
  const services: Publisher = {
    async submitted() { return accepted; },
    async verify() { checks++; return accepted; },
    async retract(_,ids) { accepted = accepted.filter(id => !ids.includes(id)); },
  };
  checkpoint(false);
  await expect(resume(repo,services)).rejects.toThrow("seal");
  checkpoint(true);
  await expect(resume(repo,services)).rejects.toThrow("Publication changed");
  expect(checks).toBe(0);
  expect(repo.itemJobs.store.item("track")).toMatchObject({active:null,staged:versionId});
  repo.itemJobs.store.withdraw(requestId,1);
  checkpoint(false);
  await expect(resume(repo,services)).rejects.toThrow("seal");
  expect(accepted).toEqual(["track"]);
  checkpoint(true);
  await resume(repo,services);
  expect(accepted).toEqual([]);
  expect(repo.itemJobs.store.item("track")).toMatchObject({active:null,staged:null});
});

test("restart verifies ordered files against both pinned origins without resubmitting", async () => {
  using db = openDatabase(":memory:");
  const {acquisitionId,versionId,requestId,runId} = stagedJob(db);
  using reopened = Database.deserialize(db.serialize());
  reopened.exec("PRAGMA foreign_keys=ON");
  const fresh = testStores(reopened);
  const jobs = fresh.itemJobs;
  expect(snapshot(fresh,acquisitionId).sources.map(part => part.source.key)).toEqual(["release:z","release:a"]);
  expect(jobs.registrationFiles("transfer:z").map(f => f.id).sort()).toEqual(["z1","z2"]);
  expect(jobs.registrationFiles("transfer:a")).toEqual([file("a")]);
  let verified = 0;
  const publisher:Publisher = {
    async submitted() { return ["track"]; },
    async verify(_,coverage) { verified++; expect(coverage).toEqual(items); return ["track"]; },
  };
  reopened.exec(`CREATE TRIGGER interrupt_notice BEFORE INSERT ON app_state
    WHEN NEW.key GLOB 'notifications:delivery:v1:event:*' BEGIN SELECT RAISE(ABORT,'interrupted'); END`);
  await expect(resume(fresh,publisher)).rejects.toThrow("interrupted");
  expect(verified).toBe(1);
  expect(fresh.operations.get(runId)?.status).toBe("ready");
  expect(jobs.store.item("track")).toMatchObject({active:null,staged:versionId});
  reopened.exec("DROP TRIGGER interrupt_notice");
  reopened.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='ready'",[runId]);
  await resume(fresh,publisher);
  expect(verified).toBe(2);
  expect(fresh.jobs.getJob(writer)?.status).toBe("succeeded");
  expect(jobs.store.item("track").active).toBe(versionId);
  expect(reopened.query("SELECT publisher_id FROM lifecycle_publications WHERE item_id='track'").values())
    .toEqual([[acquisitionId]]);
  expect(jobs.retirement.candidates("album")).toEqual([]);
  jobs.store.withdraw(requestId,1);
  expect(jobs.retirement.candidates("album").map(row => row.id)).toEqual(["transfer:a","transfer:z"]);
});

test.each([
  "UPDATE lifecycle_file_sources SET part=0 WHERE file_id='a'",
  "UPDATE lifecycle_acquisitions SET reservation_manifest='[]'",
  "DELETE FROM lifecycle_choices",
  "DELETE FROM lifecycle_choice_parts WHERE position=1",
  "UPDATE lifecycle_choice_parts SET position=2 WHERE position=1",
  {name:"UPDATE lifecycle_choice_parts SET role='replaced' WHERE position=1",
    sql:"UPDATE lifecycle_choices SET owner_job_id=? WHERE owner_job_id=1"},
  {name:"UPDATE lifecycle_choice_parts SET role='delegate' WHERE position=1",
    sql:"UPDATE lifecycle_choice_parts SET writer_job_id=? WHERE position=1"},
  "UPDATE lifecycle_choice_parts SET offer='other' WHERE position=1",
  "UPDATE lifecycle_choice_parts SET release_id='release:z' WHERE position=1",
  "UPDATE lifecycle_choice_parts SET writer_job_id=NULL WHERE position=1",
  "UPDATE jobs SET acquisition_id=NULL WHERE id=1",
  "DELETE FROM lifecycle_source_pairs WHERE transfer_id='transfer:a' AND release_id='release:a' AND acquisition_id IN (SELECT acquisition_id FROM jobs)",
].map(entry => typeof entry === "string" ? [entry,entry] as const : [entry.name,entry.sql] as const))(
  "an incomplete selection cannot grant reuse or retirement: %s", (_,sql) => {
  using db = fixture();
  const repo = testStores(db);
  const jobs = repo.itemJobs;
  stageChoice(db);
  jobs.store.activate(versionId,["track"]);
  expect(jobs.store.reuseFiles(["track"]).get("track")).toHaveLength(3);
  const params = sql.includes("?")
    ? [jobs.request(1,"album",{workId:"unrelated",items:[{id:"foreign",format:"album-track",policyKey:"standard"}]}).jobId!] : [];
  if (sql.startsWith("DELETE FROM lifecycle_source_pairs")) damageOrigin(db,sql);
  else expect(db.run(sql,params).changes).toBe(1);
  expect(() => jobs.store.reuseFiles(["track"])).toThrow("Missing active files or origins");
  jobs.store.withdraw("request",1);
  expect(jobs.retirement.candidates("album")).toEqual([]);
});

test("a different second transfer identity cannot inherit an earlier publication seal", async () => {
  using db = openDatabase(":memory:");
  const {repo} = stagedJob(db);
  db.run("UPDATE lifecycle_transfers SET native_id='replacement' WHERE id='transfer:a'");
  await expect(resume(repo,{async submitted() { return ["track"]; }})).rejects.toThrow("Publication changed");
});

test.each(["before submit","on resume","during verification"])("a defective second part blocks activation %s", async phase => {
  using db = openDatabase(":memory:");
  const {repo} = stagedJob(db);
  const block = () => repo.settings.setJsonState("release-health:torrent:1", {
    version:1,status:"confirmed-nuked",source:{id:1,clientId:"test",nativeId:"a",offerKey:""},
    reports:[{reportId:crypto.randomUUID(),reportedByUserId:1,reason:"Damaged",reportedAt:new Date().toISOString()}],
  });
  if (phase !== "during verification") block();
  const run = async () => {
    await resume(repo,{
      async submitted() { return phase === "before submit" ? [] : ["track"]; },
      async verify() { expect(phase).toBe("during verification"); block(); return ["track"]; },
    });
  };
  await expect(run()).rejects.toThrow("confirmed defective release");
  expect(repo.itemJobs.store.item("track").active).toBeNull();
});

test.each([
  "DELETE FROM lifecycle_version_origins",
  "DELETE FROM lifecycle_file_sources",
  "UPDATE lifecycle_version_origins SET release_id='missing'",
  "UPDATE lifecycle_version_origins SET transfer_id='missing'",
  "UPDATE lifecycle_version_origins SET release_id='release:z'",
  "UPDATE lifecycle_version_origins SET transfer_id='transfer:z'",
])("broken second-part provenance cannot downgrade to a singleton: %s", damage => {
    using db = fixture();
    const repo = testStores(db);
    stageChoice(db);
    const sql = damage+" WHERE part=1";
    if (damage.startsWith("UPDATE")) damageOrigin(db,sql);
    else expect(db.run(sql).changes).toBe(1);
    expect(() => snapshot(repo)).toThrow();
    expect(() => repo.itemJobs.store.activate(versionId,["track"])).toThrow();
  });

test("an attached alternative is not an origin and cannot supply an extra unbound part", () => {
  using db = fixture();
  const repo = testStores(db);
  const store = repo.itemJobs.store;
  const alternative = {release:{id:"other",provider:"test",externalId:"other"},
    transfer:{id:"other",clientId:"test",nativeId:"other"}};
  store.attach({acquisitionId,...alternative});
  stageChoice(db);
  expect(snapshot(repo).sources).toHaveLength(2);
  const attempts = new AttemptStore(db);
  const at = new Date().toISOString();
  attempts.start({id:"extra",reason:"item-part",createdAt:at,itemIds:["track"]});
  store.attach({acquisitionId:"extra",...alternative});
  attempts.finish("extra",at);
  db.run("INSERT INTO lifecycle_version_origins VALUES(?,'extra','other','other',0)",[versionId]);
  expect(() => snapshot(repo)).toThrow("staged source");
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
  expect(() => snapshot(repo)).toThrow("staged source");
});
