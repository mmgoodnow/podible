import { expect, expectTypeOf, test } from "bun:test";
import { mkdtempDisposableSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { familyIdentity } from "@podible/application/formats";
import { itemCommand, itemJobKey } from "@podible/application/item-command";
import { AttemptStore } from "@podible/lifecycle/store";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { openDatabase } from "../../src/db";
import type { CreateJobInput } from "../../src/db/job-store";
import type { AdmissionJob } from "../../src/db/lifecycle/admission-evidence";
import { itemJobs, startJobs } from "../../src/runtime/persistence/jobs";
import { album, tracks, workId } from "../fixtures/album-family";
import { fixtureMovie } from "../fixtures/movie-services";
import { orderedInstallation } from "../fixtures/ordered-album";
import { storesForJobs, testStores } from "../fixtures/stores";
import { fixtureTvEntry } from "../fixtures/tv-catalog";

test("the admission codec preserves the complete scheduler input", () => {
  expectTypeOf<{[K in keyof AdmissionJob]:AdmissionJob[K]}>().toEqualTypeOf<CreateJobInput>();
});

test("empty TV discovery and handed-off import resolve only from their persisted grants",()=>{
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  const user = repo.identity.upsertUser({provider:"local",providerUserId:"1",username:"viewer"});
  const {requestId} = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
  const search = repo.jobs.admit({kind:"tv",requestId,reason:"initial"}).primary!.acquisition;
  const job = repo.jobs.getJob(search.jobId)!;
  const bookId = repo.catalog.createBook({title:"Book",author:"Author"}).id;
  const releaseId = repo.bookReleases.create({bookId,provider:"fixture",title:"Book",mediaType:"ebook",
    url:"fixture",infoHash:"a".repeat(40),status:"imported"}).id;
  const writer = repo.jobs.createJob({type:"import",bookId,releaseId});
  repo.jobs.transaction(()=>new AttemptStore(db).handoff("book:"+releaseId,["ebook:"+bookId]));
  expect(db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE reserved=1").all()).toEqual([]);
  for (const [row,storage] of [[job,"tv"],[writer,"books"]] as const) {
    expect(repo.jobs.acquisitionFamily(row).storageFamily).toBe(storage);
    expect(()=>repo.jobs.forFamilies([]).acquisitionFamily(row)).toThrow("Unsupported");
    expect(db.run("UPDATE lifecycle_works SET family='unsupported' WHERE family=?",[storage]).changes).toBe(1);
    expect(()=>repo.jobs.acquisitionFamily(row)).toThrow("Unsupported");
  }
});

test("removing an installed family fences ordinary requests and scheduler admissions without effects", () => {
  using root = mkdtempDisposableSync(join(tmpdir(),"scoped-jobs-"));
  using db = openDatabase(":memory:");
  const registrations = orderedInstallation(root.path).descriptors.map(familyIdentity);
  const base = startJobs(db,undefined,registrations);
  const user = storesForJobs(db,base).identity.upsertUser({provider:"local",providerUserId:"1",username:"viewer"});
  for (const removed of registrations) {
    const remaining = registrations.filter(entry=>entry!==removed);
    let checked = false;
    const jobs = base.forFamilies(remaining).guarded(()=>{ checked = true; });
    // Neither mutating the input array nor a lease-scoped copy may restore a binding.
    remaining.push(removed);
    const repo = storesForJobs(db,jobs);
    const requests = {
      book() {
        const book = repo.catalog.createBook({title:"One",author:"Test",addedByUserId:user.id});
        jobs.admit({kind:"book",bookId:book.id,formats:["audio","ebook"]});
      },
      movie() {
        const {targetId,requestId} = repo.movies.request(user.id,fixtureMovie,policy);
        jobs.admit({kind:"movie",targetId,requestId,reason:"initial"});
      },
      tv() {
        const {requestId} = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
        jobs.admit({kind:"tv",requestId,seasons:true,reason:"initial"});
      },
      ordered() { repo.itemJobs.request(user.id,album.family,{workId,items:tracks}); },
    };
    expect(()=>jobs.transaction(requests[removed.adapter])).toThrow("Unsupported or ambiguous media family");
    expect(checked).toBe(true);
    if (removed.adapter==="book") {
      expect(()=>jobs.createJob({type:"acquire",payload:{bookId:1}})).toThrow("Unsupported or ambiguous media family");
      expect(()=>jobs.createJob({type:"acquire",bookId:1,releaseId:1})).toThrow("Unsupported or ambiguous media family");
      expect(()=>jobs.transaction(()=>{
        const book = repo.catalog.createBook({title:"One",author:"Test",addedByUserId:user.id});
        jobs.createJob({type:"acquire",bookId:book.id,payload:{media:["audio"]}});
      })).toThrow("Unsupported or ambiguous media family");
    }
    for (const table of ["books","movie_target_keys","tv_target_keys","lifecycle_works","lifecycle_demands",
      "lifecycle_events","lifecycle_acquisitions","lifecycle_acquisition_items","jobs","job_executions","operations"])
      expect(db.query("SELECT count(*) FROM "+table).values()).toEqual([[0]]);
  }
  const expired = base.guarded(()=>{ throw Error("expired lease"); }).forFamilies(registrations);
  expect(()=>expired.admit({kind:"book",bookId:1,formats:["audio"]})).toThrow("expired lease");
});

test("admission rejects changed storage identity before joining or replaying any built-in request", () => {
  using db = openDatabase(":memory:");
  const repo = testStores(db);
  const viewer = repo.identity.upsertUser({provider:"local",providerUserId:"1",username:"viewer",isAdmin:false});
  const book = repo.catalog.createBook({title:"One",author:"Test",addedByUserId:viewer.id});
  const movie = repo.movies.request(viewer.id,fixtureMovie,policy);
  const tv = repo.tv.request(viewer.id,fixtureTvEntry(),policy,["tvdb:7001"]);
  for (const [command,storage,alias] of [
    [{kind:"book",bookId:book.id,formats:["audio","ebook"]},"books","book"],
    [{kind:"movie",targetId:movie.targetId,requestId:movie.requestId,reason:"initial"},"movies","movie"],
    [{kind:"tv",requestId:tv.requestId,episodes:tv.episodeIds,reason:"initial"},"tv","series"],
  ] as const) {
    const replay = {...command,commandId:"example:"+command.kind};
    const first = repo.jobs.admit(replay);
    expect(first.all.length).toBeGreaterThan(0);
    expect(repo.jobs.admit(command).all.map(row=>row.acquisition.jobId))
      .toEqual(first.all.map(row=>row.acquisition.jobId));
    expect(db.run("UPDATE lifecycle_works SET family=? WHERE family=?",[alias,storage]).changes).toBe(1);
    const before = db.query("SELECT total_changes()").values();
    expect(()=>repo.jobs.admit(command)).toThrow("Unsupported");
    expect(()=>repo.jobs.admit(replay)).toThrow("Unsupported");
    expect(db.query("SELECT total_changes()").values()).toEqual(before);
  }
});

test("ordered admission requires a proven scoped identity and the exact owner's persisted work", () => {
  using root = mkdtempDisposableSync(join(tmpdir(),"admission-"));
  using db = openDatabase(":memory:");
  const base = startJobs(db);
  const registrations = orderedInstallation(root.path).descriptors.map(familyIdentity);
  const jobs = base.forFamilies(registrations);
  const registration = registrations.find(entry=>entry.family===album.family)!;
  const work = {workId,items:tracks};
  const ordinary = itemJobs(db,base);
  expect(()=>ordinary.request(1,album.family,work)).toThrow("Unsupported");
  expect(()=>base.forFamilies([{...registration}])).toThrow("Unsupported");
  const items = itemJobs(db,jobs);
  for (const family of ["book","books","movie","movies","tv","unknown"])
    expect(()=>items.request(1,family,work)).toThrow();
  expect(db.query("SELECT * FROM lifecycle_requests").all()).toEqual([]);
  const {requestId,jobId} = items.request(1,album.family,work);
  const input = {kind:"items",family:album.family,requestId,userId:1,reason:"initial"} as const;
  const before = db.query("SELECT total_changes()").values();
  expect(()=>ordinary.change(requestId,1,"upgrade")).toThrow("Unsupported");
  expect(()=>base.admit(input)).toThrow("Unsupported");
  const injected = {...input,registrations};
  expect(()=>base.admit(injected)).toThrow("Unsupported");
  expect(()=>base.forFamilies([...registrations,registration])).toThrow("ambiguous");
  expect(()=>jobs.admit({...input,family:"book"})).toThrow("Mismatched");
  expect(()=>jobs.admit({...input,userId:2})).toThrow("Active request not found");
  expect(()=>jobs.admit({...input,itemIds:["other"]})).toThrow("coverage");
  expect(()=>jobs.admit({...input,itemIds:[tracks[0]!.id,tracks[0]!.id]})).toThrow("Ambiguous");
  expect(db.query("SELECT total_changes()").values()).toEqual(before);

  jobs.markJobCancelled(jobId!);
  const one = {...input,itemIds:[tracks[0]!.id],commandId:"recover-one"};
  const receipt = jobs.admit(one);
  expect(jobs.forFamilies([...registrations].reverse()).admit(one)).toEqual(receipt);
  const owner = receipt.primary!.acquisition;
  expect(db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=? AND reserved=1")
    .values(owner.id)).toEqual([[tracks[0]!.id]]);
  expect(db.run("UPDATE lifecycle_items SET format='movie' WHERE id=?",[tracks[0]!.id]).changes).toBe(1);
  expect(()=>jobs.admit(one)).toThrow("Mismatched admission membership");
  db.run("UPDATE lifecycle_works SET family='tv' WHERE id=?",[workId]);
  expect(()=>items.change(requestId,1,"upgrade")).toThrow("Mismatched");
});

test("ordered feed replay verifies the current owner but shares one receipt across claimants", () => {
  using root = mkdtempDisposableSync(join(tmpdir(),"admission-feed-"));
  using db = openDatabase(":memory:");
  const registrations = orderedInstallation(root.path).descriptors.map(familyIdentity);
  const jobs = startJobs(db,undefined,registrations);
  const items = itemJobs(db,jobs);
  const work = {workId,items:tracks};
  const first = items.request(1,album.family,work);
  const second = items.request(2,album.family,work);
  expect(second.jobId).toBe(first.jobId);
  jobs.markJobCancelled(first.jobId!);
  const ids = [tracks[0]!.id];
  const feed = {family:album.family,releaseIds:[123]};
  const batches = items.feedRequests(workId,ids);
  expect(batches).toHaveLength(1);
  const scope = batches[0]!;
  expect(scope.items.every(item=>!item.busy)).toBe(true);
  const recent = {workId,ids:scope.ids,feed};
  const input = {kind:"items",family:album.family,...scope.owner,reason:"initial",recent} as const;
  expect(()=>jobs.admit({...input,recent:{...recent,feed:{...feed,family:"movie"}}})).toThrow("Invalid feed coverage");
  const admitted = jobs.admit(input).primary!;
  const job = jobs.latestJobByType("item_lifecycle")!;
  expect(admitted.acquisition.jobId).toBe(job.id);
  const command = itemCommand.parse(JSON.parse(job.payload_json!));
  expect(command).toEqual({v:1,action:"initial",workId,id:expect.any(String),feed});
  expect(db.query("SELECT acquisition_id FROM jobs WHERE id=?").values(job.id)).toEqual([[command.id]]);
  expect(jobs.jobDedupeKey(job.id)).toBe(itemJobKey(command.id,feed));
  const other = batches[0]!.owner.userId===1
    ? {userId:2,requestId:second.requestId} : {userId:1,requestId:first.requestId};
  const replay = {kind:"items",...other,family:album.family,reason:"initial",recent:{workId,ids,feed}} as const;
  expect(jobs.admit(replay).primary).toEqual({shared:false,acquisition:{id:command.id,jobId:job.id}});
  expect(()=>jobs.admit({...replay,userId:3})).toThrow("Active request not found");
  expect(db.query("SELECT count(*) FROM lifecycle_events WHERE event LIKE 'admission:item-feed:%'").values()).toEqual([[1]]);
});
