import { storedTvAttempt } from "../fixtures/jobs";
import { forBookAdmission, forMovieAdmission, forScreenWithdrawal } from "../fixtures/inputs";
import { expect, test } from "bun:test";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { openDatabase } from "../../src/db";
import { testStores, type TestStores } from "../fixtures/stores";
import { admitBookFormats } from "../../src/library/service";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { queueMovieAcquisition } from "../../src/movies/service";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";

function request(repo:TestStores, family:string) {
  const user = repo.identity.upsertUser({provider:"local",providerUserId:"1",username:"viewer",isAdmin:false});
  if (family==="book") {
    const book = repo.catalog.createBook({title:"One",author:"Test",addedByUserId:user.id});
    return {admit:()=>admitBookFormats(forBookAdmission(repo),book.id,["audio"]).jobId,
      withdraw:()=>repo.catalog.withdrawRequest(book.id,user.id)};
  }
  if (family==="movie") {
    const movie = repo.movies.request(user.id,fixtureMovie,policy);
    return {admit:()=>queueMovieAcquisition(forMovieAdmission(repo),movie.targetId,"initial").acquisition.job_id!,
      withdraw:()=>withdrawMediaRequest(forScreenWithdrawal(repo),"movies",movie.requestId)};
  }
  if (family==="tv" || family==="unscoped") {
    const tv = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
    return {admit:()=>storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "initial", episodes: family==="tv" ? tv.episodeIds : undefined }).primary!).acquisition.job_id!,
      withdraw:()=>withdrawMediaRequest(forScreenWithdrawal(repo),"tv",tv.requestId)};
  }
  const work = {workId:"album:1",items:[{id:"track",format:"album-track",policyKey:"standard"}]};
  let requestId:string;
  return {
    admit() {
      const next = repo.itemJobs.request(user.id,"album",work);
      requestId = next.requestId;
      return next.jobId!;
    },
    withdraw:()=>repo.itemJobs.change(requestId,user.id,"withdraw"),
  };
}

for (const family of ["book","movie","tv","unscoped","registered"]) {
  test(family+" cancelled retry cannot reacquire withdrawn demand", () => {
    using db = openDatabase(":memory:");
    const repo = testStores(db);
    const {admit,withdraw} = request(repo,family);
    const id = admit();
    const execution = repo.jobs.getJobExecution(id);
    withdraw();
    expect(repo.jobs.getJobStatus(id)).toBe("cancelled");
    expect(()=>repo.jobs.retryJob(id)).toThrow("Missing acquisition authorization");
    const restarted = testStores(db);
    expect(restarted.jobs.getJobExecution(id)).toEqual(execution);
    expect(restarted.jobs.getJobStatus(id)).toBe("cancelled");
    expect(db.query("SELECT status FROM lifecycle_acquisitions").values()).toEqual([["cancelled"]]);
    expect(db.query("SELECT id FROM lifecycle_demands WHERE withdrawn_at IS NULL").all()).toEqual([]);
    expect(db.query("SELECT id FROM lifecycle_transfers").all()).toEqual([]);
  });

  test(family+" exhaustion, retry and replacement share one durable grant", () => {
    using db = openDatabase(":memory:");
    const repo = testStores(db);
    const {admit} = request(repo,family);
    const id = admit()!;
    const kind = repo.jobs.getJob(id)!.type;
    const run = repo.jobs.getJobExecution(id)!.run_id;
    const grant = () => db.query<{id:string;status:string},[number]>("SELECT a.id,a.status FROM lifecycle_acquisitions a JOIN jobs j ON j.acquisition_id=a.id WHERE j.id=?").get(id);
    const original = grant()!;
    expect(original.status).toBe("open");
    const exhaust = () => {
      const claim = repo.operations.claim(kind,{id:run,concurrency:1,leaseMs:30000})!;
      repo.operations.advance(claim,()=>({to:"retry",reason:"offline",at:Date.now(),limit:1}));
      expect(repo.jobs.getJob(id)?.status).toBe("failed");
      expect(grant()).toEqual({...original,status:"finished"});
    };
    exhaust();
    db.exec(`CREATE TEMP TRIGGER reject_reopen BEFORE UPDATE OF status ON lifecycle_acquisitions
      WHEN NEW.status='open' BEGIN SELECT RAISE(ABORT,'reopen failed'); END`);
    expect(()=>repo.jobs.retryJob(id)).toThrow("reopen failed");
    expect(repo.jobs.getJob(id)?.status).toBe("failed");
    db.exec("DROP TRIGGER reject_reopen");
    repo.jobs.retryJob(id);
    expect(grant()).toEqual(original);
    expect(admit()).toBe(id);
    exhaust();
    const replacement = admit();
    expect(replacement).not.toBe(id);
    expect(()=>repo.jobs.retryJob(id)).toThrow(/already owns/);
    expect(repo.jobs.getJob(id)?.status).toBe("failed");
    expect(admit()).toBe(replacement);
  });
}
