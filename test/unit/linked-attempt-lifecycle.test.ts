import { claimOperation } from "../fixtures/operation-row";
import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";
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
    return {admit:()=>admitBookFormats(forBookAdmission(repo),book.id,["audio"]).acquisitionId,
      withdraw:()=>repo.catalog.withdrawRequest(book.id,user.id)};
  }
  if (family==="movie") {
    const movie = repo.movies.request(user.id,fixtureMovie,policy);
    return {admit:()=>"movie:"+queueMovieAcquisition(forMovieAdmission(repo),movie.targetId,"initial").acquisition.id,
      withdraw:()=>withdrawMediaRequest(forScreenWithdrawal(repo),"movies",movie.requestId)};
  }
  if (family==="tv" || family==="unscoped") {
    const tv = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
    return {admit:()=>repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "initial", episodes: family==="tv" ? tv.episodeIds : undefined }).primary!.acquisition.id,
      withdraw:()=>withdrawMediaRequest(forScreenWithdrawal(repo),"tv",tv.requestId)};
  }
  const work = {workId:"album:1",items:[{id:"track",format:"album-track",policyKey:"standard"}]};
  let requestId:string;
  return {
    admit() {
      const next = repo.itemJobs.request(user.id,"album",work);
      requestId = next.requestId;
      return next.acquisitionId!;
    },
    withdraw:()=>repo.itemJobs.change(requestId,user.id,"withdraw"),
  };
}

for (const family of ["book","movie","tv","unscoped","registered"]) {
  test(family+" withdrawal cancels the acquisition and prevents another claim after restart", () => {
    using db = openDatabase(":memory:");
    const repo = testStores(db);
    const {admit,withdraw} = request(repo,family);
    const acquisition = admit()!;
    expect(admit()).toEqual(acquisition);
    const id = "acquisition:" + acquisition;
    const receipt = repo.jobs.acquisitionReceipt(acquisition);
    expect(repo.jobs.getJobStatus(receipt)).toBe("queued");
    withdraw();
    const restarted = testStores(db);
    expect(restarted.jobs.getJobStatus(receipt)).toBe("cancelled");
    expect(claimOperation(restarted.operations, acquisitionWork.kind, { ...acquisitionWork, id: id })).toBeNull();
    expect(db.query("SELECT id,status FROM lifecycle_acquisitions").values()).toEqual([[acquisition,"cancelled"]]);
    expect(db.query("SELECT id FROM lifecycle_demands WHERE withdrawn_at IS NULL").all()).toEqual([]);
    expect(db.query("SELECT id FROM lifecycle_transfers").all()).toEqual([]);
  });
}
