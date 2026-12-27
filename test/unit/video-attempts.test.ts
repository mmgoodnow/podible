import { storedTvAttempt } from "../fixtures/jobs";
import { forBookAdmission, forMovieAdmission, forScreenWithdrawal } from "../fixtures/inputs";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { pauseIfUnneeded, recheckDownload } from "../../src/media/transfer-controls";
import { queueMovieAcquisition } from "../../src/movies/service";
import { admitBookFormats } from "../../src/library/service";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";

function setup(db: Database) {
  initializeApplication(db);
  const repo = testStores(db);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "1", username: "viewer", isAdmin: false });
  return { repo, user };
}

for (const kind of ["movie", "tv"] as const) {
  test(kind + " controls require a live, exclusive link even after client inspection", async () => {
    using db = new Database(":memory:");
    const { repo, user } = setup(db);
    const movie = repo.movies.request(user.id, fixtureMovie, policy);
    const tv = repo.tv.request(user.id, fixtureTvEntry(), policy, ["tvdb:7001"]);
    const acquisitionId = kind === "movie"
      ? queueMovieAcquisition(forMovieAdmission(repo), movie.targetId, "initial").acquisition.id
      : repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "initial", episodes: tv.episodeIds }).primary!.acquisition.key!;
    const records = kind === "movie" ? repo.movies : repo.tv;
    const ref = { clientId: "fixture", nativeId: "a".repeat(40) };
    const location = { rootId: kind, relativePath: "download" };
    const downloadId = records.bindDownload(acquisitionId, ref, location, "offer");
    const binding = { ref, location, downloadId, owner: kind === "movie" ? "Podible Movies" : "Podible TV", assertActive() {} };
    const claim = { ...binding, records, acquisitionId };
    const observed = { ref, location, state: "downloading" as const, complete: false, bytesDone: 10,
      sizeBytes: 100, downloadBytesPerSecond: 0, message: null, observedAt: new Date().toISOString() };
    const effects: string[] = [];
    let join = false;
    const client = {
      id: ref.clientId,
      async inspect() {
        if (join) db.run("INSERT OR IGNORE INTO lifecycle_acquisition_transfers VALUES('another',?)", ["torrent:" + downloadId]);
        return observed;
      },
      async quiesce() { effects.push("pause"); },
      async recheck() { effects.push("recheck"); },
    };
    await recheckDownload(client, claim);
    expect(effects).toEqual(["recheck"]);
    db.exec("INSERT INTO lifecycle_files VALUES('seed','file',100)");
    db.run("INSERT INTO lifecycle_seed_files(transfer_id,file_id,acquisition_id) VALUES(?,'seed',NULL)", ["torrent:" + downloadId]);
    await expect(recheckDownload(client, claim)).rejects.toThrow("exclusively owned");
    db.exec("DELETE FROM lifecycle_seed_files");
    db.exec("INSERT INTO lifecycle_acquisitions(id,reason,status,created_at) VALUES('another','test','open','now')");
    join = true;
    await pauseIfUnneeded(client, { ...claim, observed });
    expect(effects).toEqual(["recheck"]);
    await expect(recheckDownload(client, claim)).rejects.toThrow("exclusively owned");
    join = false;
    db.exec("DELETE FROM lifecycle_acquisition_transfers");
    await expect(recheckDownload(client, claim)).rejects.toThrow("exclusively owned");
  });
}

test("raw video jobs cannot bypass admission", () => {
  using db = new Database(":memory:");
  const { repo } = setup(db);
  for (const type of ["movie_acquire", "tv_acquire"] as const)
    expect(() => repo.jobs.createJob({ type, payload: { acquisitionId: 1 } })).toThrow("require admission");
  expect(db.query("SELECT * FROM jobs").all()).toEqual([]);
  expect(db.query("SELECT * FROM job_executions").all()).toEqual([]);
});

test("movie enqueue sees its attempt and rolls back the key, attempt and events together", () => {
  using db = new Database(":memory:");
  const { repo, user } = setup(db);
  const { targetId } = repo.movies.request(user.id, fixtureMovie, policy);
  db.run(`CREATE TEMP TRIGGER verify_reservation BEFORE INSERT ON jobs WHEN NEW.type='movie_acquire'
    BEGIN
      SELECT CASE WHEN (SELECT COUNT(*) FROM lifecycle_acquisition_items)=1 AND EXISTS (
        SELECT 1 FROM movie_attempt_keys k JOIN lifecycle_acquisitions a ON a.id='movie:'||k.id
        JOIN lifecycle_acquisition_items i ON i.acquisition_id=a.id
        WHERE k.id=NEW.payload_json ->> '$.acquisitionId' AND k.target_id=${targetId}
          AND a.reason='recovery' AND i.item_id='movie:'||k.target_id AND i.reserved=1
          AND NOT EXISTS (SELECT 1 FROM jobs WHERE acquisition_id=a.id)
      ) THEN RAISE(ABORT,'abort enqueue') ELSE RAISE(ABORT,'invalid reservation') END;
    END`);
  expect(() => queueMovieAcquisition(forMovieAdmission(repo), targetId, "recovery")).toThrow("abort enqueue");
  expect(db.query("SELECT * FROM movie_attempt_keys").all()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_acquisitions").all()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_acquisition_items").all()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_events WHERE event='recovery'").all()).toEqual([]);
});

test("admission and withdrawal use live shared attempts without old history views", () => {
  using db = new Database(":memory:");
  const {repo,user} = setup(db);
  const movie = repo.movies.request(user.id,fixtureMovie,policy);
  const tv = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001","tvdb:7002"]);
  expect(db.query("SELECT name FROM sqlite_schema WHERE name IN ('movie_acquisitions','tv_acquisitions')").all()).toEqual([]);
  const first = queueMovieAcquisition(forMovieAdmission(repo),movie.targetId,"initial").acquisition;
  expect(queueMovieAcquisition(forMovieAdmission(repo),movie.targetId,"initial")).toMatchObject({shared:true,acquisition:{id:first.id}});
  repo.jobs.markJobCancelled(first.job_id!);
  const next = queueMovieAcquisition(forMovieAdmission(repo),movie.targetId,"recovery").acquisition;
  expect(next.id).not.toBe(first.id);
  const pack = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "initial", episodes: tv.episodeIds }).primary!).acquisition;
  expect(storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "recovery", episodes: tv.episodeIds }).primary!)).toMatchObject({shared:true,acquisition:{id:pack.id}});
  expect(repo.activityReads.movieAcquisitions([next.job_id!])).toMatchObject([{id:next.id,latest:1}]);
  expect(repo.activityReads.tvAcquisitions([pack.job_id!])).toMatchObject([{id:pack.id,latest:1}]);
  expect(repo.tv.showAcquisitions(repo.tv.target(tv.targetId)!.entry_id)).toEqual([pack]);
  withdrawMediaRequest(forScreenWithdrawal(repo),"movies",movie.requestId);
  withdrawMediaRequest(forScreenWithdrawal(repo),"tv",tv.requestId);
  expect(repo.jobs.getJobStatus(next.job_id!)).toBe("cancelled");
  expect(repo.jobs.getJobStatus(pack.job_id!)).toBe("cancelled");
  expect(db.query("SELECT id FROM lifecycle_acquisitions WHERE status='open'").all()).toEqual([]);
});

for (const damage of [
  "DELETE FROM job_executions",
  "UPDATE operations SET input_json='{}'",
  "UPDATE jobs SET execution_generation=execution_generation+1",
]) test("admission fails closed on a broken operation link: " + damage, () => {
  using db = new Database(":memory:");
  const {repo,user} = setup(db);
  const {targetId} = repo.movies.request(user.id,fixtureMovie,policy);
  queueMovieAcquisition(forMovieAdmission(repo),targetId,"initial");
  const tv = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
  repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "initial", episodes: tv.episodeIds });
  const book = repo.catalog.createBook({title:"Atlas",author:"A",addedByUserId:user.id});
  admitBookFormats(forBookAdmission(repo),book.id,["audio"]);
  const jobs = () => db.query("SELECT id FROM jobs ORDER BY id").values();
  const before = jobs();
  db.exec(damage);
  expect(() => queueMovieAcquisition(forMovieAdmission(repo),targetId,"initial")).toThrow(/execution link/);
  expect(() => repo.jobs.admit({ kind: "tv", requestId: tv.requestId, reason: "initial", episodes: tv.episodeIds })).toThrow(/execution link/);
  expect(() => admitBookFormats(forBookAdmission(repo),book.id,["audio"]).jobId).toThrow(/execution link/);
  expect(() => testStores(db)).toThrow(/Unconverted jobs/);
  expect(jobs()).toEqual(before);
});

test("a live movie job without its reserved item cannot absorb or duplicate a request", () => {
  using db = new Database(":memory:");
  const {repo,user} = setup(db);
  const {targetId} = repo.movies.request(user.id,fixtureMovie,policy);
  const {acquisition} = queueMovieAcquisition(forMovieAdmission(repo),targetId,"initial");
  db.run("UPDATE lifecycle_acquisition_items SET reserved=0 WHERE acquisition_id=?",["movie:" + acquisition.id]);
  expect(() => queueMovieAcquisition(forMovieAdmission(repo),targetId,"recovery")).toThrow(/reservation/);
  expect(repo.movies.acquisitions(targetId)).toEqual([acquisition]);
});

for (const damage of ["reservation","viewer"]) test("TV withdrawal rolls back on missing " + damage, () => {
  using db = new Database(":memory:");
  const {repo,user} = setup(db);
  const owner = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
  const {acquisition} = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: owner.requestId, reason: "initial", episodes: owner.episodeIds }).primary!);
  if (damage === "reservation") db.run("UPDATE lifecycle_acquisition_items SET reserved=0");
  else {
    const other = repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other"});
    const viewer = repo.tv.request(other.id,fixtureTvEntry(),policy,["tvdb:7001"]);
    db.run("DELETE FROM tv_request_keys WHERE id=?",[viewer.requestId]);
  }
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(() => withdrawMediaRequest(forScreenWithdrawal(repo),"tv",owner.requestId)).toThrow(/reservation/);
  expect(repo.tv.requestById(owner.requestId)?.withdrawn_at).toBeNull();
  expect(repo.jobs.getJobStatus(acquisition.job_id!)).toBe("queued");
});

test("one lost episode of another viewer's request cannot authorize withdrawal", () => {
  using db = new Database(":memory:");
  const {repo,user} = setup(db);
  const owner = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
  const {acquisition} = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: owner.requestId, reason: "initial", episodes: owner.episodeIds }).primary!);
  const other = repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other"});
  const viewer = repo.tv.request(other.id,fixtureTvEntry(),policy,["tvdb:7001","tvdb:7002"]);
  expect(db.run("DELETE FROM lifecycle_request_items WHERE id=? AND item_id=?",
    ["tv:"+viewer.requestId,"tv:"+owner.targetId+":"+owner.episodeIds[0]]).changes).toBe(1);
  expect(() => withdrawMediaRequest(forScreenWithdrawal(repo),"tv",owner.requestId)).toThrow(/authorization/);
  expect(repo.tv.requestById(owner.requestId)?.withdrawn_at).toBeNull();
  expect(repo.jobs.getJobStatus(acquisition.job_id!)).toBe("queued");
});

test("a stalled pack fallback only reserves the remainder after another viewer takes one episode", () => {
  using db = new Database(":memory:");
  const {repo,user} = setup(db);
  const other = repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other"});
  const one = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
  const both = repo.tv.request(other.id,fixtureTvEntry(),policy,["tvdb:7001","tvdb:7002"]);
  const first = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: one.requestId, reason: "initial", episodes: one.episodeIds }).primary!).acquisition;
  const stalled = [{key:"fixture",hash:"a".repeat(40)}];
  repo.jobs.admit({ kind: "tv", requestId: both.requestId, reason: "recovery", episodes: both.episodeIds, decision: { stalledPacks: stalled } });
  const jobs = repo.tv.acquisitions(both.targetId);
  expect(jobs).toHaveLength(2);
  const second = jobs.find(a => a.id !== first.id)!;
  expect(JSON.parse(second.decision_json!)).toEqual({batchEpisodeIds:[both.episodeIds[1]],stalledPacks:stalled});
  expect(repo.tv.allocate(both.targetId,both.requestId,both.episodeIds)).toEqual({joined:[second,first],needed:[]});
  expect(repo.tv.requestHistory(jobs,repo.tv.requestById(one.requestId)!)).toEqual([first]);
  expect(repo.tv.requestHistory(jobs,repo.tv.requestById(both.requestId)!)).toEqual([second,first]);
  withdrawMediaRequest(forScreenWithdrawal(repo),"tv",one.requestId);
  expect(repo.jobs.getJobStatus(first.job_id!)).toBe("queued");
  withdrawMediaRequest(forScreenWithdrawal(repo),"tv",both.requestId);
  expect(repo.tv.openJobs(both.targetId)).toEqual([]);
});

function sharedRequests(db: Database) {
  initializeApplication(db);
  const repo = testStores(db);
  const request = (id:string, episodes = ["tvdb:7001","tvdb:7002"]) => {
    const user = repo.identity.upsertUser({provider:"local",providerUserId:id,username:id});
    return repo.tv.request(user.id,fixtureTvEntry(),policy,episodes);
  };
  const owner = request("owner"), viewer = request("viewer");
  const other = request("other",["tvdb:7002"]);
  const [first,second] = owner.episodeIds;
  const pack = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: owner.requestId, reason: "initial", episodes: [first!] }).primary!).acquisition;
  const upgrade = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: owner.requestId, reason: "upgrade", episodes: [second!] }).primary!).acquisition;
  const unscoped = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: other.requestId, reason: "initial" }).primary!).acquisition;
  return { owner, viewer, other, pack, upgrade, unscoped };
}

test("only the original request can authorize a promotion or unscoped search", () => {
  using db = new Database(":memory:");
  const { owner, viewer, other, pack, upgrade, unscoped } = sharedRequests(db);
  expect(db.query(`SELECT name FROM sqlite_schema WHERE name IN
    ('movie_requests','tv_requests','book_requests','tv_request_episodes')`).all()).toEqual([]);
  const next = testStores(db);
  const authorization = (id:number) => db.query<{required_request_id:string|null},[string]>(
    "SELECT required_request_id FROM lifecycle_acquisitions WHERE id=?").get("tv:" + id)!.required_request_id;
  expect(authorization(pack.id)).toBeNull();
  expect(authorization(upgrade.id)).toBe("tv:" + owner.requestId);
  expect(authorization(unscoped.id)).toBe("tv:" + other.requestId);
  withdrawMediaRequest(forScreenWithdrawal(next),"tv",owner.requestId);
  expect(next.jobs.getJobStatus(pack.job_id!)).toBe("queued");
  expect(next.jobs.getJobStatus(upgrade.job_id!)).toBe("cancelled");
  expect(next.jobs.getJobStatus(unscoped.job_id!)).toBe("queued");
  withdrawMediaRequest(forScreenWithdrawal(next),"tv",viewer.requestId);
  expect(next.jobs.getJobStatus(pack.job_id!)).toBe("cancelled");
  withdrawMediaRequest(forScreenWithdrawal(next),"tv",other.requestId);
  expect(next.jobs.getJobStatus(unscoped.job_id!)).toBe("cancelled");
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("TV decisions add only proven batch coverage and replay without duplicate events", () => {
  using db = new Database(":memory:");
  const { repo, user } = setup(db);
  const { targetId, requestId, episodeIds } = repo.tv.request(user.id, fixtureTvEntry(), policy, ["tvdb:7001", "tvdb:7002"]);
  const { acquisition } = storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId, reason: "initial" }).primary!);
  const { id } = acquisition;
  expect(db.query("SELECT acquisition_id FROM jobs WHERE id=?").values(acquisition.job_id!)).toEqual([["tv:" + id]]);
  expect(db.query("SELECT 1 FROM pragma_table_info('tv_attempt_keys') WHERE name='job_id'").get()).toBeNull();
  expect(acquisition.request_id).toBe(requestId);
  expect(repo.jobs.getJob(acquisition.job_id!)).toMatchObject({
    type: "tv_acquire", payload_json: JSON.stringify({ acquisitionId: id }),
  });
  const coverage = () => db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id=?").values(`tv:${id}`);
  repo.tv.decision(id, { selection: { title: "Season pack" } });
  expect(coverage()).toEqual([]);
  const batch = { batchEpisodeIds: [episodeIds[0]!] };
  repo.tv.decision(id, batch);
  repo.tv.decision(id, batch);
  expect(() => repo.tv.decision(id, { batchEpisodeIds: [episodeIds[1]!, 99999] })).toThrow();
  expect(repo.tv.acquisition(id)?.decision_json).toBe(JSON.stringify(batch));
  expect(coverage()).toEqual([[`tv:${targetId}:${episodeIds[0]}`]]);
  repo.tv.finishAcquisition(id);
  repo.tv.finishAcquisition(id);
  expect(db.query("SELECT event FROM lifecycle_events WHERE reference=? AND event IN ('initial','finished') ORDER BY sequence")
    .values(`tv:${id}`)).toEqual([["initial"], ["finished"]]);
});
