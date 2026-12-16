import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { initializeApplication } from "../../src/db";
import { convertAndStart, offlineDatabase } from "../fixtures/offline-lifecycle";
import { AttemptStore } from "@podible/lifecycle/store";
import { BooksRepo } from "../../src/repo";
import { queueTvAcquisition, queueTvPackFallback } from "../../src/tv/acquisition-input";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { pauseIfUnneeded, recheckDownload } from "../../src/media/transfer-controls";
import { queueMovieAcquisition } from "../../src/movies/service";
import { triggerAutoAcquire } from "../../src/library/service";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";
import { previousPublications } from "../fixtures/previous-publications";

function setup(db: Database) {
  initializeApplication(db);
  const repo = new BooksRepo(db);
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
      ? queueMovieAcquisition(repo, movie.targetId, "initial").acquisition.id
      : queueTvAcquisition(repo, tv.requestId, "initial", tv.episodeIds).acquisition.id;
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
    if (kind === "movie") {
      repo.movies.withdrawRequest(movie.requestId);
      await pauseIfUnneeded(client, { ...binding, records: repo.movies });
      expect(effects).toEqual(["recheck"]);
      join = false;
      db.exec("DELETE FROM lifecycle_acquisition_transfers WHERE acquisition_id='another'");
      await pauseIfUnneeded(client, { ...binding, records: repo.movies });
      expect(effects).toEqual(["recheck","pause"]);
      const other = repo.identity.upsertUser({ provider: "local", providerUserId: "2", username: "second", isAdmin: false });
      const renewed = repo.movies.request(other.id, fixtureMovie, policy);
      db.run("DELETE FROM lifecycle_request_items WHERE id=?", ["movie:" + renewed.requestId]);
      await pauseIfUnneeded(client, { ...binding, records: repo.movies });
      expect(effects).toEqual(["recheck","pause"]);
    }
    join = false;
    db.exec("DELETE FROM lifecycle_acquisition_transfers");
    await expect(recheckDownload(client, claim)).rejects.toThrow("exclusively owned");
  });
}

test("movie enqueue sees its attempt and rolls back the key, attempt and events together", () => {
  using db = new Database(":memory:");
  const { repo, user } = setup(db);
  const { targetId } = repo.movies.request(user.id, fixtureMovie, policy);
  expect(() => repo.movies.startAcquisition(targetId, "recovery", id => {
    expect(repo.movies.acquisition(id)).toMatchObject({ target_id: targetId, reason: "recovery", job_id: null });
    expect(db.query("SELECT * FROM lifecycle_acquisition_items").values()).toEqual([[`movie:${id}`, `movie:${targetId}`, 1]]);
    throw new Error("abort enqueue");
  })).toThrow("abort enqueue");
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
  const first = queueMovieAcquisition(repo,movie.targetId,"initial").acquisition;
  expect(queueMovieAcquisition(repo,movie.targetId,"initial")).toMatchObject({shared:true,acquisition:{id:first.id}});
  repo.markJobCancelled(first.job_id!);
  const next = queueMovieAcquisition(repo,movie.targetId,"recovery").acquisition;
  expect(next.id).not.toBe(first.id);
  const pack = queueTvAcquisition(repo,tv.requestId,"initial",tv.episodeIds).acquisition;
  expect(queueTvAcquisition(repo,tv.requestId,"recovery",tv.episodeIds)).toMatchObject({shared:true,acquisition:{id:pack.id}});
  expect(repo.activityReads.movieAcquisitions([next.job_id!])).toMatchObject([{id:next.id,latest:1}]);
  expect(repo.activityReads.tvAcquisitions([pack.job_id!])).toMatchObject([{id:pack.id,latest:1}]);
  expect(repo.tv.showAcquisitions(repo.tv.target(tv.targetId)!.entry_id)).toEqual([pack]);
  withdrawMediaRequest(repo,"movies",movie.requestId);
  withdrawMediaRequest(repo,"tv",tv.requestId);
  expect(repo.getJobStatus(next.job_id!)).toBe("cancelled");
  expect(repo.getJobStatus(pack.job_id!)).toBe("cancelled");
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
  queueMovieAcquisition(repo,targetId,"initial");
  const tv = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
  queueTvAcquisition(repo,tv.requestId,"initial",tv.episodeIds);
  const book = repo.catalog.createBook({title:"Atlas",author:"A",addedByUserId:user.id});
  triggerAutoAcquire(repo,book.id,["audio"]);
  const jobs = () => db.query("SELECT id FROM jobs ORDER BY id").values();
  const before = jobs();
  db.exec(damage);
  expect(() => queueMovieAcquisition(repo,targetId,"initial")).toThrow(/execution link/);
  expect(() => queueTvAcquisition(repo,tv.requestId,"initial",tv.episodeIds)).toThrow(/execution link/);
  expect(() => triggerAutoAcquire(repo,book.id,["audio"])).toThrow(/execution link/);
  expect(() => new BooksRepo(db)).toThrow(/Unconverted jobs/);
  expect(jobs()).toEqual(before);
});

test("a live movie job without its reserved item cannot absorb or duplicate a request", () => {
  using db = new Database(":memory:");
  const {repo,user} = setup(db);
  const {targetId} = repo.movies.request(user.id,fixtureMovie,policy);
  const {acquisition} = queueMovieAcquisition(repo,targetId,"initial");
  db.run("UPDATE lifecycle_acquisition_items SET reserved=0 WHERE acquisition_id=?",["movie:" + acquisition.id]);
  expect(() => queueMovieAcquisition(repo,targetId,"recovery")).toThrow(/reservation/);
  expect(repo.movies.acquisitions(targetId)).toEqual([acquisition]);
});

for (const damage of ["reservation","viewer"]) test("TV withdrawal rolls back on missing " + damage, () => {
  using db = new Database(":memory:");
  const {repo,user} = setup(db);
  const owner = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
  const {acquisition} = queueTvAcquisition(repo,owner.requestId,"initial",owner.episodeIds);
  if (damage === "reservation") db.run("UPDATE lifecycle_acquisition_items SET reserved=0");
  else {
    const other = repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other"});
    const viewer = repo.tv.request(other.id,fixtureTvEntry(),policy,["tvdb:7001"]);
    db.run("DELETE FROM tv_request_keys WHERE id=?",[viewer.requestId]);
  }
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(() => withdrawMediaRequest(repo,"tv",owner.requestId)).toThrow(/reservation/);
  expect(repo.tv.requestById(owner.requestId)?.withdrawn_at).toBeNull();
  expect(repo.getJobStatus(acquisition.job_id!)).toBe("queued");
});

test("one lost episode of another viewer's request cannot authorize withdrawal", () => {
  using db = new Database(":memory:");
  const {repo,user} = setup(db);
  const owner = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
  const {acquisition} = queueTvAcquisition(repo,owner.requestId,"initial",owner.episodeIds);
  const other = repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other"});
  const viewer = repo.tv.request(other.id,fixtureTvEntry(),policy,["tvdb:7001","tvdb:7002"]);
  expect(db.run("DELETE FROM lifecycle_request_items WHERE id=? AND item_id=?",
    ["tv:"+viewer.requestId,"tv:"+owner.targetId+":"+owner.episodeIds[0]]).changes).toBe(1);
  expect(() => withdrawMediaRequest(repo,"tv",owner.requestId)).toThrow(/authorization/);
  expect(repo.tv.requestById(owner.requestId)?.withdrawn_at).toBeNull();
  expect(repo.getJobStatus(acquisition.job_id!)).toBe("queued");
});

for (const damage of ["membership","reservation","transfer"] as const)
  test("revision 19 cannot certify an incomplete " + damage, () => {
    using db = new Database(":memory:");
    const {repo,user} = setup(db);
    const other = repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other"});
    const owner = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
    const viewer = repo.tv.request(other.id,fixtureTvEntry(),policy,["tvdb:7001","tvdb:7002"]);
    const ids = damage === "reservation" ? viewer.episodeIds : owner.episodeIds;
    const {acquisition} = queueTvAcquisition(repo,damage === "reservation" ? viewer.requestId : owner.requestId,"initial",ids);
    const transfer = repo.tv.bindDownload(acquisition.id,{clientId:"fixture",nativeId:"a".repeat(40)},
      {rootId:"tv",relativePath:"download"},"offer");
    if (damage === "membership") {
      db.run("DELETE FROM lifecycle_request_items WHERE id=? AND item_id=?",
        ["tv:"+viewer.requestId,"tv:"+owner.targetId+":"+owner.episodeIds[0]]);
      db.exec("DELETE FROM lifecycle_events WHERE event='requested'");
    } else if (damage === "reservation") {
      expect(db.run("DELETE FROM lifecycle_acquisition_items WHERE item_id=?",
        ["tv:"+owner.targetId+":"+viewer.episodeIds[1]]).changes).toBe(1);
    } else {
      withdrawMediaRequest(repo,"tv",viewer.requestId);
      db.exec("ALTER TABLE lifecycle_transfers DROP COLUMN consumer_manifest");
    }
    db.exec(`ALTER TABLE lifecycle_acquisitions DROP COLUMN authority;
      ALTER TABLE lifecycle_acquisitions DROP COLUMN reservation_manifest;
      UPDATE lifecycle_installation SET revision=19`);
    initializeApplication(db);
    if (damage === "reservation") {
      expect(() => repo.tv.decision(acquisition.id,{batchEpisodeIds:owner.episodeIds})).toThrow(/authorization/);
    } else {
      withdrawMediaRequest(repo,"tv",owner.requestId);
      expect(repo.getJobStatus(acquisition.job_id!)).toBe(damage === "membership" ? "queued" : "cancelled");
      expect(repo.tv.canPauseWithdrawnDownload(transfer)).toBe(false);
    }
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  });

test("a stalled pack fallback only reserves the remainder after another viewer takes one episode", () => {
  using db = new Database(":memory:");
  const {repo,user} = setup(db);
  const other = repo.identity.upsertUser({provider:"local",providerUserId:"other",username:"other"});
  const one = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001"]);
  const both = repo.tv.request(other.id,fixtureTvEntry(),policy,["tvdb:7001","tvdb:7002"]);
  const first = queueTvAcquisition(repo,one.requestId,"initial",one.episodeIds).acquisition;
  const stalled = [{key:"fixture",hash:"a".repeat(40)}];
  queueTvPackFallback(repo,both.requestId,both.episodeIds,stalled);
  const jobs = repo.tv.acquisitions(both.targetId);
  expect(jobs).toHaveLength(2);
  const second = jobs.find(a => a.id !== first.id)!;
  expect(JSON.parse(second.decision_json!)).toEqual({batchEpisodeIds:[both.episodeIds[1]],stalledPacks:stalled});
  expect(repo.tv.allocate(both.targetId,both.requestId,both.episodeIds)).toEqual({joined:[second,first],needed:[]});
  expect(repo.tv.requestHistory(jobs,repo.tv.requestById(one.requestId)!)).toEqual([first]);
  expect(repo.tv.requestHistory(jobs,repo.tv.requestById(both.requestId)!)).toEqual([second,first]);
  withdrawMediaRequest(repo,"tv",one.requestId);
  expect(repo.getJobStatus(first.job_id!)).toBe("queued");
  withdrawMediaRequest(repo,"tv",both.requestId);
  expect(repo.tv.openJobs(both.targetId)).toEqual([]);
});

function historicalRequests(db: Database) {
  const entry = fixtureTvEntry();
  db.run("INSERT INTO tv_entries VALUES(1,?,?,'then')", [entry.key, JSON.stringify(entry)]);
  db.run("INSERT INTO tv_targets VALUES(1,1,'policy',?,0,'then')", [JSON.stringify(policy)]);
  for (const id of [1, 2]) {
    const episode = entry.episodes[id]!;
    db.run("INSERT INTO tv_episodes VALUES(?,?,?,'then')", [id, episode.key, JSON.stringify(episode)]);
    db.run("INSERT INTO tv_entry_episodes VALUES(1,?)", [id]);
  }
  for (const id of [1, 2, 3]) {
    db.run(`INSERT INTO users(id,provider,provider_user_id,username,created_at,updated_at)
      VALUES(?,'local',?,?,'then','then')`, [id, String(id), "viewer-" + id]);
    db.run("INSERT INTO tv_requests VALUES(?,?,1,?,NULL,'then')", [id, id, id === 3 ? "second" : "both"]);
    if (id !== 3) db.run("INSERT INTO tv_request_episodes VALUES(?,1,1)", [id]);
    db.run("INSERT INTO tv_request_episodes VALUES(?,1,2)", [id]);
    db.run("INSERT INTO jobs(id,type,payload_json,created_at) VALUES(?,'tv_acquire',?,'then')",
      [id, JSON.stringify({ acquisitionId: id })]);
    const run = "job:tv_acquire:" + id + ":0";
    db.run("INSERT INTO job_executions(job_id,run_id) VALUES(?,?)", [id, run]);
    db.run(`INSERT INTO operations(id,kind,stage,input_json,status,due_ms,updated_ms)
      VALUES(?,'tv_acquire','acquire',json_object('v',1,'jobId',?,'generation',0),'ready',0,0)`, [run,id]);
    db.run("INSERT INTO tv_acquisitions VALUES(?,1,?,?,?,?,NULL,'then')",
      [id, id === 3 ? 3 : 1, id === 2 ? "upgrade" : "initial", id,
        id === 3 ? null : JSON.stringify({ batchEpisodeIds: [id] })]);
  }
  convertAndStart(db);
  const repo = new BooksRepo(db);
  return {
    owner: { requestId: 1 }, viewer: { requestId: 2 }, other: { requestId: 3 },
    pack: repo.tv.acquisition(1)!, upgrade: repo.tv.acquisition(2)!, unscoped: repo.tv.acquisition(3)!,
  };
}

function sharedRequests(db: Database) {
  initializeApplication(db);
  const repo = new BooksRepo(db);
  const request = (id:string, episodes = ["tvdb:7001","tvdb:7002"]) => {
    const user = repo.identity.upsertUser({provider:"local",providerUserId:id,username:id});
    return repo.tv.request(user.id,fixtureTvEntry(),policy,episodes);
  };
  const owner = request("owner"), viewer = request("viewer");
  const other = request("other",["tvdb:7002"]);
  const [first,second] = owner.episodeIds;
  const pack = queueTvAcquisition(repo,owner.requestId,"initial",[first!]).acquisition;
  const upgrade = queueTvAcquisition(repo,owner.requestId,"upgrade",[second!]).acquisition;
  const unscoped = queueTvAcquisition(repo,other.requestId).acquisition;
  return { owner, viewer, other, pack, upgrade, unscoped };
}

for (const storage of ["shared","offline conversion","revision 9"]) {
  test(`only the original request can authorize a promotion or unscoped search (${storage})`, () => {
    const offline = storage === "offline conversion";
    using db = offline ? offlineDatabase() : new Database(":memory:");
    const { owner, viewer, other, pack, upgrade, unscoped } = offline ? historicalRequests(db) : sharedRequests(db);
    if (storage === "revision 9") {
      previousPublications(db);
      db.exec(`DROP INDEX lifecycle_required_request;
        ALTER TABLE lifecycle_acquisitions DROP COLUMN required_request_id;
        UPDATE lifecycle_installation SET revision=9`);
      initializeApplication(db);
      initializeApplication(db);
    }
    expect(db.query(`SELECT name FROM sqlite_schema WHERE name IN
      ('movie_requests','tv_requests','book_requests','tv_request_episodes')`).all()).toEqual([]);
    const next = new BooksRepo(db);
    const authorization = (id:number) => db.query<{required_request_id:string|null},[string]>(
      "SELECT required_request_id FROM lifecycle_acquisitions WHERE id=?").get("tv:" + id)!.required_request_id;
    expect(authorization(pack.id)).toBeNull();
    expect(authorization(upgrade.id)).toBe("tv:" + owner.requestId);
    expect(authorization(unscoped.id)).toBe("tv:" + other.requestId);
    withdrawMediaRequest(next,"tv",owner.requestId);
    expect(next.getJobStatus(pack.job_id!)).toBe("queued");
    expect(next.getJobStatus(upgrade.job_id!)).toBe("cancelled");
    expect(next.getJobStatus(unscoped.job_id!)).toBe("queued");
    withdrawMediaRequest(next,"tv",viewer.requestId);
    expect(next.getJobStatus(pack.job_id!)).toBe("cancelled");
    withdrawMediaRequest(next,"tv",other.requestId);
    expect(next.getJobStatus(unscoped.job_id!)).toBe("cancelled");
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  });
}

test("a revision 6 pack retains evidence for extra items without reserving them", () => {
  using db = new Database(":memory:");
  const { repo,user } = setup(db);
  const { targetId,requestId,episodeIds } = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001","tvdb:7002"]);
  const { acquisition } = queueTvAcquisition(repo,requestId,"initial",[episodeIds[0]!]);
  const attempt = "tv:" + acquisition.id;
  const extra = "tv:" + targetId + ":" + episodeIds[1];
  new AttemptStore(db).cover(attempt,[extra],"evidence");
  const check = () => {
    expect(repo.tv.reservations(targetId,requestId)).toEqual([{job:acquisition,items:[episodeIds[0]!]}]);
    expect(db.query("SELECT reserved FROM lifecycle_acquisition_items WHERE item_id=?").values(extra)).toEqual([[0]]);
  };
  check();
  previousPublications(db);
  db.exec(`DROP INDEX lifecycle_required_request; ALTER TABLE lifecycle_acquisitions DROP COLUMN required_request_id;
    ALTER TABLE lifecycle_acquisition_items DROP COLUMN reserved; UPDATE lifecycle_installation SET revision=6`);
  initializeApplication(db);
  check();
  expect(queueTvAcquisition(repo,requestId,"initial",[episodeIds[1]!]).shared).toBe(false);
});

test("TV decisions add only proven batch coverage and replay without duplicate events", () => {
  using db = new Database(":memory:");
  const { repo, user } = setup(db);
  const { targetId, requestId, episodeIds } = repo.tv.request(user.id, fixtureTvEntry(), policy, ["tvdb:7001", "tvdb:7002"]);
  const { acquisition } = queueTvAcquisition(repo, requestId);
  const { id } = acquisition;
  expect(db.query("SELECT acquisition_id FROM jobs WHERE id=?").values(acquisition.job_id!)).toEqual([["tv:" + id]]);
  expect(db.query("SELECT 1 FROM pragma_table_info('tv_attempt_keys') WHERE name='job_id'").get()).toBeNull();
  expect(acquisition.request_id).toBe(requestId);
  expect(repo.getJob(acquisition.job_id!)).toMatchObject({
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
