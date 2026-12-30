import { pendingVideo, storeVideo, stageVideo, publishVideo, clearVideo } from "../fixtures/video-state";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import type { Database } from "bun:sqlite";
import { expect, spyOn, test } from "bun:test";
import * as database from "@podible/database";
import { AttemptStore, VersionStore } from "@podible/lifecycle/store";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { openDatabase } from "../../src/db";
import { DemandStore } from "@podible/lifecycle/store";
import { videoTarget, videoAttempt } from "../fixtures/current-inventory";
import { versionHistory } from "../../src/db/lifecycle/video-versions";
import { publishVideoBatch } from "../../src/db/lifecycle/publications";
import { assertPublicationLinks } from "../../src/db/lifecycle/publication-reads";
import { assertRetentionMembership } from "../../src/db/retention-relations";
import { FileInventory } from "../../src/media/file-inventory";
import { MovieRepo } from "../../src/movies/repo";
import { TvRepo } from "../../src/tv/repo";
import { drainBlocker } from "../../src/runtime/drain-blocker";

const facts = {
  identityVerified: true, cut: null, source: null, width: null, height: null, videoCodec: null,
  dynamicRange: null, audioLanguages: [], proper: null,
};
const movieFacts = { ...facts, source: "web" as const, width: 1280, height: 720, videoCodec: "h264" };
const file = (id: string) => ({ id, relativePath: id + ".mkv", sizeBytes: 100, probe: {} });
const pack = [
  { ...file("double"), episodeIds: [11, 12] },
  { ...file("part-two"), episodeIds: [12] },
];

function fixture() {
  const db = openDatabase(":memory:");
  db.exec(`
    INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(2,42,'{}','then');
    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(7,'show','{}','then');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at)
      VALUES(11,'one','{}','then'),(12,'two','{}','then');
    INSERT INTO tv_entry_episodes VALUES(7,11),(7,12);
  `);
  videoTarget(db,"movie",2,3,"hd");
  videoTarget(db,"movie",2,4,"sd",{ ...defaultVideoQualityPolicy, tiers: [{ source:"web",resolution:720 }] });
  videoTarget(db,"tv",7,8,"hd");
  for (const [kind,target] of [["movie",3],["tv",8]] as const) {
    videoAttempt(db,kind,target,5);
    videoAttempt(db,kind,target,6,"upgrade");
  }
  return db;
}

function start(db: Database) {
  return {
    movies: new MovieRepo(db, () => {}),
    tv: new TvRepo(db, () => {}),
  };
}

test("shared movie files and overlapping TV coverage survive partial publication without version views", () => {
  using db = fixture();
  const { movies, tv } = start(db);
  const movie = storeVideo(movies, 5,movieFacts,[file("film")]);
  const show = storeVideo(tv, 5,facts,pack);
  publishFixtureMovie(movies,4,movie,0);
  stageVideo(movies, 3,movie);
  stageVideo(tv, 8,show);
  db.transaction(() => new VersionStore(db).publish("tv:8:11","tv:" + show))();
  expect(movies.version(movie)).toEqual({ id: movie, facts: movieFacts, files: [file("film")] });
  expect(tv.version(show)).toEqual({ id: show, entryId: 7, targetId: 8, acquisitionId: 5, facts, files: pack, episodeIds: [11, 12] });
  for (const name of ["movie_versions","tv_versions","movie_version_files","tv_version_files","tv_version_file_episodes"])
    expect(db.query("SELECT type FROM sqlite_schema WHERE name=?").get(name)).toBeNull();
  expect(db.query("SELECT item_id FROM lifecycle_version_files WHERE file_id='managed:film' ORDER BY 1").values())
    .toEqual([["movie:3"], ["movie:4"]]);
  expect(tv.activeEpisodes(8)).toEqual([{ episode_id: 11, version_id: show }]);
  expect(VersionStore.batch(db,"tv:8","tv:" + show)?.items.sort()).toEqual(["tv:8:11","tv:8:12"]);
  expect(db.query("SELECT item_id FROM lifecycle_publications WHERE status='staged' ORDER BY 1").values())
    .toEqual([["movie:3"], ["tv:8:11"], ["tv:8:12"]]);
  expect(storeVideo(movies, 6, facts, [file("upgrade")])).toBeGreaterThan(movie);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("recording evidence is required for publication and reuse, not ownership by the destination policy", () => {
  using db = fixture();
  const { movies, tv } = start(db);
  const movie = storeVideo(movies, 5,movieFacts,[file("film")]);
  const show = storeVideo(tv, 5,facts,pack);
  publishFixtureMovie(movies, 3, movie, 0);
  const inventory = new FileInventory(db);
  const reusable = () => [
    inventory.hasFiles({media:"movie",targetId:3}),
    inventory.hasFiles({media:"tv",targetId:8}),
  ];
  expect(reusable()).toEqual([true,true]);
  expect(movies.targets().filter(row => row.movie_id === 2 && row.active_version_id !== null && movies.version(row.active_version_id))).toHaveLength(1);
  for (const [movieSource,tvSource] of [[null,null],["tv:6","movie:6"],["movie:6","tv:6"]] as const) {
    db.exec("SAVEPOINT damage");
    db.run("UPDATE lifecycle_versions SET acquisition_id=? WHERE id=?",[movieSource,"movie:" + movie]);
    db.run("UPDATE lifecycle_versions SET acquisition_id=? WHERE id=?",[tvSource,"tv:" + show]);
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    expect(movies.version(movie)).toBeNull();
    expect(tv.version(show)).toBeNull();
    expect(movies.targets().filter(row => row.movie_id === 2 && row.active_version_id !== null && movies.version(row.active_version_id))).toEqual([]);
    expect(reusable()).toEqual([false,false]);
    expect(() => stageVideo(movies, 4,movie)).toThrow("Incomplete video recording evidence");
    expect(() => publishVideo(movies, 4,movie,0, {verified:["movie:4"]})).toThrow("Incomplete video recording evidence");
    expect(() => stageVideo(tv, 8,show)).toThrow();
    expect(movies.target(4)?.revision).toBe(0);
    db.exec("ROLLBACK TO damage; RELEASE damage");
  }
  publishFixtureMovie(movies, 4, movie, 0);
  expect(inventory.hasFiles({media:"movie",targetId:4})).toBe(true);
});

test("single-show availability seeks the entry's policies and then only their episodes", () => {
  using db = fixture();
  const { tv } = start(db);
  db.exec(`
    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(9,'other','{}','then');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at) VALUES(13,'other-one','{}','then');
    INSERT INTO tv_entry_episodes VALUES(9,13);
  `);
  videoTarget(db,"tv",9,10,"hd");
  videoAttempt(db,"tv",10,7);
  function publish(target: number, attempt: number, episode: number) {
    const version = storeVideo(tv, attempt,facts,[{...file("episode-" + episode),episodeIds:[episode]}]);
    stageVideo(tv, target,version);
    publishVideo(tv, target,version,0,{verified:[`tv:${target}:${episode}`]});
    clearVideo(tv, target,version);
  }
  publish(10,7,13);
  expect(tv.publishedEpisodeIds(9)).toEqual([13]);
  expect(tv.availableEpisodeCount(7)).toBe(0);
  expect(tv.publishedEpisodeIds(7)).toEqual([]);
  publish(8,5,11);
  using get = spyOn(database, "typedGet");
  using all = spyOn(database, "typedAll");
  expect(tv.availableEpisodeCount(7)).toBe(1);
  expect(tv.publishedEpisodeIds(7)).toEqual([11]);
  const plans = [...get.mock.calls, ...all.mock.calls].flatMap(([connection, query]) => {
    if (connection !== db || !("isRawBuilder" in query) || !query.compile(database.dbSql).sql.includes("lifecycle_tv_items")) return [];
    const plan = database.typedAll(db, database.sql<{ detail: string }>`EXPLAIN QUERY PLAN ${query}`);
    return [plan.map(row => row.detail).join("\n")];
  });
  expect(plans).toHaveLength(2);
  for (const plan of plans) {
    // Only the bound format list may scan. SQLite reports table aliases, not necessarily table names.
    expect(plan).not.toMatch(/^SCAN (?!json_each VIRTUAL TABLE\b)/m);
    expect(plan).toMatch(/^SEARCH k USING .* \(entry_id=\?\)/m);
    // Seek the target's episodes directly, or follow the entry's work and its items to each episode.
    if (!/^SEARCH t USING .* \(target_id=\?\)/m.test(plan)) {
      expect(plan).toMatch(/^SEARCH w USING .* \(id=\?\)[\s\S]*^SEARCH i USING .* \(work_id=\?\)[\s\S]*^SEARCH t USING .* \(item_id=\?\)/m);
    }
  }
});

test("acquisition and policy lookups seek individual versions rather than scanning the family", () => {
  using db = fixture();
  for (const kind of ["movie","tv"] as const) {
    const history = versionHistory(kind);
    for (const query of [
      `SELECT version_id FROM ${history} WHERE acquisition_id=?`,
      `SELECT h.version_id FROM ${history} h JOIN ${kind}_attempt_keys a ON a.id=h.acquisition_id
        WHERE a.target_id=? ORDER BY h.version_id LIMIT 5001`,
    ]) {
      const plan = db.query<{detail:string},[number]>("EXPLAIN QUERY PLAN " + query).all(5);
      expect(plan.map(row => row.detail).join("\n")).toContain("lifecycle_video_version_attempt (acquisition_id=?)");
    }
  }
});

test("losing staged pack members never grants a smaller promotion or clears the cleanup hold", () => {
  using db = fixture();
  const { tv } = start(db);
  const show = storeVideo(tv, 5,facts,[
    {...file("one"),episodeIds:[11]}, {...file("two"),episodeIds:[12]},
  ]);
  stageVideo(tv, 8,show);
  db.run("DELETE FROM lifecycle_publications WHERE item_id='tv:8:12'");
  expect(() => publishVideo(tv, 8,show,0, {verified:["tv:8:11","tv:8:12"]})).toThrow("Incomplete staged publication");
  expect(tv.target(8)?.revision).toBe(0);
  expect(tv.activeEpisodes(8)).toEqual([]);
  db.run("DELETE FROM lifecycle_publications");
  expect(pendingVideo(tv)).toMatchObject([{target_id:8,version_id:show}]);
  expect(() => clearVideo(tv, 8,show)).toThrow("Incomplete staged publication");
  expect(drainBlocker(db)).toBe("publication or cleanup");
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("recording uses shared membership, sources and timestamps without adding demand", () => {
  using db = fixture();
  db.exec("DELETE FROM tv_entry_episodes WHERE episode_id=12");
  const { movies, tv } = start(db);
  db.exec("INSERT INTO tv_entry_episodes VALUES(7,12)");
  const movie = storeVideo(movies, 5, facts, [file("film")]);
  const show = storeVideo(tv, 5, facts, pack);
  expect(movies.version(movie)?.files).toEqual([file("film")]);
  expect(() => storeVideo(movies, 5, facts, [file("other")])).toThrow("UNIQUE");
  expect(() => storeVideo(tv, 5, facts, pack.slice(1))).toThrow("UNIQUE");
  expect(tv.version(show)?.files).toEqual(pack);
  expect(db.query(`SELECT version_id,item_id,file_id,sequence,acquisition_id FROM lifecycle_version_files
    JOIN lifecycle_file_sources USING(version_id,item_id,file_id) ORDER BY 1,2,4`).values()).toEqual([
    ["movie:" + movie, "movie:3", "managed:film", 0, "movie:5"],
    ["tv:" + show, "tv:8:11", "managed:double", 0, "tv:5"],
    ["tv:" + show, "tv:8:12", "managed:double", 0, "tv:5"],
    ["tv:" + show, "tv:8:12", "managed:part-two", 1, "tv:5"],
  ]);
  expect(db.query("SELECT item_id FROM lifecycle_acquisition_items WHERE acquisition_id='tv:5' ORDER BY item_id")
    .values()).toEqual([["tv:8:11"],["tv:8:12"]]);
  expect(db.query("SELECT * FROM lifecycle_request_items").all()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_publications").all()).toEqual([]);
  db.exec("UPDATE lifecycle_versions SET created_at='changed',acquisition_id='movie:6' WHERE acquisition_id='movie:5'");
  expect(db.query("SELECT acquisition_id,created_at FROM lifecycle_versions WHERE id=?").values("movie:" + movie))
    .toEqual([["movie:6", "changed"]]);
  db.transaction(() => new VersionStore(db).remove("tv:" + show))();
  expect(tv.version(show)).toBeNull();
  expect(db.query("SELECT * FROM tv_version_keys").all()).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("two versions can replace a combined file only as a complete, atomic batch", () => {
  using db = fixture();
  const { tv } = start(db);
  videoAttempt(db,"tv",8,7,"upgrade");
  const old = storeVideo(tv,5,facts,[pack[0]!]);
  const first = storeVideo(tv,6,facts,[{...file("first"),episodeIds:[11]}]);
  const second = storeVideo(tv,7,facts,[{...file("second"),episodeIds:[12]}]);
  const publish = (groups: Map<number, string[]>, owner = 6) =>
    db.transaction(() => publishVideoBatch(db,"tv",8,groups,owner))();
  publish(new Map([[old,["tv:8:11","tv:8:12"]]]),5);
  const before = tv.activeEpisodes(8);
  expect(before).toEqual([{episode_id:11,version_id:old},{episode_id:12,version_id:old}]);
  const groups = new Map([[first,["tv:8:11"]]]);
  expect(() => publish(groups)).toThrow("Cannot partially invalidate");
  groups.set(second,["tv:8:12"]);
  expect(() => publish(groups)).toThrow("Missing publication authority");
  expect(tv.activeEpisodes(8)).toEqual(before);
  expect(pendingVideo(tv)).toEqual([]);
  new AttemptStore(db).cover("tv:6",["tv:8:12"],"evidence");
  publish(groups);
  expect(tv.activeEpisodes(8)).toEqual([{episode_id:11,version_id:first},{episode_id:12,version_id:second}]);
});

test("reselecting one episode without a publisher does not give its original pack permission to repair it", () => {
  using db = fixture();
  const { tv } = start(db);
  const id = storeVideo(tv, 5,facts,pack);
  const owners = () => db.query<{item_id:string; publisher_id:string|null}, []>(
    "SELECT item_id,publisher_id FROM lifecycle_publications WHERE status='active' ORDER BY item_id"
  ).all().map(row => [row.item_id,row.publisher_id]);
  stageVideo(tv, 8,id);
  expect(owners()).toEqual([]);
  publishVideo(tv, 8,id,0, {verified:["tv:8:11","tv:8:12"]});
  expect(owners()).toEqual([["tv:8:11","tv:5"],["tv:8:12","tv:5"]]);
  db.transaction(() => new VersionStore(db).publish("tv:8:12","tv:" + id))();
  expect(tv.activeEpisodes(8)).toHaveLength(2);
  expect(owners()).toEqual([["tv:8:11","tv:5"],["tv:8:12",null]]);
});

test("a second policy sharing an episode does not change the recording policy's pack", () => {
  using db = fixture();
  videoTarget(db,"tv",7,9,"sd");
  db.transaction(() => {
    new DemandStore(db).identify("tv:7",{id:"tv:9:11",format:"tv",policyKey:"sd"});
    db.exec("INSERT INTO lifecycle_tv_items(item_id,target_id,entry_id,episode_id) VALUES('tv:9:11',9,7,11)");
  })();
  const { tv } = start(db);
  const id = storeVideo(tv, 5,facts,pack);
  db.transaction(() => new VersionStore(db).share("tv:" + id,"tv:8:11","tv:9:11"))();
  expect(tv.version(id)?.files).toEqual(pack);
  stageVideo(tv, 8,id);
  expect(db.query("SELECT item_id FROM lifecycle_publications ORDER BY 1").values()).toEqual([["tv:8:11"],["tv:8:12"]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("lost pack membership cannot pass staging or promotion with partial coverage", () => {
  using db = fixture();
  const { tv, movies } = start(db);
  const id = storeVideo(tv, 5,facts,pack);
  const movie = storeVideo(movies, 5,facts,[file("film")]);
  db.transaction(() => new VersionStore(db).share("movie:" + movie,"movie:3","movie:4"))();
  db.run("DELETE FROM lifecycle_version_files WHERE item_id='movie:3'");
  expect(() => stageVideo(movies, 3,movie)).toThrow("Incomplete version membership");
  const damage = () => db.run("DELETE FROM lifecycle_version_files WHERE item_id='tv:8:12' AND file_id='managed:double'");
  db.exec("SAVEPOINT before_loss");
  damage();
  expect(() => stageVideo(tv, 8,id)).toThrow("Incomplete version membership");
  db.exec("ROLLBACK TO before_loss; RELEASE before_loss");
  stageVideo(tv, 8,id);
  damage();
  expect(() => publishVideo(tv, 8,id,0, {verified:["tv:8:11","tv:8:12"]})).toThrow("Incomplete version membership");
  expect(tv.activeEpisodes(8)).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test.each(["catalog","inventory","episode"])("a missing %s row cannot turn a pack into a smaller publication or seed", missing => {
  using db = fixture();
  const { tv } = start(db);
  const id = storeVideo(tv, 5,facts,pack);
  const inventory = new FileInventory(db);
  const scope = {media:"tv", targetId:8} as const;
  expect(inventory.files(scope,[100])).toHaveLength(2);
  assertRetentionMembership(db,"tv",[id]);
  stageVideo(tv, 8,id);
  if (missing === "episode") {
    db.run("DELETE FROM lifecycle_tv_items WHERE item_id='tv:8:12'");
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } else if (missing === "catalog") {
    db.exec("DROP TRIGGER delete_managed_file; DELETE FROM managed_content_file_keys WHERE id='part-two'");
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  } else {
    db.exec("PRAGMA foreign_keys=OFF; DELETE FROM lifecycle_files WHERE id='managed:part-two'; PRAGMA foreign_keys=ON");
  }
  expect(inventory.hasFiles(scope)).toBe(false);
  expect(inventory.files(scope,[100])).toEqual([]);
  expect(tv.version(id)).toBeNull();
  expect(() => assertRetentionMembership(db,"tv",[id])).toThrow(/membership is incomplete/);
  expect(() => publishVideo(tv, 8,id,0, {verified:["tv:8:11","tv:8:12"]})).toThrow();
  expect(tv.activeEpisodes(8)).toEqual([]);
  clearVideo(tv, 9,id);
  expect(pendingVideo(tv)).toHaveLength(1);
  clearVideo(tv, 8,id);
  expect(pendingVideo(tv)).toEqual([]);
  expect(() => stageVideo(tv, 8,id)).toThrow();
});

test("a mismatched item policy rolls back staging and direct selection before either becomes visible", () => {
  using db = fixture();
  const { movies, tv } = start(db);
  const film = storeVideo(movies, 5,movieFacts,[file("original")]);
  const show = storeVideo(tv, 5,facts,pack);
  db.run("UPDATE lifecycle_items SET policy_key='other' WHERE id IN ('movie:3','tv:8:12')");
  expect(() => stageVideo(movies, 3,film)).toThrow("Incomplete publication links");
  expect(() => publishVideo(movies, 3,film,0, {verified:["movie:"+3]})).toThrow("Scope changed during publication");
  expect(() => stageVideo(tv, 8,show)).toThrow("Incomplete publication links");
  expect(movies.target(3)?.revision).toBe(0);
  expect(db.query("SELECT * FROM lifecycle_publications").all()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_publication_intents").all()).toEqual([]);
});

test("a hidden active movie cannot be overwritten as an empty slot or block an independent policy", () => {
  using db = fixture();
  const { movies } = start(db);
  const old = storeVideo(movies, 5,movieFacts,[file("original")]);
  const next = storeVideo(movies, 6,movieFacts,[file("upgrade")]);
  publishFixtureMovie(movies, 3, old, 0);
  db.run("DELETE FROM movie_version_keys WHERE id=?",[old]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(movies.target(3)?.active_version_id).toBeNull();
  expect(() => publishVideo(movies, 3,next,1, {verified:["movie:"+3]})).toThrow("Incomplete publication links");
  expect(movies.target(3)?.revision).toBe(1);
  publishFixtureMovie(movies, 4, next, 0);
  expect(db.query("SELECT item_id,version_id FROM lifecycle_publications ORDER BY item_id").values())
    .toEqual([["movie:3","movie:" + old],["movie:4","movie:" + next]]);
});

test("missing active episode identity blocks replacement even when the new pack only covers a visible episode", () => {
  using db = fixture();
  const { tv } = start(db);
  const old = storeVideo(tv, 5,facts,pack);
  const next = storeVideo(tv, 6,facts,[{...file("upgrade"),episodeIds:[11]}]);
  stageVideo(tv, 8,old);
  publishVideo(tv, 8,old,0, {verified:["tv:8:11","tv:8:12"]});
  clearVideo(tv, 8,old);
  assertPublicationLinks(db,"tv",8);
  db.run("DELETE FROM lifecycle_tv_items WHERE item_id='tv:8:12'");
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(tv.activeEpisodes(8)).toEqual([{episode_id:11,version_id:old}]);
  expect(() => tv.publicationViewRows()).toThrow("Incomplete publication links");
  expect(() => stageVideo(tv, 8,next)).toThrow("Incomplete publication links");
  expect(pendingVideo(tv)).toEqual([]);
  expect(tv.target(8)?.revision).toBe(1);
});

test("a lost episode mapping leaves the staged publication intact", () => {
  using db = fixture();
  const { tv } = start(db);
  const id = storeVideo(tv, 5,facts,pack);
  stageVideo(tv, 8,id);
  publishVideo(tv, 8,id,0, {verified:["tv:8:11","tv:8:12"]});
  db.run("DELETE FROM lifecycle_tv_items WHERE target_id=8");
  expect(tv.activeEpisodes(8)).toEqual([]);
  expect(() => assertPublicationLinks(db,"tv",8)).toThrow("Incomplete publication links");
  expect(VersionStore.batch(db,"tv:8","tv:" + id)?.items.sort()).toEqual(["tv:8:11","tv:8:12"]);
  expect(pendingVideo(tv)).toHaveLength(1);
});

test("a failed shared version write rolls back numeric keys, inventory and coverage together", () => {
  using db = fixture();
  const { movies, tv } = start(db);
  db.exec(`CREATE TEMP TRIGGER fail_source BEFORE INSERT ON lifecycle_file_sources
    BEGIN SELECT RAISE(ABORT,'blocked source'); END`);
  expect(() => storeVideo(movies, 5, facts, [file("film")])).toThrow("blocked source");
  expect(() => storeVideo(tv, 5, facts, pack)).toThrow("blocked source");
  for (const table of ["movie_version_keys", "tv_version_keys", "managed_content_file_keys", "lifecycle_files",
    "lifecycle_versions", "lifecycle_version_items", "lifecycle_version_files"]) {
    expect(db.query("SELECT * FROM " + table).all()).toEqual([]);
  }
});
