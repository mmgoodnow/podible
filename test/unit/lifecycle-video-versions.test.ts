import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { VersionStore } from "@podible/lifecycle/store";
import { recoverPublications } from "../../src/media/publication";
import { finalizeJobJournalMigration } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { videoVersionHistory } from "../../src/db/lifecycle/video-versions";
import { assertPublicationLinks } from "../../src/db/lifecycle/publication-reads";
import { assertRetentionMembership } from "../../src/db/retention-relations";
import { FileInventory } from "../../src/media/file-inventory";
import { MovieRepo } from "../../src/movies/repo";
import { TvRepo } from "../../src/tv/repo";
import { previousPublications } from "../fixtures/previous-publications";
import { upgradeInstallation } from "../../src/db/lifecycle/upgrade";
import { drainBlocker } from "../../src/runtime/drain-blocker";

const facts = {
  identityVerified: true, cut: null, source: null, width: null, height: null, videoCodec: null,
  dynamicRange: null, audioLanguages: [], proper: null,
};
const file = (id: string) => ({ id, relativePath: id + ".mkv", sizeBytes: 100, probe: {} });
const pack = [
  { ...file("double"), episodeIds: [11, 12] },
  { ...file("part-two"), episodeIds: [12] },
];

test("unavailable Plex cannot leave a later abandoned publication blocking new work", async () => {
  const actions: string[] = [];
  await expect(recoverPublications(["selected","abandoned"],async state => {
    if (state === "selected") return async () => {
      actions.push("verify");
      throw new Error("Plex unavailable");
    };
    actions.push("abort");
  },async () => {})).rejects.toThrow("Plex unavailable");
  expect(actions).toEqual(["abort","verify"]);
});

function setup(db: Database) {
  db.exec("PRAGMA foreign_keys=ON");
  runMigrations(db);
  finalizeJobJournalMigration(db);
  db.exec(`
    INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(2,42,'{}','then');
    INSERT INTO movie_targets(id,movie_id,policy_key,policy_json,created_at)
      VALUES(3,2,'hd','{}','then'),(4,2,'sd','{}','then');
    INSERT INTO movie_acquisitions(id,target_id,reason,created_at)
      VALUES(5,3,'initial','then'),(6,3,'upgrade','then');
    INSERT INTO tv_entries(id,catalog_key,metadata_json,updated_at) VALUES(7,'show','{}','then');
    INSERT INTO tv_episodes(id,episode_key,metadata_json,updated_at)
      VALUES(11,'one','{}','then'),(12,'two','{}','then');
    INSERT INTO tv_entry_episodes VALUES(7,11),(7,12);
    INSERT INTO tv_targets(id,entry_id,policy_key,policy_json,created_at) VALUES(8,7,'hd','{}','then');
    INSERT INTO tv_acquisitions(id,target_id,reason,created_at) VALUES(5,8,'initial','then'),(6,8,'upgrade','then');
  `);
  return {
    movies: new MovieRepo(db, () => {}, () => null),
    tv: new TvRepo(db, () => {}, () => null),
  };
}

test("conversion preserves references, shared movie files and overlapping TV coverage without version views", () => {
  using db = new Database(":memory:");
  const { movies, tv } = setup(db);
  const movie = movies.recordVersion(5, facts, [file("film")]);
  const show = tv.recordVersion(5, facts, pack);
  db.exec(`
    UPDATE movie_targets SET active_version_id=${movie} WHERE id=4;
    INSERT INTO movie_publications VALUES(3,${movie},0,'then');
    INSERT INTO tv_active_episodes VALUES(8,7,11,${show});
    INSERT INTO tv_publications VALUES(8,${show},0,'then');
    CREATE TABLE receipts(movie INTEGER REFERENCES movie_versions(id), show INTEGER, target INTEGER,
      FOREIGN KEY(show,target) REFERENCES tv_versions(id,target_id));
    INSERT INTO receipts VALUES(${movie},${show},8);
    INSERT INTO movie_versions VALUES(80,2,6,'{}','then');
    DELETE FROM movie_versions WHERE id=80;
  `);
  const snapshot = () => [movies.version(movie), tv.version(show)];
  const before = snapshot();
  convertApplication(db);
  expect(snapshot()).toEqual(before);
  for (const name of ["movie_versions","tv_versions","movie_version_files","tv_version_files","tv_version_file_episodes"])
    expect(db.query("SELECT type FROM sqlite_schema WHERE name=?").get(name)).toBeNull();
  expect(db.query(`SELECT DISTINCT "table" FROM pragma_foreign_key_list('receipts') ORDER BY 1`).values())
    .toEqual([["movie_version_keys"], ["tv_version_keys"]]);
  expect(db.query("SELECT item_id FROM lifecycle_version_files WHERE file_id='managed:film' ORDER BY 1").values())
    .toEqual([["movie:3"], ["movie:4"]]);
  expect(movies.version(movie)?.files).toEqual([file("film")]);
  expect(tv.version(show)?.files).toEqual(pack);
  expect(tv.activeEpisodes(8)).toEqual([{ episode_id: 11, version_id: show }]);
  expect(() => db.transaction(() => new VersionStore(db).recovery("tv:8","tv:" + show))()).toThrow("Incomplete staged publication");
  expect(db.query("SELECT item_id FROM lifecycle_publications WHERE status='staged' ORDER BY 1").values())
    .toEqual([["movie:3"], ["tv:8:11"], ["tv:8:12"]]);
  expect(movies.recordVersion(6, facts, [file("upgrade")])).toBe(81);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("recording evidence is required for publication and reuse, not ownership by the destination policy", () => {
  using db = new Database(":memory:");
  const { movies, tv } = setup(db);
  const movie = movies.recordVersion(5,facts,[file("film")]);
  const show = tv.recordVersion(5,facts,pack);
  convertApplication(db);
  movies.selectVersion(3,movie,0);
  const inventory = new FileInventory(db);
  const reusable = () => [
    inventory.hasFiles({media:"movie",targetId:3}),
    inventory.hasFiles({media:"tv",targetId:8}),
  ];
  expect(reusable()).toEqual([true,true]);
  expect(movies.publishedVersionsForMovie(2)).toHaveLength(1);
  for (const [movieSource,tvSource] of [[null,null],["tv:6","movie:6"],["movie:6","tv:6"]] as const) {
    db.exec("SAVEPOINT damage");
    db.run("UPDATE lifecycle_versions SET acquisition_id=? WHERE id=?",[movieSource,"movie:" + movie]);
    db.run("UPDATE lifecycle_versions SET acquisition_id=? WHERE id=?",[tvSource,"tv:" + show]);
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    expect(movies.version(movie)).toBeNull();
    expect(tv.version(show)).toBeNull();
    expect(movies.publishedVersionsForMovie(2)).toEqual([]);
    expect(reusable()).toEqual([false,false]);
    if (movieSource === "movie:6") {
      expect(() => movies.recordVersion(6,facts,[file("film")])).toThrow("conflicting acquisition evidence");
      expect(() => tv.recordVersion(6,facts,pack)).toThrow("conflicting acquisition evidence");
    }
    expect(() => movies.stagePublication(4,movie)).toThrow("Invalid movie publication identity");
    expect(() => movies.selectVersion(4,movie,0)).toThrow("Version belongs to another movie");
    expect(() => tv.stagePublication(8,show)).toThrow();
    expect(movies.target(4)?.revision).toBe(0);
    db.exec("ROLLBACK TO damage; RELEASE damage");
  }
  movies.selectVersion(4,movie,0);
  expect(inventory.hasFiles({media:"movie",targetId:4})).toBe(true);
});

test("single-show availability seeks the entry's policies and then only their episodes", () => {
  using db = new Database(":memory:");
  const { tv } = setup(db);
  convertApplication(db);
  const query = db.query.bind(db);
  const plans: string[] = [];
  db.query = ((sql: string) => {
    if (sql.includes("lifecycle_tv_items")) {
      const plan = query<{detail:string},[number]>("EXPLAIN QUERY PLAN " + sql).all(7);
      plans.push(plan.map(row => row.detail).join("\n"));
    }
    return query(sql);
  }) as Database["query"];
  expect(tv.availableEpisodeCount(7)).toBe(0);
  expect(tv.publishedEpisodeIds(7)).toEqual([]);
  expect(plans).toHaveLength(2);
  for (const plan of plans) {
    expect(plan).toContain("(entry_id=?)");
    expect(plan).toContain("(target_id=?)");
  }
});

test("acquisition and policy lookups seek individual versions rather than scanning the family", () => {
  using db = new Database(":memory:");
  setup(db);
  convertApplication(db);
  for (const kind of ["movie","tv"] as const) {
    const history = videoVersionHistory(db,kind);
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

test("revision 10 resumes two pending policies on the same version without crossing their fences", () => {
  using db = new Database(":memory:");
  const { movies } = setup(db);
  const movie = movies.recordVersion(5, facts, [file("film")]);
  const replacement = movies.recordVersion(6, facts, [file("other")]);
  db.run("INSERT INTO movie_publications VALUES(3,?,0,'first'),(4,?,0,'second')",[movie,movie]);
  convertApplication(db);
  const prior = movies.publications();
  expect(prior).toHaveLength(2);
  previousPublications(db);
  db.exec("UPDATE lifecycle_installation SET revision=10");
  upgradeInstallation(db);
  upgradeInstallation(db);
  expect(movies.publications()).toEqual(prior);
  expect(() => movies.selectVersion(3,replacement,0)).toThrow("Another publication is pending");
  expect(movies.target(3)?.revision).toBe(0);
  movies.selectVersion(4,movie,0,{plexVerified:true});
  movies.clearPublication(4,movie);
  expect(movies.publications()).toEqual(prior.slice(0,1));
  expect(movies.target(3)?.active_version_id).toBeNull();
  movies.selectVersion(3,movie,0,{plexVerified:true});
  movies.clearPublication(3,movie);
  expect(movies.publications()).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("revision 10 rejects an orphaned intent and rolls back the schema before retry", () => {
  using db = new Database(":memory:");
  const { tv } = setup(db);
  const show = tv.recordVersion(5,facts,pack);
  db.run("INSERT INTO tv_publications VALUES(8,?,0,'then')",[show]);
  convertApplication(db);
  previousPublications(db);
  db.exec("UPDATE lifecycle_installation SET revision=10; DELETE FROM lifecycle_publications");
  expect(() => upgradeInstallation(db)).toThrow("ambiguous pending publication");
  expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[10]]);
  expect(db.query("SELECT * FROM lifecycle_publication_intents").values()).toEqual([["tv:8",0,"then"]]);
  expect(db.query("SELECT * FROM tv_publications").all()).toEqual([]);
  db.run("INSERT INTO lifecycle_publications SELECT item_id,version_id,'staged' FROM lifecycle_version_items");
  upgradeInstallation(db);
  expect(tv.publications()).toMatchObject([{version_id:show,expected_revision:0}]);
  tv.promotePublication(8,show,0);
  tv.clearPublication(8,show);
  expect(tv.activeEpisodes(8)).toHaveLength(2);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("losing staged pack members never grants a smaller promotion or clears the cleanup hold", () => {
  using db = new Database(":memory:");
  const { tv } = setup(db);
  convertApplication(db);
  const show = tv.recordVersion(5,facts,[
    {...file("one"),episodeIds:[11]}, {...file("two"),episodeIds:[12]},
  ]);
  tv.stagePublication(8,show);
  db.run("DELETE FROM lifecycle_publications WHERE item_id='tv:8:12'");
  expect(() => tv.promotePublication(8,show,0)).toThrow("Incomplete staged publication");
  expect(tv.target(8)?.revision).toBe(0);
  expect(tv.activeEpisodes(8)).toEqual([]);
  db.run("DELETE FROM lifecycle_publications");
  expect(tv.publications()).toMatchObject([{target_id:8,version_id:show}]);
  expect(() => tv.abortPublication(8,show)).toThrow("Incomplete staged publication");
  expect(drainBlocker(db)).toBe("publication or cleanup");
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("recording after conversion uses shared membership, sources and timestamps without adding demand", () => {
  using db = new Database(":memory:");
  const { movies, tv } = setup(db);
  db.exec("DELETE FROM tv_entry_episodes WHERE episode_id=12");
  convertApplication(db);
  db.exec("INSERT INTO tv_entry_episodes VALUES(7,12)");
  const movie = movies.recordVersion(5, facts, [file("film")]);
  const show = tv.recordVersion(5, facts, pack);
  expect(movies.recordVersion(5, facts, [file("film")])).toBe(movie);
  const importReceipt = { ...file("film"), sha256:"not a stored version field" };
  expect(movies.recordVersion(5, facts, [importReceipt])).toBe(movie);
  expect(() => movies.recordVersion(5, facts, [file("other")])).toThrow("different verified version");
  expect(() => movies.recordVersion(5, facts, [{...file("film"),sizeBytes:999}])).toThrow("different verified version");
  expect(tv.recordVersion(5, facts, pack)).toBe(show);
  expect(() => tv.recordVersion(5, facts, pack.slice(1))).toThrow("different verified version");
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

test("reselecting one episode without a publisher does not give its original pack permission to repair it", () => {
  using db = new Database(":memory:");
  const { tv } = setup(db);
  convertApplication(db);
  const id = tv.recordVersion(5,facts,pack);
  const attempt = tv.acquisition(5)!;
  tv.stagePublication(8,id);
  expect(tv.publishedItems(attempt)).toEqual([]);
  tv.promotePublication(8,id,0);
  expect(tv.publishedItems(attempt).map(item => item.episodeId)).toEqual([11,12]);
  db.transaction(() => new VersionStore(db).publish("tv:8:12","tv:" + id))();
  expect(tv.activeEpisodes(8)).toHaveLength(2);
  expect(tv.publishedItems(attempt)).toEqual([{itemId:"tv:8:11",episodeId:11,versionId:id}]);
  expect(tv.publishedItems(tv.acquisition(6)!)).toEqual([]);
});

test("a second policy sharing an episode does not change the recording policy's pack", () => {
  using db = new Database(":memory:");
  const { tv } = setup(db);
  db.exec("INSERT INTO tv_targets(id,entry_id,policy_key,policy_json,created_at) VALUES(9,7,'sd','{}','then')");
  convertApplication(db);
  const id = tv.recordVersion(5,facts,pack);
  db.transaction(() => new VersionStore(db).share("tv:" + id,"tv:8:11","tv:9:11"))();
  expect(tv.version(id)?.files).toEqual(pack);
  expect(tv.recordVersion(5,facts,pack)).toBe(id);
  tv.stagePublication(8,id);
  expect(db.query("SELECT item_id FROM lifecycle_publications ORDER BY 1").values()).toEqual([["tv:8:11"],["tv:8:12"]]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test("lost pack membership cannot pass replay, staging or promotion with partial coverage", () => {
  using db = new Database(":memory:");
  const { tv, movies } = setup(db);
  convertApplication(db);
  const id = tv.recordVersion(5,facts,pack);
  const movie = movies.recordVersion(5,facts,[file("film")]);
  db.transaction(() => new VersionStore(db).share("movie:" + movie,"movie:3","movie:4"))();
  db.run("DELETE FROM lifecycle_version_files WHERE item_id='movie:3'");
  expect(() => movies.recordVersion(5,facts,[file("film")])).toThrow("Incomplete version membership");
  const damage = () => db.run("DELETE FROM lifecycle_version_files WHERE item_id='tv:8:12' AND file_id='managed:double'");
  db.exec("SAVEPOINT before_loss");
  damage();
  expect(() => tv.recordVersion(5,facts,[{...file("double"),episodeIds:[11]},pack[1]!])).toThrow("Incomplete version membership");
  expect(() => tv.stagePublication(8,id)).toThrow("Incomplete version membership");
  db.exec("ROLLBACK TO before_loss; RELEASE before_loss");
  tv.stagePublication(8,id);
  damage();
  expect(() => tv.promotePublication(8,id,0)).toThrow("Incomplete version membership");
  expect(tv.activeEpisodes(8)).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});

test.each(["catalog","inventory","episode"])("a missing %s row cannot turn a pack into a smaller publication or seed", missing => {
  using db = new Database(":memory:");
  const { tv } = setup(db);
  convertApplication(db);
  const id = tv.recordVersion(5,facts,pack);
  const inventory = new FileInventory(db);
  const scope = {media:"tv", targetId:8} as const;
  expect(inventory.files(scope,[100])).toHaveLength(2);
  assertRetentionMembership(db,"tv",[id]);
  tv.stagePublication(8,id);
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
  expect(() => tv.promotePublication(8,id,0)).toThrow();
  expect(tv.activeEpisodes(8)).toEqual([]);
  expect(() => tv.abortPublication(9,id)).toThrow(/another target/);
  expect(tv.publications()).toHaveLength(1);
  tv.abortPublication(8,id);
  expect(tv.publications()).toEqual([]);
  expect(() => tv.stagePublication(8,id)).toThrow();
});

test("a mismatched item policy rolls back staging and direct selection before either becomes visible", () => {
  using db = new Database(":memory:");
  const { movies, tv } = setup(db);
  convertApplication(db);
  const film = movies.recordVersion(5,facts,[file("original")]);
  const show = tv.recordVersion(5,facts,pack);
  db.run("UPDATE lifecycle_items SET policy_key='other' WHERE id IN ('movie:3','tv:8:12')");
  expect(() => movies.selectVersion(3,film,0)).toThrow("Incomplete publication links");
  expect(() => tv.stagePublication(8,show)).toThrow("Incomplete publication links");
  expect(movies.target(3)?.revision).toBe(0);
  expect(db.query("SELECT * FROM lifecycle_publications").all()).toEqual([]);
  expect(db.query("SELECT * FROM lifecycle_publication_intents").all()).toEqual([]);
});

test("a hidden active movie cannot be overwritten as an empty slot or block an independent policy", () => {
  using db = new Database(":memory:");
  const { movies } = setup(db);
  convertApplication(db);
  const old = movies.recordVersion(5,facts,[file("original")]);
  const next = movies.recordVersion(6,facts,[file("upgrade")]);
  movies.selectVersion(3,old,0);
  db.run("DELETE FROM movie_version_keys WHERE id=?",[old]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(movies.target(3)?.active_version_id).toBeNull();
  expect(() => movies.selectVersion(3,next,1)).toThrow("Incomplete publication links");
  expect(movies.target(3)?.revision).toBe(1);
  movies.selectVersion(4,next,0);
  expect(db.query("SELECT item_id,version_id FROM lifecycle_publications ORDER BY item_id").values())
    .toEqual([["movie:3","movie:" + old],["movie:4","movie:" + next]]);
});

test("missing active episode identity blocks replacement even when the new pack only covers a visible episode", () => {
  using db = new Database(":memory:");
  const { tv } = setup(db);
  convertApplication(db);
  const old = tv.recordVersion(5,facts,pack);
  const next = tv.recordVersion(6,facts,[{...file("upgrade"),episodeIds:[11]}]);
  tv.stagePublication(8,old);
  tv.promotePublication(8,old,0);
  tv.clearPublication(8,old);
  assertPublicationLinks(db,"tv",8);
  db.run("DELETE FROM lifecycle_tv_items WHERE item_id='tv:8:12'");
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  expect(tv.activeEpisodes(8)).toEqual([{episode_id:11,version_id:old}]);
  expect(() => tv.publicationViewRows()).toThrow("Incomplete publication links");
  expect(() => tv.stagePublication(8,next)).toThrow("Incomplete publication links");
  expect(tv.publications()).toEqual([]);
  expect(tv.target(8)?.revision).toBe(1);
});

test("a lost episode mapping cannot make an active version abortable", () => {
  using db = new Database(":memory:");
  const { tv } = setup(db);
  convertApplication(db);
  const id = tv.recordVersion(5,facts,pack);
  tv.stagePublication(8,id);
  tv.promotePublication(8,id,0);
  db.run("DELETE FROM lifecycle_tv_items WHERE target_id=8");
  expect(tv.activeEpisodes(8)).toEqual([]);
  expect(() => tv.abortPublication(8,id)).toThrow("Cannot abort an active TV version");
  expect(tv.publications()).toHaveLength(1);
});

test("a failed shared version write rolls back numeric keys, inventory and coverage together", () => {
  using db = new Database(":memory:");
  const { movies, tv } = setup(db);
  convertApplication(db);
  db.exec(`CREATE TEMP TRIGGER fail_source BEFORE INSERT ON lifecycle_file_sources
    BEGIN SELECT RAISE(ABORT,'blocked source'); END`);
  expect(() => movies.recordVersion(5, facts, [file("film")])).toThrow("blocked source");
  expect(() => tv.recordVersion(5, facts, pack)).toThrow("blocked source");
  for (const table of ["movie_version_keys", "tv_version_keys", "managed_content_file_keys", "lifecycle_files",
    "lifecycle_versions", "lifecycle_version_items", "lifecycle_version_files"]) {
    expect(db.query("SELECT * FROM " + table).all()).toEqual([]);
  }
});
