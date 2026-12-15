import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { VersionStore } from "@podible/lifecycle/store";
import { finalizeJobJournalMigration, runMigrations } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";
import { MovieRepo } from "../../src/movies/repo";
import { TvRepo } from "../../src/tv/repo";

const facts = {
  identityVerified: true, cut: null, source: null, width: null, height: null, videoCodec: null,
  dynamicRange: null, audioLanguages: [], proper: null,
};
const file = (id: string) => ({ id, relativePath: id + ".mkv", sizeBytes: 100, probe: {} });
const pack = [
  { ...file("double"), episodeIds: [11, 12] },
  { ...file("part-two"), episodeIds: [12] },
];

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

test("conversion preserves numeric references, shared movie files and overlapping TV coverage in read-only views", () => {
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
  const views = ["movie_versions", "movie_version_files", "tv_versions", "tv_version_files", "tv_version_file_episodes"];
  const snapshot = () => views.map(name => db.query(`SELECT * FROM ${name} ORDER BY 1,2,3`).all());
  const before = snapshot();
  convertApplication(db);
  expect(snapshot()).toEqual(before);
  for (const name of views) expect(() => db.exec("DELETE FROM " + name)).toThrow("view");
  expect(db.query(`SELECT DISTINCT "table" FROM pragma_foreign_key_list('receipts') ORDER BY 1`).values())
    .toEqual([["movie_version_keys"], ["tv_version_keys"]]);
  expect(db.query("SELECT item_id FROM lifecycle_version_files WHERE file_id='managed:film' ORDER BY 1").values())
    .toEqual([["movie:3"], ["movie:4"]]);
  expect(movies.version(movie)?.files).toEqual([file("film")]);
  expect(tv.version(show)?.files).toEqual(pack);
  expect(tv.activeEpisodes(8)).toEqual([{ episode_id: 11, version_id: show }]);
  expect(db.query("SELECT item_id FROM lifecycle_publications WHERE status='staged' ORDER BY 1").values())
    .toEqual([["movie:3"], ["tv:8:11"], ["tv:8:12"]]);
  expect(movies.recordVersion(6, facts, [file("upgrade")])).toBe(81);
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
  expect(db.query("SELECT acquisition_id,created_at FROM movie_versions").values()).toEqual([[6, "changed"]]);
  db.transaction(() => new VersionStore(db).remove("tv:" + show))();
  expect(tv.version(show)).toBeNull();
  expect(db.query("SELECT * FROM tv_version_keys").all()).toEqual([]);
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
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
