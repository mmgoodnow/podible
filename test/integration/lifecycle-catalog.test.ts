import { Database } from "bun:sqlite";
import { afterEach, beforeEach, expect, test } from "bun:test";
import { openDatabase } from "../../src/db";
import { requests } from "../../src/db/lifecycle/demand";
import { videoTarget } from "../fixtures/current-inventory";

const added = "2026-01-01T00:00:00.000Z";
const requested = "2026-02-01T00:00:00.000Z";
const withdrawn = "2026-03-01T00:00:00.000Z";
let db: Database;

beforeEach(() => {
  db = openDatabase(":memory:");
  db.exec(`
    INSERT INTO users(id, provider, provider_user_id, username, created_at, updated_at) VALUES
      (1, 'local', 'one', 'one', '${added}', '${added}'),
      (2, 'local', 'two', 'two', '${added}', '${added}');
  `);
});

afterEach(() => db.close());

function snapshot() {
  expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
  return {
    works: db.query("SELECT id, family FROM lifecycle_works ORDER BY id").values(),
    items: db.query(`SELECT id, work_id, format, policy_key,
      EXISTS(SELECT 1 FROM lifecycle_suspensions WHERE item_id=i.id)
      FROM lifecycle_items i ORDER BY id`).values(),
    demands: db.query(`SELECT id, item_id, source, user_id, created_at, withdrawn_at
      FROM lifecycle_demands ORDER BY id, item_id`).all(),
  };
}

test("both book formats retain all claims or one unattributed library claim", () => {
  db.exec(`
    INSERT INTO books(id, title, author, added_by_user_id, added_at, updated_at) VALUES
      (7, 'Shared', 'Author', NULL, '${added}', '${requested}'),
      (8, 'No current requests', 'Author', 1, '${added}', '${requested}');
  `);
  db.transaction(() => {
    const demand = requests(db);
    demand.request({family:"books",scopeId:7,userId:1,source:"direct",at:added});
  db.run("UPDATE lifecycle_requests SET source='adopted' WHERE id='book:1'");
    demand.request({family:"books",scopeId:7,userId:2,source:"direct",at:requested});
    demand.ensureBook(8);
  })();
  expect(snapshot()).toEqual({
    works: [["book:7", "books"], ["book:8", "books"]],
    items: [
      ["audio:7", "book:7", "audio", "default", 0],
      ["audio:8", "book:8", "audio", "default", 0],
      ["ebook:7", "book:7", "ebook", "default", 0],
      ["ebook:8", "book:8", "ebook", "default", 0],
    ],
    demands: [
      { id: "book:1", item_id: "audio:7", source: "adopted", user_id: 1, created_at: added, withdrawn_at: null },
      { id: "book:1", item_id: "ebook:7", source: "adopted", user_id: 1, created_at: added, withdrawn_at: null },
      { id: "book:2", item_id: "audio:7", source: "direct", user_id: 2, created_at: requested, withdrawn_at: null },
      { id: "book:2", item_id: "ebook:7", source: "direct", user_id: 2, created_at: requested, withdrawn_at: null },
      { id: "library:8", item_id: "audio:8", source: "library", user_id: null, created_at: added, withdrawn_at: null },
      { id: "library:8", item_id: "ebook:8", source: "library", user_id: null, created_at: added, withdrawn_at: null },
    ],
  });
});

test("movie targets retain policy, eviction and withdrawal without duplicating Seerr claims", () => {
  db.exec(`
    INSERT INTO movies(id, tmdb_id, metadata_json, updated_at) VALUES
      (7, 700, '{}', '${added}'), (8, 800, '{}', '${added}');
  `);
  videoTarget(db,"movie",7,10,"hd");
  videoTarget(db,"movie",7,11,"uhd");
  db.run("INSERT INTO lifecycle_works VALUES('movie:8','movies')");
  db.transaction(() => {
    const demand = requests(db);
    demand.request({family:"movies",scopeId:10,userId:1,source:"seerr",requestKey:"feed",at:requested});
    demand.request({family:"movies",scopeId:11,userId:2,source:"direct",requestKey:"direct",at:requested});
    demand.withdraw("movies",1,withdrawn);
  })();
  db.exec(`
    INSERT INTO movie_request_feeds(instance, baseline_id, cursor, created_at) VALUES ('feed', 0, '', '${added}');
    INSERT INTO movie_request_origins(instance, external_request_id, request_id, source_json, created_at) VALUES
      ('feed', 100, 1, '{}', '${requested}'), ('feed', 101, 1, '{}', '${requested}');
    INSERT INTO retention_resources(namespace, resource_id, desired_presence, actual_presence, revision, updated_at)
      VALUES ('movie-target', '11', 'evicted', 'present', 1, '${requested}');
  `);
  expect(snapshot()).toEqual({
    works: [["movie:7", "movies"], ["movie:8", "movies"]],
    items: [
      ["movie:10", "movie:7", "movie", "hd", 0],
      ["movie:11", "movie:7", "movie", "uhd", 1],
    ],
    demands: [
      { id: "movie:1", item_id: "movie:10", source: "seerr", user_id: 1, created_at: requested, withdrawn_at: withdrawn },
      { id: "movie:2", item_id: "movie:11", source: "direct", user_id: 2, created_at: requested, withdrawn_at: null },
    ],
  });
});

test("TV requests keep exact episode subsets across season and whole-target evictions", () => {
  db.exec(`
    INSERT INTO tv_entries(id, catalog_key, metadata_json, updated_at) VALUES (7, 'show', '{}', '${added}');
    INSERT INTO tv_episodes(id, episode_key, metadata_json, updated_at) VALUES
      (21, 'a', '{}', '${added}'), (22, 'b', '{}', '${added}'), (23, 'c', '{}', '${added}');
    INSERT INTO tv_entry_episodes(entry_id, episode_id) VALUES (7, 21), (7, 22), (7, 23);
  `);
  videoTarget(db,"tv",7,10,"hd");
  videoTarget(db,"tv",7,11,"uhd");
  db.transaction(() => {
    const demand = requests(db);
    demand.request({family:"tv",scopeId:10,userId:1,source:"direct",requestKey:"direct",episodeIds:[21,22],at:requested});
    demand.request({family:"tv",scopeId:10,userId:2,source:"seerr",requestKey:"import",episodeIds:[22],at:added});
    demand.request({family:"tv",scopeId:11,userId:1,source:"direct",requestKey:"direct",episodeIds:[21],at:requested});
    demand.withdraw("tv",2,withdrawn);
  })();
  db.exec(`
    INSERT INTO tv_request_origins(instance, external_request_id, entry_id, request_id, source_json, created_at)
      VALUES ('feed', 100, 7, 2, '{}', '${added}');
    INSERT INTO retention_resources(namespace, resource_id, desired_presence, actual_presence, revision, updated_at) VALUES
      ('tv-target', '10', 'present', 'missing', 1, '${requested}'),
      ('tv-target', '11', 'evicted', 'missing', 1, '${requested}');
    INSERT INTO operations(receipt,id,kind,stage,status,input_json,created_at,due_ms,updated_ms)
      VALUES (1,'fixture:eviction','tv_eviction','run','ready','{}','${requested}',0,0);
    INSERT INTO lifecycle_evictions(id,namespace,resource_id,plan_json,job_id,created_at)
      VALUES ('season','tv-target','10','{}',1,'${requested}');
    INSERT INTO tv_episode_absences(target_id, episode_id, eviction_id) VALUES (10, 22, 'season');
  `);
  expect(snapshot()).toEqual({
    works: [["tv:7", "tv"]],
    items: [
      ["tv:10:21", "tv:7", "tv", "hd", 0],
      ["tv:10:22", "tv:7", "tv", "hd", 1],
      ["tv:11:21", "tv:7", "tv", "uhd", 1],
    ],
    demands: [
      { id: "tv:1", item_id: "tv:10:21", source: "direct", user_id: 1, created_at: requested, withdrawn_at: null },
      { id: "tv:1", item_id: "tv:10:22", source: "direct", user_id: 1, created_at: requested, withdrawn_at: null },
      { id: "tv:2", item_id: "tv:10:22", source: "seerr", user_id: 2, created_at: added, withdrawn_at: withdrawn },
      { id: "tv:3", item_id: "tv:11:21", source: "direct", user_id: 1, created_at: requested, withdrawn_at: null },
    ],
  });
});
