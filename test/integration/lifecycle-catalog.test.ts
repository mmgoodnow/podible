import { Database } from "bun:sqlite";
import { afterEach, beforeEach, expect, test } from "bun:test";
import { installLifecycle } from "@podible/lifecycle/schema";
import { finalizeJobJournalMigration } from "../../src/db";
import { installPreCutoverSchema } from "../fixtures/pre-cutover";
import { exportSuspensions, importCatalog } from "../../src/db/lifecycle/catalog";

const added = "2026-01-01T00:00:00.000Z";
const requested = "2026-02-01T00:00:00.000Z";
const withdrawn = "2026-03-01T00:00:00.000Z";
let db: Database;

beforeEach(() => {
  db = new Database(":memory:");
  installPreCutoverSchema(db);
  finalizeJobJournalMigration(db);
  db.exec("PRAGMA foreign_keys=ON");
  installLifecycle(db);
  db.exec(`
    INSERT INTO users(id, provider, provider_user_id, username, created_at, updated_at) VALUES
      (1, 'local', 'one', 'one', '${added}', '${added}'),
      (2, 'local', 'two', 'two', '${added}', '${added}');
  `);
});

afterEach(() => db.close());

function convert() {
  db.transaction(() => {
    importCatalog(db);
    exportSuspensions(db);
  })();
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
    INSERT INTO book_requests(id, book_id, user_id, source, created_at) VALUES
      (3, 7, 1, 'adopted', '${added}'),
      (4, 7, 2, 'direct', '${requested}');
  `);
  expect(convert()).toEqual({
    works: [["book:7", "books"], ["book:8", "books"]],
    items: [
      ["audio:7", "book:7", "audio", "default", 0],
      ["audio:8", "book:8", "audio", "default", 0],
      ["ebook:7", "book:7", "ebook", "default", 0],
      ["ebook:8", "book:8", "ebook", "default", 0],
    ],
    demands: [
      { id: "book:3", item_id: "audio:7", source: "adopted", user_id: 1, created_at: added, withdrawn_at: null },
      { id: "book:3", item_id: "ebook:7", source: "adopted", user_id: 1, created_at: added, withdrawn_at: null },
      { id: "book:4", item_id: "audio:7", source: "direct", user_id: 2, created_at: requested, withdrawn_at: null },
      { id: "book:4", item_id: "ebook:7", source: "direct", user_id: 2, created_at: requested, withdrawn_at: null },
      { id: "library:8", item_id: "audio:8", source: "library", user_id: null, created_at: added, withdrawn_at: null },
      { id: "library:8", item_id: "ebook:8", source: "library", user_id: null, created_at: added, withdrawn_at: null },
    ],
  });
});

test("movie targets retain policy, eviction and withdrawal without duplicating Seerr claims", () => {
  db.exec(`
    INSERT INTO movies(id, tmdb_id, metadata_json, updated_at) VALUES
      (7, 700, '{}', '${added}'), (8, 800, '{}', '${added}');
    INSERT INTO movie_targets(id, movie_id, policy_key, policy_json, created_at) VALUES
      (10, 7, 'hd', '{}', '${added}'), (11, 7, 'uhd', '{}', '${added}');
    INSERT INTO movie_requests(id, target_id, user_id, created_at, withdrawn_at) VALUES
      (3, 10, 1, '${requested}', '${withdrawn}'), (4, 11, 2, '${requested}', NULL);
    INSERT INTO movie_request_feeds(instance, baseline_id, cursor, created_at) VALUES ('feed', 0, '', '${added}');
    INSERT INTO movie_request_origins(instance, external_request_id, request_id, source_json, created_at) VALUES
      ('feed', 100, 3, '{}', '${requested}'), ('feed', 101, 3, '{}', '${requested}');
    INSERT INTO retention_resources(namespace, resource_id, desired_presence, actual_presence, revision, updated_at)
      VALUES ('movie-target', '11', 'evicted', 'present', 1, '${requested}');
  `);
  expect(convert()).toEqual({
    works: [["movie:7", "movies"], ["movie:8", "movies"]],
    items: [
      ["movie:10", "movie:7", "movie", "hd", 0],
      ["movie:11", "movie:7", "movie", "uhd", 1],
    ],
    demands: [
      { id: "movie:3", item_id: "movie:10", source: "seerr", user_id: 1, created_at: requested, withdrawn_at: withdrawn },
      { id: "movie:4", item_id: "movie:11", source: "direct", user_id: 2, created_at: requested, withdrawn_at: null },
    ],
  });
});

test("TV requests keep exact episode subsets across season and whole-target evictions", () => {
  db.exec(`
    INSERT INTO tv_entries(id, catalog_key, metadata_json, updated_at) VALUES (7, 'show', '{}', '${added}');
    INSERT INTO tv_episodes(id, episode_key, metadata_json, updated_at) VALUES
      (21, 'a', '{}', '${added}'), (22, 'b', '{}', '${added}'), (23, 'c', '{}', '${added}');
    INSERT INTO tv_entry_episodes(entry_id, episode_id) VALUES (7, 21), (7, 22), (7, 23);
    INSERT INTO tv_targets(id, entry_id, policy_key, policy_json, created_at) VALUES
      (10, 7, 'hd', '{}', '${added}'), (11, 7, 'uhd', '{}', '${added}');
    INSERT INTO tv_requests(id, target_id, user_id, request_key, created_at, withdrawn_at) VALUES
      (3, 10, 1, 'direct', '${requested}', NULL),
      (4, 10, 2, 'import', '${added}', '${withdrawn}'),
      (5, 11, 1, 'direct', '${requested}', NULL);
    INSERT INTO tv_request_episodes(request_id, entry_id, episode_id) VALUES
      (3, 7, 21), (3, 7, 22), (4, 7, 22), (5, 7, 21);
    INSERT INTO tv_request_origins(instance, external_request_id, entry_id, request_id, source_json, created_at)
      VALUES ('feed', 100, 7, 4, '{}', '${added}');
    INSERT INTO retention_resources(namespace, resource_id, desired_presence, actual_presence, revision, updated_at) VALUES
      ('tv-target', '10', 'present', 'missing', 1, '${requested}'),
      ('tv-target', '11', 'evicted', 'missing', 1, '${requested}');
    INSERT INTO jobs(id, type, created_at) VALUES (1, 'tv_eviction', '${requested}');
    INSERT INTO tv_retention_evictions(id, target_id, command_hash, plan_json, job_id, created_at)
      VALUES ('season', 10, 'hash', '{}', 1, '${requested}');
    INSERT INTO tv_episode_absences(target_id, episode_id, eviction_id) VALUES (10, 22, 'season');
  `);
  expect(convert()).toEqual({
    works: [["tv:7", "tv"]],
    items: [
      ["tv:10:21", "tv:7", "tv", "hd", 0],
      ["tv:10:22", "tv:7", "tv", "hd", 1],
      ["tv:10:23", "tv:7", "tv", "hd", 0],
      ["tv:11:21", "tv:7", "tv", "uhd", 1],
      ["tv:11:22", "tv:7", "tv", "uhd", 1],
      ["tv:11:23", "tv:7", "tv", "uhd", 1],
    ],
    demands: [
      { id: "tv:3", item_id: "tv:10:21", source: "direct", user_id: 1, created_at: requested, withdrawn_at: null },
      { id: "tv:3", item_id: "tv:10:22", source: "direct", user_id: 1, created_at: requested, withdrawn_at: null },
      { id: "tv:4", item_id: "tv:10:22", source: "seerr", user_id: 2, created_at: added, withdrawn_at: withdrawn },
      { id: "tv:5", item_id: "tv:11:21", source: "direct", user_id: 1, created_at: requested, withdrawn_at: null },
    ],
  });
});
