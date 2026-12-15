import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";
import { finalizeJobJournalMigration, runMigrations } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";
import { upgradeInstallation } from "../../src/db/lifecycle/upgrade";
import { AttemptStore } from "@podible/lifecycle/store";
import { BooksRepo } from "../../src/repo";
import { queueTvAcquisition } from "../../src/tv/acquisition-input";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvEntry } from "../fixtures/tv-catalog";

function setup(db: Database) {
  runMigrations(db);
  finalizeJobJournalMigration(db);
  convertApplication(db);
  const repo = new BooksRepo(db);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "1", username: "viewer", isAdmin: false });
  return { repo, user };
}

test("converted movie enqueue sees its attempt and rolls back the key, attempt and events together", () => {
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

test("a revision 6 pack retains evidence for extra items without reserving them", () => {
  using db = new Database(":memory:");
  const { repo,user } = setup(db);
  const { targetId,requestId,episodeIds } = repo.tv.request(user.id,fixtureTvEntry(),policy,["tvdb:7001","tvdb:7002"]);
  const { acquisition } = queueTvAcquisition(repo,requestId,"initial",[episodeIds[0]!]);
  const attempt = "tv:" + acquisition.id;
  const extra = "tv:" + targetId + ":" + episodeIds[1];
  new AttemptStore(db).cover(attempt,[extra],"evidence");
  const check = () => {
    expect(repo.tv.reservation(acquisition,requestId)).toEqual({items:[episodeIds[0]!]});
    expect(db.query("SELECT reserved FROM lifecycle_acquisition_items WHERE item_id=?").values(extra)).toEqual([[0]]);
  };
  check();
  db.exec("ALTER TABLE lifecycle_acquisition_items DROP COLUMN reserved; UPDATE lifecycle_installation SET revision=6");
  upgradeInstallation(db);
  check();
  expect(queueTvAcquisition(repo,requestId,"initial",[episodeIds[1]!]).shared).toBe(false);
});

test("converted TV decisions add only proven batch coverage and replay without duplicate events", () => {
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
