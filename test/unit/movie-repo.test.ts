import { forMovieAdmission, forScreenWithdrawal } from "../fixtures/inputs";
import { publishFixtureMovie } from "../fixtures/movie-publication";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { storesForJobs, testStores } from "../fixtures/stores";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { queueMovieAcquisition } from "../../src/movies/service";
import { defaultVideoQualityPolicy as policy } from "@podible/video/quality";

const movie = {
  tmdbId: 42,
  title: "Fixture",
  originalTitle: "Fixture",
  year: 2024,
  overview: "Test",
  originalLanguage: "en",
  posterUrl: null,
  imdbId: null,
};
function setup() {
  const db = new Database(":memory:");
  initializeApplication(db);
  const repo = testStores(db);

  const users = [1, 2].map((n) =>
    repo.identity.upsertUser({
      provider: "plex",
      providerUserId: String(n),
      username: `test${n}`,
      isAdmin: false,
    }),
  );
  return { db, repo, users };
}
test("movie requests share compatible targets, retain user ownership and enqueue atomically", () => {
  const { db, repo, users } = setup();
  try {
    const first = repo.movies.request(users[0]!.id, movie, policy);
    const second = repo.movies.request(users[1]!.id, movie, policy);
    expect(first.targetId).toBe(second.targetId);
    expect(repo.movies.request(users[0]!.id, movie, policy).requestId).toBe(
      first.requestId,
    );
    expect(repo.movies.canAccessTarget(999, first.targetId)).toBe(false);
    expect(repo.movies.requests(users[1]!.id)).toHaveLength(1);
    expect(
      repo.movies.request(users[0]!.id, movie, { ...policy, cut: "extended" })
        .targetId,
    ).not.toBe(first.targetId);
    db.run("CREATE TEMP TRIGGER reject_enqueue AFTER INSERT ON operations BEGIN SELECT RAISE(ABORT, 'failed enqueue'); END");
    expect(() =>
      queueMovieAcquisition(forMovieAdmission(repo), first.targetId, "initial"),
    ).toThrow("failed enqueue");
    expect(repo.movies.acquisitions(first.targetId)).toHaveLength(0);
    db.run("DROP TRIGGER reject_enqueue");
    const a = queueMovieAcquisition(forMovieAdmission(repo), first.targetId, "initial");
    const b = queueMovieAcquisition(forMovieAdmission(repo), first.targetId, "initial");
    expect(a.shared).toBe(false);
    expect(b.shared).toBe(true);
    expect(b.acquisition.id).toBe(a.acquisition.id);
    expect(db.query("SELECT id,status FROM operations").all()).toEqual([
      { id:"acquisition:movie:" + a.acquisition.id, status:"ready" },
    ]);
    expect(db.query("SELECT COUNT(*) AS n FROM books").get()).toEqual({ n: 0 });
  } finally {
    db.close();
  }
});
test("last withdrawal closes unfinished work atomically; renewal starts a new grace period and attempt", () => {
  const { db, repo, users } = setup();
  try {
    const request = () => repo.movies.request(users[0]!.id, movie, policy);
    const { requestId, targetId } = request();
    const withdraw = () => withdrawMediaRequest(forScreenWithdrawal(repo), "movies", requestId);
    const old = "2020-01-01T00:00:00.000Z";
    db.query("UPDATE lifecycle_requests SET created_at=? WHERE id=?").run(old, "movie:" + requestId);
    db.query("UPDATE retention_events SET created_at=?").run(old);
    request();
    expect(repo.retention.lastRequestAt(targetId)).toBe(old);
    const first = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").acquisition;
    db.exec("CREATE TRIGGER fail_reconcile BEFORE INSERT ON operations WHEN NEW.kind='movie_reconcile' BEGIN SELECT RAISE(ABORT,'no outbox'); END");
    expect(withdraw).toThrow("no outbox");
    expect(repo.movies.requestById(requestId)?.withdrawn_at).toBeNull();
    expect(repo.movies.acquisition(first.id)?.finished_at).toBeNull();
    expect(repo.operations.get("acquisition:movie:" + first.id)?.status).toBe("ready");
    db.exec("DROP TRIGGER fail_reconcile");
    withdraw();
    const withdrawn = repo.movies.requestById(requestId)!;
    expect(withdrawn.withdrawn_at).not.toBeNull();
    expect(repo.operations.get("acquisition:movie:" + first.id)?.status).toBe("cancelled");
    expect(repo.movies.acquisition(first.id)?.finished_at).not.toBeNull();
    withdraw();
    expect(repo.movies.requestById(requestId)).toEqual(withdrawn);
    expect(repo.jobs.listJobsByType("movie_reconcile")).toHaveLength(1);
    const before = Date.now();
    expect(request().requestId).toBe(requestId);
    expect(Date.parse(repo.retention.lastRequestAt(targetId)!)).toBeGreaterThanOrEqual(before);
    const next = queueMovieAcquisition(forMovieAdmission(repo), targetId, "initial").acquisition;
    expect(next.id).not.toBe(first.id);
    withdraw();
    expect(repo.jobs.listJobsByType("movie_reconcile")).toHaveLength(2);
  } finally { db.close(); }
});
test("movie writes respect execution fencing, version identity and publication revisions", () => {
  const { db, repo, users } = setup();
  try {
    const target = repo.movies.request(users[0]!.id, movie, policy);
    const a = queueMovieAcquisition(forMovieAdmission(repo), target.targetId, "initial").acquisition;
    const facts = {
      identityVerified: true,
      cut: "theatrical",
      source: "web" as const,
      width: 1920,
      height: 800,
      videoCodec: "h264",
      dynamicRange: "sdr" as const,
      audioLanguages: ["en"],
      proper: false,
    };
    const id = repo.movies.recordVersion(a.id, facts, [
      {
        id: "file-a",
        relativePath: "objects/a.mkv",
        sizeBytes: 100,
        probe: {},
      },
    ]);
    expect(() => repo.movies.recordVersion(a.id, facts, [])).toThrow(
      "needs content files",
    );
    expect(
      repo.movies.recordVersion(a.id, facts, [
        {
          id: "file-a",
          relativePath: "objects/a.mkv",
          sizeBytes: 100,
          probe: {},
        },
      ]),
    ).toBe(id);
    expect(() => repo.movies.selectVersion(target.targetId, id, 0, {verified:["movie:"+target.targetId]})).toThrow("changed during publication");
    expect(repo.movies.target(target.targetId)).toMatchObject({ active_version_id: null, revision: 0 });
    publishFixtureMovie(repo.movies, target.targetId, id, 0);
    repo.movies.selectVersion(target.targetId, id, 0, {verified:["movie:"+target.targetId]});
    expect(repo.movies.target(target.targetId)?.revision).toBe(1);
    expect(repo.movies.target(target.targetId)?.active_version_id).toBe(id);
    expect(repo.movies.version(id)?.files[0]?.id).toBe("file-a");
    const other = repo.movies.request(
      users[0]!.id,
      { ...movie, tmdbId: 43 },
      policy,
    );
    expect(() => repo.movies.selectVersion(other.targetId, id, 0, {verified:["movie:"+other.targetId]})).toThrow(
      "another movie",
    );
    const fenced = storesForJobs(repo.db, repo.jobs.guarded(() => {
      throw new Error("stale owner");
    }));
    expect(() =>
      fenced.movies.event(target.targetId, a.id, "bad", "available", "stale"),
    ).toThrow("stale owner");
    expect(
      repo.movies.events(target.targetId).some((e) => e.message === "stale"),
    ).toBe(false);
  } finally {
    db.close();
  }
});
