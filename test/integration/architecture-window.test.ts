import { fixtureMovie } from "../fixtures/movie-services";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { measureWindow } from "../../scripts/architecture-window";
import { runMigrations } from "../../src/db/offline-migrations";
import { BooksRepo } from "../../src/repo";

const start = "2026-12-01T00:00:00.000Z", end = "2026-12-08T00:00:00.000Z";

function pair() {
  const root = mkdtempSync(join(tmpdir(), "podible-window-"));
  const a = join(root, "first"), b = join(root, "last");
  for (const path of [a, b]) {
    using db = new Database(path);
    runMigrations(db);
    const repo = new BooksRepo(db);
    repo.setJsonState("job-journal-namespace", "fixture-private");
    repo.setJsonState("agent-usage:v1", { "private": { calls: path === a ? 6 : 9, usd: path === a ? 1 : 1.25, missing: 1, unpriced: 0 } });
    repo.setJsonState("acquisition-latency:v1", { tv: { complete_to_ready: path === a ?
      { count: 3, sum: 120 } : { count: 5, sum: 160 } } });
  }
  return { a, b, read: () => measureWindow(a, b, start, end), [Symbol.dispose]() { rmSync(root, { recursive: true }); } };
}

test("soak counters use deltas, pending is not rejection and the end is exclusive", () => {
  using f = pair();
  expect(f.read().reuse.yield).toBeNull();
  {
    using db = new Database(f.b);
    const repo = new BooksRepo(db);
    repo.ensureSettings();
    const user = repo.identity.upsertUser({ provider: "local", providerUserId: "fixture", username: "private", isAdmin: true });
    const request = repo.movies.request(user.id, fixtureMovie, repo.getSettings().movies.qualityPolicy);
    const acquisition = repo.movies.startAcquisition(request.targetId, "initial", () =>
      repo.createJob({ type: "movie_acquire" }).id).acquisition;
    repo.claimAcquisitionLatency("movie", acquisition.id);
    db.query("UPDATE movie_acquisitions SET created_at=?,finished_at=?").run(start, start);
    const book = repo.catalog.createBook({ title: "private", author: "private" });
    repo.bookReleases.create({ bookId: book.id, provider: "fixture", title: "private", mediaType: "audio",
      infoHash: "a".repeat(40), url: "https://fixture.invalid", status: "imported" });
    db.query("UPDATE releases SET snatched_at=?").run(start);
    for (const [id, kind, createdAt] of [["1", "seeding", start], ["2", "skipped", start],
      ["3", null, start], ["4", "seeding", end]] as const) {
      repo.setJsonState("cross-seed:operation:" + id, { createdAt, outcome: kind ? { kind } : null });
    }
  }
  const report = f.read();
  expect(report).toMatchObject({
    tv: { samples: 2, meanCompleteToReadySeconds: 20 },
    movie: { samples: 0, meanCompleteToReadySeconds: null, cohort: { created: 1, published: 1, unfinished: 0 } },
    audio: { snatched: 1, imported: 1, failed: 0 },
    cost: { estimatedUsd: 0.25, calls: 3, missing: 0, unpriced: 0 },
    reuse: { candidates: 3, pending: 1, decided: 2, seeding: 1, yield: 0.5 },
  });
  expect(JSON.stringify(report)).not.toContain("private");
});

test("soak refuses reversed counters, other installations and open snapshots", () => {
  using f = pair();
  expect(() => measureWindow(f.b, f.a, start, end)).toThrow("reset");
  {
    using db = new Database(f.b);
    new BooksRepo(db).setJsonState("job-journal-namespace", "other");
  }
  expect(f.read).toThrow("Different installations");
  writeFileSync(f.a + "-wal", "");
  expect(f.read).toThrow("closed backups");
});
