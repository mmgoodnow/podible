import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { measureWindow } from "../../scripts/architecture-window";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";

const start = "2026-12-01T00:00:00.000Z", end = "2026-12-08T00:00:00.000Z";

function state(db: Database, key: string, value: unknown) {
  db.run("INSERT OR REPLACE INTO app_state(key,value_json,updated_at) VALUES(?,?,?)", [key, JSON.stringify(value), start]);
}

function pair() {
  const root = mkdtempSync(join(tmpdir(), "podible-window-"));
  const a = join(root, "first"), b = join(root, "last");
  for (const path of [a, b]) {
    using db = openDatabase(":memory:");
    state(db, "job-journal-namespace", "fixture-private");
    state(db, "agent-usage:v1", { "private": { calls: path === a ? 6 : 9, usd: path === a ? 1 : 1.25, missing: 1, unpriced: 0 } });
    state(db, "acquisition-latency:v1", { tv: { complete_to_ready: path === a ?
      { count: 3, sum: 120 } : { count: 5, sum: 160 } } });
    db.run("VACUUM INTO ?", [path]);
  }
  return { a, b, read: () => measureWindow(a, b, start, end), [Symbol.dispose]() { rmSync(root, { recursive: true }); } };
}

test("soak counters use deltas, pending is not rejection and the end is exclusive", () => {
  using f = pair();
  expect(f.read().reuse.yield).toBeNull();
  {
    using db = new Database(f.b);
    const repo = testStores(db);
    const bookId = repo.catalog.createBook({title:"private",author:"private"}).id;
    const release = repo.bookReleases.create({bookId,provider:"fixture",title:"private",mediaType:"audio",
      infoHash:"a".repeat(40),url:"https://fixture.invalid",status:"imported"});
    db.run("UPDATE lifecycle_acquisitions SET created_at=? WHERE id=?", [start,"book:"+release.id]);
    db.exec(`
      INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(1,101,'{}','${start}');
      INSERT INTO lifecycle_publication_scopes(id) VALUES('movie:1');
      INSERT INTO movie_target_keys(id,movie_id,policy_key,policy_json,created_at) VALUES(1,1,'default','{}','${start}');
      INSERT INTO movie_attempt_keys(id,target_id) VALUES(1,1);
      INSERT INTO lifecycle_acquisitions(id,reason,status,created_at,finished_at)
        VALUES('movie:1','initial','finished','${start}','${start}');
      INSERT INTO acquisition_latency_receipts(media,acquisition_id) VALUES('movie',1);
    `);
    for (const [id, kind, createdAt] of [["1", "seeding", start], ["2", "skipped", start],
      ["3", null, start], ["4", "seeding", end]] as const) {
      db.run("INSERT INTO lifecycle_reuse_operations(operation_id,value_json,updated_at) VALUES(?,?,?)",
        [id,JSON.stringify({command:{operationId:id},createdAt,outcome:kind ? {kind} : null}),createdAt]);
    }
  }
  const original = readFileSync(f.b);
  const report = f.read();
  expect(readFileSync(f.b).equals(original)).toBe(true);
  expect(report).toMatchObject({
    tv: { samples: 2, meanCompleteToReadySeconds: 20 },
    movie: { samples: 0, meanCompleteToReadySeconds: null, cohort: { created: 1, published: 1, unfinished: 0 } },
    audio: { snatched: 1, imported: 1, failed: 0 },
    cost: { estimatedUsd: 0.25, calls: 3, missing: 0, unpriced: 0 },
    reuse: { candidates: 3, pending: 1, decided: 2, seeding: 1, yield: 0.5 },
  });
  expect(JSON.stringify(report)).not.toContain("private");
  expect(f.read()).toEqual(report);
  expect(readFileSync(f.b).equals(original)).toBe(true);
});

test("soak refuses reversed counters, other installations and open snapshots", () => {
  using f = pair();
  expect(() => measureWindow(f.b, f.a, start, end)).toThrow("reset");
  {
    using db = new Database(f.b);
    state(db, "job-journal-namespace", "other");
  }
  expect(f.read).toThrow("Different installations");
  writeFileSync(f.a + "-wal", "");
  expect(f.read).toThrow("closed backups");
});
