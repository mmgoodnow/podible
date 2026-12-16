import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { measureWindow } from "../../scripts/architecture-window";
import { installPreCutoverSchema } from "../fixtures/pre-cutover";
import { finalizeJobJournalMigration } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";

const start = "2026-12-01T00:00:00.000Z", end = "2026-12-08T00:00:00.000Z";

function state(db: Database, key: string, value: unknown) {
  db.run("INSERT OR REPLACE INTO app_state(key,value_json,updated_at) VALUES(?,?,?)", [key, JSON.stringify(value), start]);
}

function pair() {
  const root = mkdtempSync(join(tmpdir(), "podible-window-"));
  const a = join(root, "first"), b = join(root, "last");
  for (const path of [a, b]) {
    using db = new Database(path);
    installPreCutoverSchema(db);
    finalizeJobJournalMigration(db);
    state(db, "job-journal-namespace", "fixture-private");
    state(db, "agent-usage:v1", { "private": { calls: path === a ? 6 : 9, usd: path === a ? 1 : 1.25, missing: 1, unpriced: 0 } });
    state(db, "acquisition-latency:v1", { tv: { complete_to_ready: path === a ?
      { count: 3, sum: 120 } : { count: 5, sum: 160 } } });
  }
  return { a, b, read: () => measureWindow(a, b, start, end), [Symbol.dispose]() { rmSync(root, { recursive: true }); } };
}

test("soak counters use deltas, pending is not rejection and the end is exclusive", () => {
  using f = pair();
  expect(f.read().reuse.yield).toBeNull();
  {
    using db = new Database(f.b);
    db.exec(`
      INSERT INTO movies(id,tmdb_id,metadata_json,updated_at) VALUES(1,101,'{}','${start}');
      INSERT INTO movie_targets(id,movie_id,policy_key,policy_json,created_at) VALUES(1,1,'default','{}','${start}');
      INSERT INTO movie_acquisitions(id,target_id,reason,created_at,finished_at) VALUES(1,1,'initial','${start}','${start}');
      INSERT INTO acquisition_latency_receipts(media,acquisition_id) VALUES('movie',1);
      INSERT INTO books(id,title,author,added_at,updated_at) VALUES(1,'private','private','${start}','${start}');
      INSERT INTO releases(id,book_id,provider,title,media_type,info_hash,url,snatched_at,status,updated_at)
        VALUES(1,1,'fixture','private','audio','${"a".repeat(40)}','https://fixture.invalid','${start}','imported','${start}');
    `);
    for (const [id, kind, createdAt] of [["1", "seeding", start], ["2", "skipped", start],
      ["3", null, start], ["4", "seeding", end]] as const) {
      state(db, "cross-seed:operation:" + id, { createdAt, outcome: kind ? { kind } : null });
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
  // The window may straddle cutover. Neither report should upgrade its inputs.
  { using db = new Database(f.b); convertApplication(db); }
  const converted = readFileSync(f.b);
  expect(f.read()).toEqual(report);
  expect(readFileSync(f.b).equals(converted)).toBe(true);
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
