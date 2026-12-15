import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { finalizeJobJournalMigration, openDatabase, runMigrations } from "../../src/db";
import { convertApplication } from "../../src/db/lifecycle/application";
import { usesLifecycle } from "../../src/db/lifecycle/installation";
import { BooksRepo } from "../../src/repo";

function fixture() {
  const root = mkdtempSync(join(tmpdir(), "podible-first-boot-"));
  return {
    file: join(root, "app.sqlite"),
    [Symbol.dispose]() { rmSync(root, { recursive: true, force: true }); },
  };
}

function schema(db: Database) {
  return db.query<{ name: string; type: string; sql: string }, []>(`
    SELECT name,type,sql FROM sqlite_schema WHERE sql IS NOT NULL ORDER BY type,name`)
    .all().map(row => ({ ...row, sql: row.sql.replace(/[ \t]+$/gm, "") }));
}

test("first boot and offline conversion install identical application objects and job constraints", () => {
  using f = fixture();
  using converted = new Database(":memory:");
  runMigrations(converted);
  finalizeJobJournalMigration(converted);
  convertApplication(converted);
  using fresh = openDatabase(f.file);
  expect(usesLifecycle(fresh)).toBe(true);
  expect(schema(fresh)).toEqual(schema(converted));
  const migrations = (db: Database) => db.query("SELECT id FROM schema_migrations ORDER BY id").values();
  expect(migrations(fresh)).toEqual(migrations(converted));
  expect(fresh.query("PRAGMA foreign_keys").values()).toEqual([[1]]);
  expect(fresh.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
  expect(fresh.query("PRAGMA foreign_key_check").values()).toEqual([]);
  const repo = new BooksRepo(fresh);
  const job = repo.createJob({ type:"metadata_hydration" });
  expect(() => fresh.run("UPDATE jobs SET acquisition_id='missing' WHERE id=?", [job.id])).toThrow(/FOREIGN KEY/);
  using worker = openDatabase(f.file);
  expect(new BooksRepo(worker).getJob(job.id)).toEqual(job);
  expect(usesLifecycle(worker)).toBe(true);
});

test("an existing pre-cutover database is never converted, even with no library entries", () => {
  using f = fixture();
  {
    using source = new Database(f.file);
    runMigrations(source);
    new BooksRepo(source);
    source.run("INSERT INTO app_state VALUES ('sentinel','untouched','test')");
  }
  using reopened = openDatabase(f.file);
  expect(usesLifecycle(reopened)).toBe(false);
  expect(reopened.query("SELECT type FROM sqlite_schema WHERE name='movie_requests'").values()).toEqual([["table"]]);
  expect(reopened.query("SELECT * FROM app_state").values()).toContainEqual(["sentinel","untouched","test"]);
});

for (const [name,sql] of [
  ["missing request store", "CREATE TABLE lifecycle_installation(revision INTEGER)"],
  ["inventory without installation marker", "CREATE TABLE lifecycle_requests(id TEXT)"],
  ["unknown revision", "CREATE TABLE lifecycle_requests(id TEXT); CREATE TABLE lifecycle_installation(revision INTEGER); INSERT INTO lifecycle_installation VALUES(999)"],
] as const) test("startup refuses " + name + " without attempting legacy migrations", () => {
  using f = fixture();
  using source = new Database(f.file);
  source.exec(sql);
  const before = schema(source);
  expect(() => openDatabase(f.file)).toThrow(/lifecycle/);
  expect(schema(source)).toEqual(before);
});
