import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { finalizeJobJournalMigration, openDatabase } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { BooksRepo } from "../../src/repo";

function fixture(db: Database) {
  const repo = new BooksRepo(db);
  const reader = (name: string) =>
    repo.identity.upsertUser({ provider: "local", providerUserId: name, username: name }).id;
  const first = reader("first"), second = reader("second");
  const bookId = repo.catalog.createBook({ title: "Pinned", author: "Author", addedByUserId: first }).id;
  function start(book = bookId, oneShot = false) {
    const job = repo.createJob({ type: "acquire", bookId: book,
      payload: { bookId: book, media: ["audio", "ebook"], oneShot } });
    const id = repo.getJobExecution(job.id)!.run_id;
    const claim = repo.operations.claim("acquire", { id, concurrency: 1, leaseMs: 30_000 })!;
    const pin = (digit: string) => ({
      rankingId: digit.repeat(64), approved: { position: 0, assessment: null },
      adding: { part: 0, key: "offer-" + digit, baseline: digit.repeat(64),
        clientId: "fixture", rootToken: "token", rootPath: "/fixture",
        cache: { row: Number(digit), keyDigest: digit.repeat(64), infoHash: digit.repeat(40) } },
    });
    const state = { v: 1, book, audio: pin("1"), ebook: pin("2") };
    const fail = (limit = 1) => repo.operations.advance(claim, () => ({
      to: "retry", limit, at: Date.now() + 60_000, reason: "lost add reply",
    }));
    return { job, id, claim, state, fail };
  }
  return { repo, first, second, bookId, start };
}

for (const layout of ["fresh", "converted"]) {
  test(`last withdrawal retries the failed discovery once with both original pins (${layout})`, () => {
    using db = layout === "fresh" ? openDatabase(":memory:") : new Database(":memory:");
    if (layout === "converted") {
      runMigrations(db);
      finalizeJobJournalMigration(db);
    }
    const { repo, first, second, bookId, start } = fixture(db);
    repo.catalog.recordRequest(bookId, second);
    const owner = start();
    repo.operations.checkpoint(owner.claim, owner.state);
    expect(owner.fail()).toBe("failed");
    if (layout === "converted") convertApplication(db);
    const current = new BooksRepo(db);
    const failed = current.operations.get(owner.id)!;
    expect(current.catalog.withdrawRequest(bookId, first)).toBe(true);
    expect(current.operations.get(owner.id)).toEqual(failed);
    expect(() => current.transaction(() => {
      current.catalog.withdrawRequest(bookId, second);
      expect(current.getJobStatus(owner.job.id)).toBe("queued");
      throw new Error("rollback withdrawal");
    })).toThrow("rollback withdrawal");
    expect(current.operations.get(owner.id)).toEqual(failed);
    expect(current.catalog.withdrawRequest(bookId, second)).toBe(true);
    const ready = current.operations.get(owner.id)!;
    expect(ready).toMatchObject({ status: "ready", stage: "settle-add", state_json: failed.state_json });
    expect(current.catalog.withdrawRequest(bookId, second)).toBe(false);
    expect(current.operations.get(owner.id)).toEqual(ready);
    expect(current.listJobsByType("acquire").map(job => job.id)).toEqual([owner.job.id]);
    expect(current.operations.claim("acquire", { id: owner.id, concurrency: 1, leaseMs: 30_000 }))
      .toMatchObject({ id: owner.id, state_json: failed.state_json, input_json: failed.input_json });
  });
}

test("withdrawal leaves unrelated, independent, unpinned, cooling and archived discovery alone", () => {
  using db = openDatabase(":memory:");
  const { repo, first, bookId, start } = fixture(db);
  const other = start(repo.catalog.createBook({ title: "Other", author: "Author", addedByUserId: first }).id);
  repo.operations.checkpoint(other.claim, other.state);
  other.fail();
  const manual = start(bookId, true);
  repo.operations.checkpoint(manual.claim, manual.state);
  manual.fail();
  const unknown = start();
  repo.operations.checkpoint(unknown.claim, unknown.state);
  unknown.fail();
  db.run("UPDATE lifecycle_acquisitions SET authority='unknown' WHERE id=?", ["discovery:" + unknown.job.id]);
  const search = start();
  search.fail();
  const delayed = start();
  repo.operations.checkpoint(delayed.claim, delayed.state);
  delayed.fail(2);
  const cooldown = start();
  repo.operations.advance(cooldown.claim, () => ({ to: "waiting", stage: "wait-provider",
    deadline: Date.now() + 60_000, state: { ...cooldown.state, waiting: ["ebook"] } }));
  const archived = start();
  repo.operations.checkpoint(archived.claim, archived.state);
  archived.fail();
  db.run(`CREATE TABLE terminal_history AS
    SELECT j.id AS job_id,e.run_id,j.execution_generation AS generation,j.type,'failed' AS status,
      j.created_at AS updated_at,NULL AS error,1 AS attempt_count,NULL AS failure_json
    FROM jobs j JOIN job_executions e ON e.job_id=j.id WHERE j.id=?`, [archived.job.id]);
  db.run("DELETE FROM operations WHERE id=?", [archived.id]);
  const current = new BooksRepo(db);
  const operations = () => db.query("SELECT * FROM operations ORDER BY id").all();
  const before = operations();
  expect(current.catalog.withdrawRequest(bookId, first)).toBe(true);
  expect(operations()).toEqual(before);
  expect(current.getJobStatus(archived.job.id)).toBe("failed");
  expect(current.getJobExecution(archived.job.id)?.run_id).toBe(archived.id);
});

test("last withdrawal before retry exhaustion hands off to settlement exactly once", () => {
  using db = openDatabase(":memory:");
  const { repo, first, bookId, start } = fixture(db);
  const owner = start();
  repo.operations.checkpoint(owner.claim,owner.state);
  expect(repo.catalog.withdrawRequest(bookId,first)).toBe(true);
  expect(repo.operations.get(owner.id)?.lease).toBe(owner.claim.lease);
  expect(owner.fail()).toBe("ready");
  const current = repo.operations.claim("acquire",{id:owner.id,concurrency:1,leaseMs:30_000})!;
  expect(current.stage).toBe("settle-add");
  expect(JSON.parse(current.state_json!)).toEqual(owner.state);
  expect(repo.operations.advance(current,() => ({to:"retry",limit:1,at:Date.now(),reason:"offline"}))).toBe("failed");
  expect(repo.bookReservations(bookId,["ebook","audio"])).toEqual([]);
  expect(repo.operations.get(owner.id)).toMatchObject({status:"failed",stage:"settle-add",state_json:current.state_json});
});

test("raw cancellation cannot discard an unsettled book registration", () => {
  using db = openDatabase(":memory:");
  const { repo, start } = fixture(db);
  const owner = start();
  repo.operations.checkpoint(owner.claim, owner.state);
  const before = repo.operations.get(owner.id);
  expect(() => repo.markJobCancelled(owner.job.id)).toThrow("Unsettled book registration");
  expect(repo.operations.get(owner.id)).toEqual(before);
  repo.operations.checkpoint(owner.claim, { v: 1, book: owner.state.book });
  expect(repo.markJobCancelled(owner.job.id).status).toBe("cancelled");
});
