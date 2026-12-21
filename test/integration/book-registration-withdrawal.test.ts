import { expect, test } from "bun:test";
import type { Database } from "bun:sqlite";
import { initializeApplication, openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";

function fixture(db: Database) {
  const repo = testStores(db);
  const reader = (name: string) =>
    repo.identity.upsertUser({ provider: "local", providerUserId: name, username: name }).id;
  const first = reader("first"), second = reader("second");
  const bookId = repo.catalog.createBook({ title: "Pinned", author: "Author", addedByUserId: first }).id;
  function start(book = bookId, oneShot = false, media: "audio" | "ebook" = "audio", rejectedGuid?: string) {
    const job = repo.jobs.createJob({ type: "acquire", bookId: book,
      payload: { bookId: book, media: [media], oneShot, ...(rejectedGuid && { rejectedGuids: [rejectedGuid] }) } });
    const id = repo.jobs.getJobExecution(job.id)!.run_id;
    const claim = repo.operations.claim("acquire", { id, concurrency: 1, leaseMs: 30_000 })!;
    const pin = (digit: string) => ({
      rankingId: digit.repeat(64), approved: { position: 0, assessment: null },
      adding: { part: 0, key: "offer-" + digit, baseline: digit.repeat(64),
        clientId: "fixture", rootToken: "token", rootPath: "/fixture",
        cache: { row: Number(digit), keyDigest: digit.repeat(64), infoHash: digit.repeat(40) } },
    });
    const state = { v: 1, book, selection: pin(media === "audio" ? "1" : "2") };
    const fail = (limit = 1) => repo.operations.advance(claim, () => ({
      to: "retry", limit, at: Date.now() + 60_000, reason: "lost add reply",
    }));
    return { job, id, claim, state, fail };
  }
  return { repo, first, second, bookId, start };
}

for (const layout of ["fresh", "restart"]) {
  test(`last withdrawal retries the failed discovery once with both original pins (${layout})`, () => {
    using db = openDatabase(":memory:");
    const { repo, first, second, bookId, start } = fixture(db);
    repo.catalog.recordRequest(bookId, second);
    const owners = (["audio", "ebook"] as const).map(media => {
      const owner = start(bookId, false, media);
      repo.operations.checkpoint(owner.claim, owner.state, "register");
      expect(owner.fail()).toBe("failed");
      return owner;
    });
    if (layout === "restart") {
      initializeApplication(db);
    }
    const current = testStores(db);
    const snapshot = () => owners.map(owner => current.operations.get(owner.id)!);
    const failed = snapshot();
    expect(current.catalog.withdrawRequest(bookId, first)).toBe(true);
    expect(snapshot()).toEqual(failed);
    expect(() => current.jobs.transaction(() => {
      current.catalog.withdrawRequest(bookId, second);
      for (const owner of owners) expect(current.jobs.getJobStatus(owner.job.id)).toBe("queued");
      throw new Error("rollback withdrawal");
    })).toThrow("rollback withdrawal");
    expect(snapshot()).toEqual(failed);
    expect(current.catalog.withdrawRequest(bookId, second)).toBe(true);
    const ready = snapshot();
    expect(ready).toMatchObject(failed.map(({state_json}) => ({ status: "ready", stage: "settle-add", state_json })));
    expect(current.catalog.withdrawRequest(bookId, second)).toBe(false);
    expect(snapshot()).toEqual(ready);
    expect(current.jobs.listJobsByType("acquire").map(job => job.id).sort()).toEqual(owners.map(owner => owner.job.id).sort());
    for (const {id,state_json,input_json} of failed)
      expect(current.operations.claim("acquire", { id, concurrency: 2, leaseMs: 30_000 }))
        .toMatchObject({ id, state_json, input_json });
  });
}

test("withdrawal settles cooling adds and cancels provider waits without touching unrelated or independent work", () => {
  using db = openDatabase(":memory:");
  const { repo, first, bookId, start } = fixture(db);
  const other = start(repo.catalog.createBook({ title: "Other", author: "Author", addedByUserId: first }).id);
  repo.operations.checkpoint(other.claim, other.state, "register");
  other.fail();
  const manual = start(bookId, true);
  repo.operations.checkpoint(manual.claim, manual.state, "register");
  manual.fail();
  const unknown = start(bookId, false, "audio", "previous-unknown");
  repo.operations.checkpoint(unknown.claim, unknown.state, "register");
  unknown.fail();
  const search = start();
  search.fail();
  const delayed = start();
  repo.operations.checkpoint(delayed.claim, delayed.state, "register");
  delayed.fail(2);
  const cooldown = start(bookId, false, "ebook");
  repo.operations.advance(cooldown.claim, () => ({ to: "waiting", stage: "wait-provider",
    deadline: Date.now() + 60_000, state: { v: 1, book: bookId } }));
  const archived = start(bookId, false, "audio", "previous-archived");
  repo.operations.checkpoint(archived.claim, archived.state, "register");
  archived.fail();
  expect(new Set([manual, unknown, search, delayed, cooldown, archived].map(owner => owner.job.id)).size).toBe(6);
  // Damage historical ownership only after admission has checked all live reservations.
  db.run("UPDATE lifecycle_acquisitions SET authority='unknown' WHERE id=?", ["discovery:" + unknown.job.id]);
  db.run(`CREATE TABLE terminal_history AS
    SELECT j.id AS job_id,e.run_id,j.execution_generation AS generation,j.type,'failed' AS status,
      j.created_at AS updated_at,NULL AS error,1 AS attempt_count,NULL AS failure_json
    FROM jobs j JOIN job_executions e ON e.job_id=j.id WHERE j.id=?`, [archived.job.id]);
  db.run("DELETE FROM operations WHERE id=?", [archived.id]);
  const current = testStores(db);
  const operations = () => db.query<{id:string},[string,string]>(
    "SELECT * FROM operations WHERE id NOT IN (?,?) ORDER BY id").all(delayed.id,cooldown.id);
  const before = operations();
  const withdrawn = Date.now();
  expect(current.catalog.withdrawRequest(bookId, first)).toBe(true);
  const reviews = current.jobs.listJobsByType("torrent_stewardship_collect");
  expect(reviews).toHaveLength(1);
  const review = reviews[0]!;
  const {operationId} = JSON.parse(review.payload_json!);
  expect(current.jobs.jobDedupeKey(review.id)).toBe(`retirement:${operationId}:book:${bookId}`);
  const run = current.jobs.getJobExecution(review.id)!.run_id;
  const wake = current.operations.get(run)!;
  expect(wake).toMatchObject({kind:review.type,stage:"maintain",status:"ready",lease:null});
  expect(JSON.parse(wake.input_json)).toMatchObject({jobId:review.id});
  expect(wake.due_ms).toBeGreaterThanOrEqual(withdrawn + 30 * 86_400_000);
  expect(wake.due_ms).toBeLessThanOrEqual(Date.now() + 30 * 86_400_000);
  const after = operations();
  expect(after).toHaveLength(before.length+1);
  expect(after.filter(row=>row.id!==run)).toEqual(before);
  expect(current.operations.get(delayed.id)).toMatchObject({stage:"settle-add",status:"ready"});
  expect(current.operations.get(cooldown.id)?.status).toBe("cancelled");
  expect(current.jobs.getJobStatus(archived.job.id)).toBe("failed");
  expect(current.jobs.getJobExecution(archived.job.id)?.run_id).toBe(archived.id);
});

test("last withdrawal before retry exhaustion hands off to settlement exactly once", () => {
  using db = openDatabase(":memory:");
  const { repo, first, bookId, start } = fixture(db);
  const owner = start();
  repo.operations.checkpoint(owner.claim,owner.state,"register");
  expect(repo.catalog.withdrawRequest(bookId,first)).toBe(true);
  expect(repo.operations.get(owner.id)?.lease).toBeNull();
  expect(() => owner.fail()).toThrow("lease expired or revoked");
  const current = repo.operations.claim("acquire",{id:owner.id,concurrency:1,leaseMs:30_000})!;
  expect(current.stage).toBe("settle-add");
  expect(JSON.parse(current.state_json!)).toEqual(owner.state);
  expect(repo.operations.advance(current,() => ({to:"retry",limit:1,at:Date.now(),reason:"offline"}))).toBe("failed");
  expect(repo.jobs.bookReservations(bookId,["ebook","audio"])).toEqual([]);
  expect(repo.operations.get(owner.id)).toMatchObject({status:"failed",stage:"settle-add",state_json:current.state_json});
});

test("raw cancellation cannot discard an unsettled book registration", () => {
  using db = openDatabase(":memory:");
  const { repo, start } = fixture(db);
  const owner = start();
  repo.operations.checkpoint(owner.claim, owner.state, "register");
  const before = repo.operations.get(owner.id);
  expect(() => repo.jobs.markJobCancelled(owner.job.id)).toThrow("Unsettled book registration");
  expect(repo.operations.get(owner.id)).toEqual(before);
  repo.operations.checkpoint(owner.claim, { v: 1, book: owner.state.book }, "select");
  expect(repo.jobs.markJobCancelled(owner.job.id).status).toBe("cancelled");
});
