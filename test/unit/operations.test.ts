import { claimOperation } from "../fixtures/operation-row";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { initializeApplication } from "../../src/db";
import { LostLease } from "../../src/runtime/lease";
import { OperationStore } from "../../src/db/operations";

const limits = { concurrency: 1, leaseMs: 10 };
const kind = "fixture";
test("stage state survives retry and lease loss but never bleeds into another stage", () => {
  using f = fixture();
  const first = claimOperation(f.a, kind, limits)!;
  f.a.advance(first, () => ({ to: "waiting", stage: "search", deadline: 120, state: { v: 1, round: 110 } }));
  f.tick(20);
  const stale = claimOperation(f.b, kind, limits)!;
  f.tick(10);
  const fresh = claimOperation(f.a, kind, limits)!;
  expect(() => f.b.checkpoint(stale, { n: 1 }, "other")).toThrow(LostLease);
  expect(() => f.b.advance(stale, () => ({ to: "done" }))).toThrow(LostLease);
  f.a.advance(fresh, () => ({ to: "retry", reason: "timeout", limit: 2, at: 140 }));
  f.tick(10);
  const retry = claimOperation(f.b, kind, limits)!;
  expect(retry.input_json).toBe(first.input_json);
  expect(JSON.parse(retry.state_json!)).toEqual({ v: 1, round: 110 });
  expect(() => f.b.advance(retry, () => ({ to: "ready", stage: "invalid", state: { n: NaN } }))).toThrow();
  expect(() => f.b.advance(retry, () => ({ to: "waiting", stage: "invalid", deadline: Infinity }))).toThrow();
  f.b.advance(retry, () => ({ to: "ready", stage: "publish" }));
  expect(claimOperation(f.a, kind, limits)!.state_json).toBeNull();
});

function fixture() {
  const root = mkdtempSync(join(tmpdir(), "operation-"));
  const file = join(root, "app.sqlite");
  const db = new Database(file);
  initializeApplication(db);
  db.exec("CREATE TABLE effects (id TEXT PRIMARY KEY)");
  const second = new Database(file);
  let now = 100;
  const store = (conn: Database) => new OperationStore(conn, () => {}, () => now);
  const a = store(db), b = store(second);
  a.enqueue("one", kind, "observe", { id: 1 });
  return { a, b, db, tick: (ms: number) => { now += ms; },
    [Symbol.dispose]() { second.close(); db.close(); rmSync(root, { recursive: true, force: true }); } };
}

test("a deferral resumes the last checkpoint without consuming or forgiving a failure", () => {
  using f = fixture();
  const {a,b} = f;
  const first = claimOperation(a, kind, limits)!;
  a.advance(first, () => ({ to: "retry", reason: "offline", limit: 2, at: 100 }));
  const claim = claimOperation(b, kind, limits)!;
  b.checkpoint(claim, { page: 3 });
  a.wake(first.id);
  expect(() => b.advance(claim, () => ({ to: "defer", at: NaN }))).toThrow("Invalid operation timing");
  b.advance(claim, () => ({ to: "defer", at: 130 }));
  a.wake(first.id);
  const held = { stage: first.stage, input_json: first.input_json, state_json: '{"page":3}', failures: 1, failure: "offline" };
  expect(a.get(first.id)).toMatchObject({ ...held, status: "ready", lease: null, due_ms: 130 });
  f.tick(29);
  expect(claimOperation(a, kind, limits)).toBeNull();
  f.tick(1);
  const retry = claimOperation(a, kind, limits)!;
  expect(retry).toMatchObject(held);
  // New evidence can wake a subscription even when it races the commit.
  b.wake(first.id);
  a.advance(retry, () => ({ to: "defer", at: 200, wakeable: true }));
  expect(b.get(first.id)).toMatchObject({ ...held, status: "waiting", lease: null, due_ms: 130 });
  const last = claimOperation(b, kind, limits)!;
  expect(a.cancel(first.id)).toBe(true);
  expect(() => b.advance(last, () => ({ to: "defer", at: 300 }))).toThrow(LostLease);
  expect(a.get(first.id)?.status).toBe("cancelled");
});

test("two connections share limits, renewal, reclaim, cancellation and fencing", () => {
  using f = fixture();
  const { a, b } = f;
  expect(a.enqueue("one", kind, "observe", { id: 1 })).toBe(false);
  expect(() => a.enqueue("one", kind, "observe", { id: 2 })).toThrow("Conflicting");
  const old = claimOperation(a, kind, limits)!;
  b.enqueue("two", kind, "start", {});
  expect(claimOperation(b, kind, limits)).toBeNull();
  f.tick(7);
  expect(a.renew(old, 10)).toBe(true);
  f.tick(4);
  expect(claimOperation(b, kind, limits)).toBeNull();
  f.tick(6);
  const fresh = claimOperation(b, kind, { ...limits, id: "one" })!;
  expect(fresh.lease).not.toBe(old.lease);
  expect(a.renew(old, 10)).toBe(false);
  expect(() => a.advance(old, () => ({ to: "done" }))).toThrow(LostLease);
  expect(a.cancel("one")).toBe(true);
  expect(() => b.advance(fresh, () => ({ to: "done" }))).toThrow(LostLease);
  expect(claimOperation(a, kind, limits)?.id).toBe("two");
});

test("no lost wake either side of committing a wait; deadline also resumes", () => {
  using f = fixture();
  for (const signal of ["before", "after", "timeout"]) {
    const claim = claimOperation(f.a, kind, limits)!;
    if (signal === "before") f.b.wake("one");
    f.a.advance(claim, () => ({ to: "waiting", stage: signal, deadline: 200 }));
    if (signal !== "before") expect(claimOperation(f.b, kind, limits)).toBeNull();
    if (signal === "after") f.b.wake("one");
    if (signal === "timeout") f.tick(100);
    expect(f.b.get("one")?.stage).toBe(signal);
  }
  const last = claimOperation(f.b, kind, limits)!;
  f.b.advance(last, () => ({ to: "done" }));
  expect(f.a.wake("one")).toBe(false);
  expect(f.a.prune(201)).toBe(1);
});

test("domain writes roll back with failed or expired advances; retries respect time and budget", () => {
  using f = fixture();
  const claim = claimOperation(f.a, kind, limits)!;
  expect(() => f.a.advance(claim, () => {
    f.db.exec("INSERT INTO effects VALUES ('before')");
    throw new Error("crash");
  })).toThrow("crash");
  expect(() => f.a.advance(claim, () => {
    f.db.exec("INSERT INTO effects VALUES ('late')");
    f.tick(10);
    return { to: "done" };
  })).toThrow(LostLease);
  expect(f.db.query("SELECT * FROM effects").all()).toEqual([]);
  const retry = () => f.b.advance(claimOperation(f.b, kind, limits)!, () => ({ to: "retry", at: 150, limit: 2, reason: "offline" }));
  retry();
  f.a.wake("one");
  expect(claimOperation(f.a, kind, limits)).toBeNull();
  f.tick(40);
  retry();
  expect(f.a.get("one")).toMatchObject({ status: "failed", failures: 2, failure: "offline" });
  expect(claimOperation(f.b, kind, limits)).toBeNull();
  expect(f.a.prune(200)).toBe(0);
});
