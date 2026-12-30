import { claimOperation } from "../fixtures/operation-row";
import { Operations } from "@podible/operations/store";
import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { initializeApplication } from "../../src/db";
import { OperationStore } from "../../src/db/operations";
import { LostLease } from "../../src/runtime/lease";

const limits = { concurrency: 1, leaseMs: 10 };

function withDatabase(run: (path: string) => void) {
  const root = mkdtempSync(join(tmpdir(), "operation-recovery-"));
  const path = join(root, "app.sqlite");
  try {
    {
      using db = new Database(path);
      db.exec("PRAGMA journal_mode=WAL");
      initializeApplication(db);
      db.exec("CREATE TABLE effects (id TEXT PRIMARY KEY)");
      new OperationStore(db, () => {}, () => 100).enqueue("one", "fixture", "start", {});
    }
    run(path);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

test("claim holds the SQLite writer lock before the guard and a veto leaves the row ready", () => {
  withDatabase(path => {
    using db = new Database(path);
    using other = new Database(path);
    other.exec("PRAGMA busy_timeout=0");
    const peer = new OperationStore(other, () => {}, () => 100);
    const guarded = new OperationStore(db, () => {
      expect(() => other.exec("BEGIN IMMEDIATE")).toThrow("locked");
      expect(peer.get("one")?.status).toBe("ready");
      throw new Error("revoked");
    }, () => 100);
    expect(() => claimOperation(guarded, "fixture", limits)).toThrow("revoked");
    expect(claimOperation(peer, "fixture", limits)?.id).toBe("one");
  });
});

test.each(["during", "after"])("process killed %s advance: domain effects and lease commit together", crash => {
  withDatabase(path => {
    const child = Bun.spawnSync([process.execPath, join(import.meta.dir, "../fixtures/operation-crash.ts"), path, crash]);
    expect(child.signalCode, child.stderr.toString()).toBe("SIGKILL");

    using db = new Database(path);
    let now = 109;
    const ops = new OperationStore(db, () => {}, () => now);
    expect(ops).toBeInstanceOf(Operations);
    const effects = () => db.query("SELECT id FROM effects").all();
    expect(claimOperation(ops, "fixture", limits)).toBeNull();
    now = 110;
    if (crash === "after") {
      expect(ops.get("one")).toMatchObject({ status: "done", lease: null, state_json: null });
      expect(claimOperation(ops, "fixture", limits)).toBeNull();
    } else {
      expect(effects()).toEqual([]);
      const stale = ops.get("one")!;
      expect(stale).toMatchObject({ status: "running", stage: "publish", state_json: '{"cursor":1}', due_ms: 110 });
      const claim = claimOperation(ops, "fixture", limits)!;
      expect(claim.lease).not.toBe(stale.lease);
      expect(claim).toMatchObject({ stage: "publish", state_json: '{"cursor":1}', failures: 0 });
      ops.advance(claim, () => {
        db.exec("INSERT INTO effects VALUES ('published')");
        return { to: "done" };
      });
    }
    expect(effects()).toEqual([{ id: "published" }]);
  });
});

test("expiry, failed retry and cancellation fence old owners without losing the latest checkpoint", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  let now = 100;
  const ops = new OperationStore(db, () => {}, () => now);
  ops.enqueue("one", "fixture", "start", {});
  const old = claimOperation(ops, "fixture", limits)!;
  ops.checkpoint(old, { cursor: 1 }, "resume");
  now = old.due_ms;
  expect(ops.renew(old, 10)).toBe(false);
  expect(() => ops.checkpoint(old, {})).toThrow(LostLease);
  const owner = claimOperation(ops, "fixture", limits)!;
  ops.checkpoint(owner, { cursor: 2 });
  expect(ops.advance(owner, () => ({ to: "retry", reason: "offline", limit: 1, at: 500 }))).toBe("failed");
  expect(ops.cancel("one")).toBe(false);
  expect(ops.retryFailed("other", "one")).toBe(false);
  expect(ops.retryFailed("fixture", "one")).toBe(true);
  const retry = claimOperation(ops, "fixture", limits)!;
  expect(retry).toMatchObject({ stage: "resume", state_json: '{"cursor":2}', failures: 0, failure: null });
  expect(ops.retryFailed("fixture", "one")).toBe(false);
  expect(ops.cancel("one")).toBe(true);
  for (const stale of [old, owner, retry]) {
    expect(() => ops.checkpoint(stale, {})).toThrow(LostLease);
    expect(ops.renew(stale, 10)).toBe(false);
    expect(() => ops.advance(stale, () => { throw new Error("must not run"); })).toThrow(LostLease);
  }
  expect(ops.get("one")).toMatchObject({ status: "cancelled", lease: null, state_json: '{"cursor":2}' });
});

test("a nested cancellation invalidates the final lease fence and rolls back the whole advance", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const ops = new OperationStore(db, () => {}, () => 100);
  ops.enqueue("one", "fixture", "start", {});
  const claim = claimOperation(ops, "fixture", limits)!;
  expect(() => ops.advance(claim, () => {
    ops.enqueue("two", "fixture", "start", {});
    ops.cancel(claim.id);
    return { to: "done" };
  })).toThrow(LostLease);
  expect(ops.get("two")).toBeNull();
  expect(ops.get("one")).toEqual(claim);
});
