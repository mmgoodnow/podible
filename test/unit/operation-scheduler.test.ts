import { claimOperation } from "../fixtures/operation-row";
import { expect, test } from "bun:test";
import { mkdtempDisposableSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { openDatabase } from "../../src/db";
import { LostLease } from "../../src/runtime/lease";
import { opaqueSchedule } from "../fixtures/opaque-schedule";

test("an opaque third registration shares priority, limits, due times and leases", () => {
  using root = mkdtempDisposableSync(join(tmpdir(), "opaque-claims-"));
  using db = openDatabase(join(root.path, "opaque.db"));
  using other = openDatabase(db.filename);
  let now = 100;
  const a = opaqueSchedule(db, () => now), b = opaqueSchedule(other, () => now);
  const limits = [{ key: "desk", max: 2 }, { key: "brush", max: 1 }];
  a.enqueue("a", 0, { limits });
  a.enqueue("b", 1, { limits, priority: 20 }, 120);
  a.enqueue("Ω", 2, { limits, priority: 8 });
  // Neither the SQL order, the registration name nor id sorts first.
  const first = a.scheduler.claim()!;
  expect(first.claim.id).toBe("Ω");
  expect(first.binding).toBe("zinc");
  expect(b.scheduler.claim()).toBeNull();
  a.enqueue("unrelated", 1, { limits: [limits[0]!] });
  const second = b.scheduler.claim()!;
  expect(second.claim.id).toBe("unrelated");
  a.enqueue("third", 1, { limits: [limits[0]!] });
  expect(a.scheduler.claim()).toBeNull();
  b.ops.advance(second.claim, () => ({ to: "done" }));
  second.release();
  const third = a.scheduler.claim()!;
  expect(third.claim.id).toBe("third");
  a.ops.advance(third.claim, () => ({ to: "done" }));
  third.release();
  now = 119;
  expect(first.yieldToReady()).toBe(false);
  now = 120;
  expect(first.yieldToReady()).toBe(true);
  first.release();
  expect(b.scheduler.claim()?.claim.id).toBe("b");
});

test("a blocked head does not stop an unrelated operation", () => {
  using root = mkdtempDisposableSync(join(tmpdir(), "opaque-claims-"));
  using db = openDatabase(join(root.path, "opaque.db"));
  using other = openDatabase(db.filename);
  const a = opaqueSchedule(db, () => 0), b = opaqueSchedule(other, () => 0);
  a.enqueue("owner", 0, { resources: ["desk"] });
  const owner = a.scheduler.claim()!;
  for (let i = 0; i < 100; i++) a.enqueue("blocked" + i, 2, { resources: ["desk"], priority: 10 });
  a.enqueue("unrelated", 1, { resources: ["printer"] });
  const peer = b.scheduler.claim()!;
  expect(peer.claim.id).toBe("unrelated");
  expect(peer.yieldToReady()).toBe(false);
  expect(b.scheduler.claim()).toBeNull();
  a.ops.advance(owner.claim, () => ({ to: "done" }));
  owner.release();
  expect(peer.yieldToReady()).toBe(true);
  peer.release();
  expect(b.scheduler.claim()?.binding).toBe("zinc");
});

test("yield and concurrent wake preserve identity and fence expired writers", () => {
  using root = mkdtempDisposableSync(join(tmpdir(), "opaque-claims-"));
  using db = openDatabase(join(root.path, "opaque.db"));
  using other = openDatabase(db.filename);
  let now = 100;
  const a = opaqueSchedule(db, () => now), b = opaqueSchedule(other, () => now);
  a.enqueue("durable", 2, { resources: ["door"] });
  const old = a.scheduler.claim()!;
  a.ops.checkpoint(old.claim, { observation: 1 });
  b.enqueue("peer", 2, { resources: ["door"] });
  expect(b.ops.wake("durable")).toBe(true);
  expect(old.yieldToReady()).toBe(true);
  old.release();
  expect(a.ops.get("durable")).toMatchObject({ status: "ready", wake_seq: 1, state_json: '{"observation":1}' });
  const peer = a.scheduler.claim()!;
  expect(peer.claim.id).toBe("peer");
  a.ops.advance(peer.claim, () => ({ to: "done" }));
  peer.release();
  const resumed = b.scheduler.claim()!;
  expect(resumed.claim.id).toBe("durable");
  expect(resumed.claim.lease).not.toBe(old.claim.lease);
  a.ops.wake("durable");
  b.ops.advance(resumed.claim, () => ({ to: "waiting", stage: "go", deadline: 900 }));
  resumed.release();
  const expired = a.scheduler.claim()!;
  expect(expired.claim.wake_seq).toBe(2);
  now = 199;
  expect(b.scheduler.claim()).toBeNull();
  now = 200;
  const fresh = b.scheduler.claim()!;
  expect(fresh.claim.id).toBe("durable");
  expect(fresh.claim.lease).not.toBe(expired.claim.lease);
  expect(() => a.ops.advance(expired.claim, () => ({ to: "done" }))).toThrow(LostLease);
  expect(a.ops.renew(expired.claim, 50)).toBe(false);
  expired.release();
  fresh.release();
});

test("equal peers rotate and a continuous high priority stream cannot strand another lane", () => {
  using root = mkdtempDisposableSync(join(tmpdir(), "opaque-claims-"));
  using db = openDatabase(join(root.path, "opaque.db"));
  const { scheduler, enqueue, ops } = opaqueSchedule(db, () => 0, new Set(), 4);
  enqueue("slow", 0, { priority: 1 });
  for (const id of ["a", "b", "c"]) enqueue(id, 1, { priority: 10 });
  const served: string[] = [];
  for (let i = 0; i < 10; i++) {
    const next = scheduler.claim()!;
    served.push(next.claim.id);
    ops.advance(next.claim, () => ({ to: "ready", stage: "go" }));
    next.release();
  }
  expect(served).toEqual(["a", "b", "c", "a", "slow", "b", "c", "a", "b", "slow"]);
});

test("asking the store for an exact id still counts the other connection's live lease", () => {
  using root = mkdtempDisposableSync(join(tmpdir(), "opaque-claims-"));
  using db = openDatabase(join(root.path, "opaque.db"));
  using other = openDatabase(db.filename);
  let now = 0;
  const a = opaqueSchedule(db, () => now), b = opaqueSchedule(other, () => now);
  a.enqueue("left", 0);
  a.enqueue("right", 0);
  const limits = { leaseMs: 10, concurrency: 1 };
  const first = claimOperation(a.ops, "amber", { ...limits, id: "left" })!;
  expect(claimOperation(b.ops, "amber", { ...limits, id: "right" })).toBeNull();
  now = 10;
  expect(claimOperation(b.ops, "amber", { ...limits, id: "right" })?.id).toBe("right");
  expect(a.ops.renew(first, 10)).toBe(false);
});
