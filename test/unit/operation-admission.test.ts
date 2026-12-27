import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { initializeApplication } from "../../src/db";
import { opaqueSchedule } from "../fixtures/opaque-schedule";

test("holding an exclusive turn never skips revalidation or starves other queues", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const { ops, scheduler, enqueue } = opaqueSchedule(db, () => 100);
  enqueue("a", 0);
  enqueue("b", 1, { resources: ["*"] });
  enqueue("c", 2);
  function finish(owner: NonNullable<ReturnType<typeof scheduler.claim>>) {
    ops.advance(owner.claim, () => ({ to: "ready", stage: "go" }));
    owner.release();
  }
  for (let round = 0; round < 4; round++) {
    const first = scheduler.claim()!;
    expect(first.claim.id).toBe("a");
    for (let poll = 0; poll < 3; poll++) {
      expect(scheduler.claim()).toBeNull();
      expect(scheduler.draining).toBe(true);
      expect(ops.get("b")?.lease).toBeNull();
    }
    finish(first);
    const second = scheduler.claim()!;
    expect(second.claim.id).toBe("b");
    expect(scheduler.draining).toBe(false);
    finish(second);
    const third = scheduler.claim()!;
    expect(third.claim.id).toBe("c");
    finish(third);
  }
});

test("unavailable kinds yield, and an empty poll forgets a vanished drain", () => {
  using db = new Database(":memory:");
  initializeApplication(db);
  const locks = new Set(["busy"]);
  const { ops, scheduler, enqueue } = opaqueSchedule(db, () => 100, locks);
  enqueue("one", 0, { resources: ["busy"] });
  enqueue("two", 1, { resources: ["*"] });
  expect(scheduler.claim()).toBeNull();
  expect(scheduler.draining).toBe(true);
  ops.cancel("two");
  ops.cancel("one");
  expect(scheduler.claim()).toBeNull();
  expect(scheduler.draining).toBe(false);
  enqueue("three", 2);
  const next = scheduler.claim()!;
  expect(next.claim.id).toBe("three");
  next.release();
});
