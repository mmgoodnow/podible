import { FairAdmission } from "@podible/operations/admission";
import { expect, test } from "bun:test";

test("holding an exclusive turn never skips revalidation or starves other queues", () => {
  const scheduler = new FairAdmission(["a", "b", "c"]);
  const visit = (kind: string) => ({ kind });
  for (let round = 0; round < 4; round++) {
    expect(scheduler.next(visit)?.kind).toBe("a");
    for (let poll = 0; poll < 3; poll++) {
      expect(scheduler.next(kind => kind === "b" ? "drain" : visit(kind))).toBeNull();
      expect(scheduler.draining).toBe(true);
    }
    expect(scheduler.next(visit)?.kind).toBe("b");
    expect(scheduler.draining).toBe(false);
    expect(scheduler.next(visit)?.kind).toBe("c");
  }
});

test("unavailable kinds yield, and an empty poll forgets a vanished drain", () => {
  const scheduler = new FairAdmission([0, 1, 2]);
  expect(scheduler.next(kind => kind === 0 ? null : "drain")).toBeNull();
  expect(scheduler.draining).toBe(true);
  expect(scheduler.next(() => null)).toBeNull();
  expect(scheduler.draining).toBe(false);
  expect(scheduler.next(kind => kind === 1 ? null : {})?.kind).toBe(2);
});
