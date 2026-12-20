import { expect, test } from "bun:test";
import { openDatabase } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import type { Access, Execution } from "../../src/runtime/store-ports";

type LatencyWriter = Access<"claimAcquisitionLatency">;

test("captured latency writes use the caller's transaction and recheck execution ownership", () => {
  using db = openDatabase(":memory:");
  const root = new BooksRepo(db);
  const execution: Execution<LatencyWriter> = root;
  let owned = true;
  const { claimAcquisitionLatency } = execution.forExecution(() => {
    if (!owned) throw new Error("lease lost");
  });
  expect(() => root.transaction(() => {
    expect(claimAcquisitionLatency("movie", 1)).toBe(true);
    throw new Error("rollback receipt");
  })).toThrow("rollback receipt");
  expect(claimAcquisitionLatency("movie", 1)).toBe(true);
  expect(claimAcquisitionLatency("movie", 1)).toBe(false);
  owned = false;
  expect(() => claimAcquisitionLatency("tv", 1)).toThrow("lease lost");
  expect(root.claimAcquisitionLatency("tv", 1)).toBe(true);
});
