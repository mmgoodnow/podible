import { expect, test } from "bun:test";
import { openDatabase } from "../../src/db";
import { openLibraryStore } from "../../src/runtime/persistence/operations";
import { acquisitionLatency } from "../../src/runtime/persistence/queries";

test("captured latency writes use the caller's transaction and recheck execution ownership", () => {
  using db = openDatabase(":memory:");
  const jobs = openLibraryStore(db);
  let owned = true;
  const scoped = jobs.guarded(() => {
    if (!owned) throw new Error("lease lost");
  });
  const { claimAcquisitionLatency } = acquisitionLatency(db, scoped);
  expect(() => jobs.transaction(() => {
    expect(claimAcquisitionLatency("movie", 1)).toBe(true);
    throw new Error("rollback receipt");
  })).toThrow("rollback receipt");
  expect(claimAcquisitionLatency("movie", 1)).toBe(true);
  expect(claimAcquisitionLatency("movie", 1)).toBe(false);
  owned = false;
  expect(() => claimAcquisitionLatency("tv", 1)).toThrow("lease lost");
  expect(acquisitionLatency(db, jobs).claimAcquisitionLatency("tv", 1)).toBe(true);
});
