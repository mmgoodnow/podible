import { expect, test } from "bun:test";
import { LostLease } from "../../src/runtime/lease";
import { rethrowChapterExecutionError } from "../../src/library/chapter-execution";

test("chapter error handling propagates engine control flow even while the owner is active", () => {
  const control = new LostLease("run");
  expect(() => rethrowChapterExecutionError({}, control)).toThrow(control);
  expect(() => rethrowChapterExecutionError({}, new Error("ordinary failure"))).not.toThrow();
});
