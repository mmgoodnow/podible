import { expect, test } from "bun:test";
import { providerStep } from "../../src/worker/provider-step";
import { ReleaseIndexerError } from "../../src/media/offers";
import { TvUpstreamError } from "../../src/tv/upstream";
import type { WorkerContext } from "../../src/worker/context";

test.each([new ReleaseIndexerError("HTTP 429", 1_800_000), new TvUpstreamError("seerr", "busy", 429, true, 1_800_000)])(
  "provider waits are durable and retry only the rate-limited request: %s", async error => {
  const saved = new Map<string, unknown>();
  const sleeps: number[] = [];
  let calls = 0;
  const execution: NonNullable<WorkerContext["execution"]> = {
    key: "test",
    assertActive() {},
    sleep: async (_name, ms) => {
      sleeps.push(ms);
    },
    run: async <T>(name: string, action: () => T | Promise<T>) => {
      if (saved.has(name)) return saved.get(name) as T;
      const result = await action();
      saved.set(name, result);
      return result;
    },
  };
  const ctx = { execution } as WorkerContext;
  const action = async () => {
    calls++;
    if (calls === 1) throw error;
    return "result";
  };
  expect(await providerStep(ctx, "search", action)).toBe("result");
  expect(sleeps).toEqual([1_800_000]);
  expect(await providerStep(ctx, "search", action)).toBe("result");
  expect(calls).toBe(2);
});

test("durable upstream outages can retry beyond the source attempt budget without producing no-results", async () => {
  let calls = 0;
  let sleeps = 0;
  const execution: NonNullable<WorkerContext["execution"]> = {
    key: "long-outage",
    assertActive() {},
    run: async <T>(_name: string, action: () => T | Promise<T>) => action(),
    sleep: async () => {
      sleeps++;
    },
  };
  const ctx = { execution } as WorkerContext;
  const result = await providerStep(ctx, "search", async () => {
    calls++;
    if (calls <= 10)
      throw new ReleaseIndexerError("Temporarily unavailable", 60_000);
    return "recovered";
  });
  expect(result).toBe("recovered");
  expect(calls).toBe(11);
  expect(sleeps).toBe(10);
});
