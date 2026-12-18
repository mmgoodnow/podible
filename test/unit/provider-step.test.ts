import { expect, test } from "bun:test";
import { providerStep } from "../../src/worker/provider-step";
import { ReleaseIndexerError } from "../../src/media/offers";
import { TvUpstreamError } from "../../src/tv/upstream";

test.each([new ReleaseIndexerError("HTTP 429", 1_800_000), new TvUpstreamError("seerr", "busy", 429, true, 1_800_000)])(
  "worker defers a rate-limited request without blocking a lane: %s", async error => {
    const waits:number[] = [];
    const suspend = new Error("parked");
    const ctx = {deferProvider(ms:number):never {waits.push(ms); throw suspend;}};
    let calls = 0;
    const action = async () => {
      if (++calls <= 10) throw error;
      return "recovered";
    };
    for (let turn = 0; turn < 10; turn++) {
      await expect(providerStep(ctx,action)).rejects.toBe(suspend);
      expect(calls).toBe(turn+1);
    }
    expect(waits).toEqual(Array(10).fill(1_800_000));
    expect(await providerStep(ctx,action)).toBe("recovered");
  },
);

test("lease loss during a provider call prevents accepting a late reply", async () => {
  let active = true;
  const ctx = {assertOperationActive() {if (!active) throw new Error("lease lost");}};
  await expect(providerStep(ctx,async () => {active = false; return "old";})).rejects.toThrow("lease lost");
});
