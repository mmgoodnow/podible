import { expect, test } from "bun:test";
import { pairedTvCases, tvFeedCases } from "../fixtures/tv-feed-eval";
import { replayPair, scoreRoutes } from "../lab/eval-tv-feed-routing";

test("TV feed replay scores exact work/offer pairs, not just whether an offer routed", () => {
  const fixture = tvFeedCases[0]!;
  const index = fixture.expected.findIndex(ids => ids[0] === 1);
  const wrong = { targetId: 2, releaseIndexes: [index, index], reason: "fixture" };
  const result = scoreRoutes(fixture, [wrong]);
  expect(result.positives).toBe(6);
  expect(result.missed).toContainEqual([index, 1]);
  expect(result.extra).toEqual([[index, 2]]);
  expect(() => scoreRoutes(fixture, [{ ...wrong, targetId: 99 }])).toThrow("Unknown target");
  expect(() => scoreRoutes(fixture, [{ ...wrong, releaseIndexes: [fixture.expected.length] }])).toThrow("Unknown offer");
});

test("every TV replay fixture includes both labeled matches and unrelated offers", () => {
  for (const fixture of tvFeedCases) {
    expect(fixture.expected).toHaveLength(fixture.input.offers.length);
    expect(fixture.expected.some(ids => ids.length === 0)).toBe(true);
    const gold = fixture.expected.flatMap((ids, index) => ids.map(targetId => ({ targetId, releaseIndexes: [index], reason: "gold" })));
    expect(gold.length).toBeGreaterThan(0);
    expect(scoreRoutes(fixture, gold)).toEqual({ positives: gold.length, missed: [], extra: [] });
  }
});

test("paired replay scores acquisition and reuse independently and skips the second matcher", async () => {
  for (const fixture of pairedTvCases) {
    const calls: string[] = [];
    const route = (markReuse: boolean) => (mode: "reuse" | "acquire" | "joint") => async () => {
      calls.push(mode);
      return (mode === "acquire" ? fixture.expected : fixture.reuseExpected).flatMap((ids, i) =>
        ids.map(targetId => ({ targetId, releaseIndexes: [i], reason: "fixture",
          reuseOnly: markReuse && !fixture.expected[i]!.includes(targetId) })));
    };
    const old = await replayPair(fixture, "separate", route(true));
    const next = await replayPair(fixture, "joint", route(true));
    expect(calls).toEqual(["acquire", "reuse", "joint"]);
    expect(next).toEqual(old);
    expect(next.acquisition.missed).toEqual([]);
    expect(next.reuse.positives).toBeGreaterThan(next.acquisition.positives);
    const leaked = await replayPair(fixture, "joint", route(false));
    expect(leaked.acquisition.extra.length).toBeGreaterThan(0);
    expect(leaked.reuse.extra).toEqual([]);
    if (fixture.id === "pack-only") expect(leaked.afterSeasonCheck.extra).toEqual([]);
  }
});
