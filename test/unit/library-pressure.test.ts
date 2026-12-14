import { test, expect } from "bun:test";
import { chooseRemoval, pastRequestGrace, underPressure, type RemovalOption } from "@podible/engine/retention";
import { desiredAvailability, requesterCount, type ItemDemand } from "@podible/engine/demand";

const watched = { playCount: 1, lastViewedAt: "2020-01-01" };
const movie: RemovalOption = { key: "movie:1", eligible: true, requests: 1, history: [watched], device: "1", reclaimableBytes: 4096 };

test("pressure cannot manufacture eligibility or free space on another volume", () => {
  for (const patch of [{ requests: -1 }, { device: "2" }, { eligible: false }, { reclaimableBytes: null },
    { reclaimableBytes: 0 }, { history: [] }, { history: [watched, { ...watched, playCount: 0 }] },
    { history: [{ ...watched, lastViewedAt: null }] }]) {
    expect(chooseRemoval("1", [{ ...movie, ...patch }])).toBeUndefined();
  }
  expect(underPressure(null, 1)).toBeNull();
  expect(underPressure(0, 0)).toBe(false);
});

test("requests and recent activity protect a season, then real savings break ties", () => {
  const season = { ...movie, key: "tv:1", history: Array(10).fill(watched), reclaimableBytes: 8192 };
  expect(chooseRemoval("1", [season, movie])).toBe(season);
  expect(chooseRemoval("1", [{ ...season, requests: 2 }, movie])).toBe(movie);
  const history = [watched, { ...watched, lastViewedAt: "2024-01-01" }];
  expect(chooseRemoval("1", [{ ...season, history }, movie])).toBe(movie);
  expect(chooseRemoval("2", [movie, { ...season, device: "2" }])?.key).toBe("tv:1");
});

test("requests are not permanent pins, and new demand restarts protection", () => {
  const now = Date.parse("2026-03-31");
  expect(pastRequestGrace(["2026-03-01"], now)).toBe(true);
  for (const latest of [null, "invalid", "2026-03-02", "2026-04-01"])
    expect(pastRequestGrace(["2026-03-01", latest], now)).toBe(false);
  const demand: ItemDemand = { item: { media: "tv", id: 23 }, evicted: true, claims: [
    { source: "direct", requestId: 1, userId: 17, createdAt: "2026-01-01" },
    { source: "seerr", requestId: 2, userId: 17, createdAt: "2026-02-01" },
  ] };
  expect(requesterCount(demand.claims)).toBe(1);
  expect(desiredAvailability(demand)).toBe("evicted");
  expect(desiredAvailability({ ...demand, evicted: false })).toBe("present");
  expect(desiredAvailability({ ...demand, claims: [] })).toBe("unrequested");
});
