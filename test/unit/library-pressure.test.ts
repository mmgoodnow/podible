import { test, expect } from "bun:test";
import { chooseRemoval, pastRequestGrace, underPressure, type RemovalOption } from "@podible/engine/retention";
import { desiredAvailability, requesterCount, withdrawalCommands, withdrawalPlan, registrationGraceEnd,
  type ItemDemand, type Reservation } from "@podible/engine/demand";

const watched = { playCount: 1, lastViewedAt: "2020-01-01" };
const movie: RemovalOption = { key: "movie:1", eligible: true, requests: 1, history: [watched], device: "1", reclaimableBytes: 4096 };

test("withdrawal stops only request-owned jobs, keeping the publisher for partial and complete retractions", () => {
  const base: Reservation = { id:"last", authority:"request", wanted:false, stagedWrites:false, uncertain:false };
  const plan = withdrawalPlan([], [
    base,
    { ...base,id:"shared",wanted:true },
    { ...base,id:"direct",authority:"independent" },
    { ...base,id:"joined",authority:"both" },
    { ...base,id:"unproven",authority:"unknown" },
    { ...base,id:"incomplete",uncertain:true },
    { ...base,id:"partial",stagedWrites:true,wanted:true },
    { ...base,id:"complete",stagedWrites:true },
  ]);
  expect(plan.cancel).toEqual(new Set(["last"]));
  expect(plan.reconcile).toEqual(new Set(["partial","complete"]));
  expect(plan.reviewAt).toBeNull();
});

test("withdrawal resumes every staged writer and refuses conflicting or unavailable owners", () => {
  const staged: Reservation = {id:"a",authority:"request",wanted:true,stagedWrites:true,uncertain:false};
  const plan = withdrawalPlan([], [staged,{...staged,id:"b",wanted:false}]);
  const binding = (id: number) => ({control:"exclusive" as const,writer:{
    id, state:id === 1 ? "live" as const : "failed" as const, outstanding:true,
  }});
  expect(withdrawalCommands(plan,id => binding(id === "a" ? 1 : 2))).toEqual({
    resume:[{id:1,action:"wake"},{id:2,action:"retry"}], cancel:[], close:[], repair:false,reviewAt:null,
  });
  expect(() => withdrawalCommands(plan,() => binding(1))).toThrow("Conflicting withdrawal writers");
  expect(() => withdrawalCommands(plan,() => ({
    control:"exclusive", writer:{id:1,state:"archived",outstanding:false},
  }))).toThrow("Cannot resume publication owner");
});

test("review the first eligible item, but protect each shared transfer through its last consumer", () => {
  const first = {itemId:"a",withdrawals:["2026-03-01","2026-02-01"]};
  const last = {itemId:"b",withdrawals:["2026-03-12"]};
  const ended = [first,last];
  for (const withdrawals of [[],["invalid"],["2026-03-01",null]]) {
    const protectedItem = {itemId:"c",withdrawals};
    const plan = withdrawalPlan([...ended,protectedItem],[]);
    expect(plan.released).toEqual(["a","b"]);
    expect(plan.reviewAt).toBe(Date.parse("2026-03-31"));
    expect(registrationGraceEnd(ended)).toBe(Date.parse("2026-04-11"));
    expect(registrationGraceEnd([first,protectedItem])).toBeNull();
  }
  expect(registrationGraceEnd([])).toBeNull();
});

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
