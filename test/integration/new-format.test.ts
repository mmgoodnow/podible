import { MINIMUM_SEED_SECONDS, seedObligation, unusedRegistration } from "@podible/engine/retirement";
import { expect, test } from "bun:test";
import { admitItem } from "@podible/engine/rules";
import { requesterCount, type Claim } from "@podible/engine/demand";
import { relievePressure, type PressureSource } from "@podible/engine/retention";

test("retirement requires complete, unused bindings and non-regressing seed time", () => {
  const inventory = {
    completeInventory: true, bindingDigest: "disc", activeConsumers: 0,
    domainBindings: 0, activeAcquisitions: 0, activePublications: 0,
  };
  expect(unusedRegistration("disc", inventory)).toBe(true);
  expect(unusedRegistration("other", inventory)).toBe(false);
  expect(unusedRegistration("disc", { ...inventory, completeInventory: false })).toBe(false);
  for (const field of ["domainBindings", "activeConsumers", "activeAcquisitions", "activePublications"]) {
    expect(unusedRegistration("disc", { ...inventory, [field]: 1 })).toBe(false);
  }
  expect(seedObligation(null)).toBe("unknown");
  expect(seedObligation(MINIMUM_SEED_SECONDS - 1)).toBe("protected");
  expect(seedObligation(MINIMUM_SEED_SECONDS, MINIMUM_SEED_SECONDS + 1)).toBe("unknown");
  expect(seedObligation(MINIMUM_SEED_SECONDS)).toBe("minimum-met");
});

test("one turn only removes from the most constrained eligible device and never spends predicted savings", async () => {
  const removed:string[] = [];
  const available = new Map([["a",30],["b",5],["c",1]]);
  const sources = Array.from(available.keys(),(device):PressureSource=>({
    async observe(){return {device,state:"known",availableBytes:available.get(device)!};},
    async audit(){return [{
      key:device,eligible:device!=="c",requests:1,reclaimableBytes:1000,
      history:[{playCount:1,lastViewedAt:"2021-01-01"}],
      async commit(guard){if(await guard(device)) removed.push(device);},
    }];},
  }));
  await relievePressure(sources,100,()=>true,()=>false);
  expect(removed).toEqual(["b"]);
  available.set("b",120);
  await relievePressure(sources,100,()=>true,()=>false);
  expect(removed).toEqual(["b","a"]);
});

test("a new removal capability competes on the same volume and must recheck it before commit", async () => {
  const tracks = [11, 12].map(id => ({ media: "music", id }));
  const claims: Claim[] = [{ source: "direct", requestId: 7, userId: 8, createdAt: "2020-01-01" }];
  const removed: string[] = [];
  let availableBytes = 0, pending = false, recoverSpace = false;
  const source = (key: string, plays: number): PressureSource => ({
    async observe() { return { state: "known", device: "shared", availableBytes }; },
    async audit() {
      return [{ key, eligible: true, requests: requesterCount(claims), reclaimableBytes: 100,
        history: [{ playCount: plays, lastViewedAt: "2021-01-01" }],
        async commit(guard) {
          expect(await guard("wrong-volume")).toBe(false);
          if (recoverSpace) availableBytes = 100;
          if (await guard("shared")) removed.push(key);
        },
      }];
    },
  });
  const sources = [source("movie", 4), source("album", 1)];
  await relievePressure(sources, 100, () => true, () => pending);
  pending = true;
  await relievePressure(sources, 100, () => true, () => pending);
  pending = false;
  recoverSpace = true;
  await relievePressure(sources, 100, () => true, () => pending);
  expect(removed).toEqual(["album"]);
  for (const item of tracks) expect(admitItem({ item, claims, evicted: true },
    { available: false, allowReplacement: () => true })).toBeNull();
});
