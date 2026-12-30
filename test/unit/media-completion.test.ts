import { expect, test } from "bun:test";
import { activateVerified, assertPublicationInventory } from "@podible/engine/activation";
import { downloadNetworkProbe } from "../../src/worker/download-network";

test("publication retries require a seal and preserve the inventory", () => {
  const seal = "a".repeat(64);
  const saved = JSON.parse(JSON.stringify({ seal }));
  expect(() => assertPublicationInventory({ seal: "", read: () => "" })).toThrow("Publication changed");
  assertPublicationInventory({ seal: saved.seal, read: () => seal });
  expect(() => assertPublicationInventory({ seal: saved.seal, read: () => "b".repeat(64) })).toThrow("Publication changed");
});

test("concurrent recovery checks share anonymous requests; either host responding is enough", async () => {
  let calls = 0;
  const available = downloadNetworkProbe((async (_url, options) => {
    calls++;
    expect(options).toMatchObject({ method: "HEAD", credentials: "omit", redirect: "manual" });
    if (calls !== 2) throw new Error("unreachable");
    return new Response(null, { status: 403 });
  }) as typeof fetch);
  expect(await Promise.all([available(), available()])).toEqual([true, true]);
  expect(calls).toBe(2);
  expect(await available()).toBe(false);
});

const verify = (observe: () => Promise<boolean>) => activateVerified({
  transaction: commit => commit(),
  bindings: () => [{ itemId: "tv:1:1", identity: "exact-destination" }],
  verify: async () => await observe() || "pending",
  pending: () => false,
  promote: () => true,
  unverified() { throw new Error("unexpected rejection"); },
});

test("an unavailable destination remains pending and a provider failure propagates", async () => {
  expect(await verify(async () => false)).toBe(false);
  await expect(verify(async () => { throw new Error("offline"); })).rejects.toThrow("offline");
  expect(await verify(async () => true)).toBe(true);
});
