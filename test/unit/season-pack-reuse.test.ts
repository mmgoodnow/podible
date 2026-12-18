import { expect, test } from "bun:test";
import { verifyPrefill } from "@podible/engine/observation";
import type { TorrentSnapshot } from "../../src/media/torrent-client";

const current: TorrentSnapshot = {
  ref: { clientId: "fixture", nativeId: "pack" }, location: { rootId: "tv", relativePath: "pack" },
  complete: true, state: "seeding", sizeBytes: 100, bytesDone: 100, verifiedBytes: 100, downloadedEver: 30,
  uncheckedBytes: 0, downloadBytesPerSecond: 0, observedAt: new Date(0).toISOString(), message: null,
};

test("a completed pack cannot establish its own pre-download verification", async () => {
  const verify = (priorBytes?: number, change?: Partial<TorrentSnapshot>) => verifyPrefill({
    size: 100, minimum:50, priorBytes, allowed: () => true, observe: async () => ({ ...current, ...change }),
    verifyLocalPieces: async () => { throw new Error("Do not recheck a running transfer"); },
    pin() { throw Error("Unexpected verification"); }, park: () => { throw new Error("Not checking"); },
  });
  expect(await verify()).toBe(0);
  expect(await verify(49)).toBe(0);
  expect(await verify(70)).toBe(70);
  expect(await verify(70, { verifiedBytes: 69 })).toBe(0);
  expect(await verify(70, { uncheckedBytes: 1 })).toBe(0);
  expect(await verify(70, { seedOnly: true })).toBe(0);
  expect(await verify(70, { errorKind: "storage" })).toBe(0);
});

test("a lost verification reply cannot repeat the disk check or count downloaded bytes", async () => {
  let checks = 0;
  let deadline: number | undefined;
  const pending = {...current,state:"inactive" as const,complete:false,verifiedBytes:0,downloadedEver:0};
  const verify = (seen:TorrentSnapshot) => verifyPrefill({
    size:100, minimum:50, deadline, allowed:() => true, observe:async () => seen,
    pin(until) { deadline = until; },
    async verifyLocalPieces() {
      expect(deadline).toBeGreaterThan(Date.now());
      checks++;
      throw Error("Lost verification reply");
    },
    park() { throw Error("Unexpected wait"); },
  });
  await expect(verify(pending)).rejects.toThrow("Lost verification reply");
  expect(await verify(pending)).toBe(0);
  expect(await verify(current)).toBe(0);
  expect(await verify({...pending,verifiedBytes:70})).toBe(70);
  expect(checks).toBe(1);
});
