import { expect, test } from "bun:test";
import { verifySeasonPackPrefill } from "../../src/tv/season-pack-reuse";
import type { TorrentSnapshot } from "../../src/media/torrent-client";

const current: TorrentSnapshot = {
  ref: { clientId: "fixture", nativeId: "pack" }, location: { rootId: "tv", relativePath: "pack" },
  complete: true, state: "seeding", sizeBytes: 100, bytesDone: 100, verifiedBytes: 100, downloadedEver: 30,
  uncheckedBytes: 0, downloadBytesPerSecond: 0, observedAt: new Date(0).toISOString(), message: null,
};

test("a completed pack cannot establish its own pre-download verification", async () => {
  const verify = (priorBytes?: number, change?: Partial<TorrentSnapshot>) => verifySeasonPackPrefill({
    size: 100, priorBytes, allowed: () => true, observe: async () => ({ ...current, ...change }),
    verifyLocalPieces: async () => { throw new Error("Do not recheck a running transfer"); },
    wait: async () => { throw new Error("Not checking"); },
  });
  expect(await verify()).toBe(0);
  expect(await verify(49)).toBe(0);
  expect(await verify(70)).toBe(70);
  expect(await verify(70, { verifiedBytes: 69 })).toBe(0);
  expect(await verify(70, { uncheckedBytes: 1 })).toBe(0);
  expect(await verify(70, { seedOnly: true })).toBe(0);
  expect(await verify(70, { errorKind: "storage" })).toBe(0);
});
