import { expect, test } from "bun:test";
import { link, lstat, mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { freezeRetentionFile } from "../../src/media/retention-filesystem";

test("movie and TV plans require fresh unshared files on the audited device", async () => {
  const root = await realpath(await mkdtemp(join(tmpdir(), "retention-proof-")));
  try {
    const file = join(root, "object.mkv");
    await writeFile(file, "fixture");
    const stat = await lstat(file, { bigint: true }), device = String(stat.dev);
    const proof = { id: crypto.randomUUID(), relativePath: "object.mkv", linkCount: 1,
      physicalId: `${device}:${stat.ino}`, ownership: "verified-owned", references: "verified-unshared",
      presence: "present", allocatedBytes: Number(stat.blocks * 512n), verifiedReclaimableBytes: 0,
      mtimeNs: String(stat.mtimeNs), ctimeNs: String(stat.ctimeNs) };
    expect(await freezeRetentionFile(root, proof, device)).toMatchObject({ device, sizeBytes: 7, reclaimableBytes: 0 });
    await expect(freezeRetentionFile(root, proof, device + "0")).rejects.toThrow();
    for (const change of [{ verifiedReclaimableBytes: null }, { references: "shared" },
      { verifiedReclaimableBytes: proof.allocatedBytes + 1 }, { mtimeNs: "0" }])
      await expect(freezeRetentionFile(root, { ...proof, ...change }, device)).rejects.toThrow();
    await link(file, join(root, "another.mkv"));
    await expect(freezeRetentionFile(root, proof, device)).rejects.toThrow();
    expect(await Bun.file(file).text()).toBe("fixture");
  } finally { await rm(root, { recursive: true, force: true }); }
});
