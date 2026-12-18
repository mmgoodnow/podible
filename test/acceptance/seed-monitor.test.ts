import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { fixture } from "../fixtures/cross-seed-monitor";

test("monitor stops an unprotected seed after restart without touching the shared file", async () => {
  const f = await fixture();
  try {
    f.tracker();
    const inspect = f.client.inspect;
    f.client.inspect = async ref => ({ ...await inspect(ref), state: "downloading", seedOnly: false });
    const before = await fs.stat(f.source, { bigint: true });
    await f.restart();
    await f.collect();
    expect(f.counts()).toEqual({ stops: 1, removals: 0 });
    expect((await fs.stat(f.source, { bigint: true })).mtimeNs).toBe(before.mtimeNs);
    expect(await fs.readFile(f.source)).toEqual(f.bytes);
    expect(f.repo.crossSeed.isIncompatible(f.ref.nativeId, f.plan.id)).toBe(false);
  } finally { await f.close(); }
});
