import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { inspectMetainfo } from "../../src/media/metainfo";
import { recoverMissingTorrentSource } from "../../src/media/recovery-source";
import { createFixtureMovieServices } from "../fixtures/movie-services";

test("source recovery rejects symlink/wrong-size ambiguity and waits past stale completion before accepting a recheck", async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "recovery-source-")));
  const fixture = createFixtureMovieServices(root);
  const offer = fixture.addOffer("known", 1280), metainfo = await fixture.services.fetchMetainfo(offer);
  const metadata = inspectMetainfo(metainfo), sourceRoot = path.join(root, "downloads", "recovery");
  await fs.mkdir(sourceRoot, { recursive: true });
  const ref = await fixture.services.client.ensureAdded({ metainfo, location: { rootId: "movies", relativePath: "recovery" } });
  const full = path.join(sourceRoot, metadata.files[0]!.path);
  const location = { rootId: "movies", relativePath: "recovery" };
  const claim = { ref, location, owner: "Podible Movies", acquisitionId: 1, downloadId: 1, assertActive() {},
    records: { torrent: () => ({ id: 1, ownership_tag: "Podible Movies", location_json: JSON.stringify(location) }),
      canInterruptDownload: () => true } };
  const input = { client: fixture.services.client, claim, metadata, sourceRoot };
  const parked = new Error("Waiting for client recheck");
  let state: number | "confirmed" | undefined;
  async function run(client = input.client) {
    try {
      await recoverMissingTorrentSource({ ...input, client, watch: {
        state,
        save(next) { state = next; },
        park(delay) {
          expect(delay).toBeGreaterThan(0);
          throw parked;
        },
      } });
      return false;
    } catch (error) {
      if (error !== parked) throw error;
      return true;
    }
  }
  try {
    await fs.writeFile(full, "wrong size");
    await expect(run()).rejects.toThrow("changed");
    expect(fixture.stats.rechecks).toBe(0);
    await fs.unlink(full); await fs.symlink(path.join(root, "absent"), full);
    await expect(run()).rejects.toThrow("changed");
    expect(fixture.stats.rechecks).toBe(0);
    await fs.unlink(full);
    let observations = 0;
    const client = { ...fixture.services.client, async inspect() {
      observations++;
      return { ref, location: { rootId: "movies", relativePath: "recovery" }, state: observations < 4 ? "seeding" as const : "checking" as const,
        complete: true, bytesDone: metadata.size, sizeBytes: metadata.size, downloadBytesPerSecond: 0, message: null, observedAt: new Date().toISOString() };
    } };
    expect(await run(client)).toBe(true);
    expect(await run(client)).toBe(true);
    expect(await run(client)).toBe(false);
    expect(observations).toBe(4); // One ownership check, then three observations after the RPC.
    expect(fixture.stats.rechecks).toBe(1);
  } finally { await fs.rm(root, { recursive: true, force: true }); }
});
