import { test, expect } from "bun:test";
import { link, stat, readFile } from "node:fs/promises";
import { inspectRetentionCandidate, queueMovieEviction } from "../../src/media/retention-policy";
import { fixture } from "../fixtures/pressure";
import { forQueueMovieEviction } from "../fixtures/inputs";

for (const timing of ["during allocation proof", "after preview"] as const)
test("a new link " + timing + " blocks removal before reservation", async () => {
  await using f = await fixture();
  const { canonical, seed, requested, versionId } = await f.add(1);
  const shared = canonical + ".shared";
  const inspect = () => inspectRetentionCandidate(forQueueMovieEviction(f.repo), requested.targetId, f.adapters, true);
  expect((await inspect()).candidate.eligible).toBe(true);
  const observeDisk = f.adapters.observeDisk!;
  if (timing === "after preview") f.adapters.observeDisk = async directory => {
    await link(canonical, shared);
    return observeDisk(directory);
  };
  else f.adapters.reclaimableAllocation = async file => {
    await link(file.canonicalPath, shared);
    return file.allocatedBytes;
  };
  const queue = () => queueMovieEviction(forQueueMovieEviction(f.repo), {
    targetId: requested.targetId, expectedRevision: 1, reason: "Storage pressure",
  }, f.adapters);
  if (timing === "after preview") await expect(queue()).rejects.toThrow("Retention object changed after preview");
  else await expect(queue()).rejects.toThrow(/Movie eviction blocked: presence-unverified, .*references-unverified, bytes-unverified/);
  expect((await stat(shared)).nlink).toBe(2);
  f.adapters.observeDisk = observeDisk;
  expect(f.db.query("SELECT id FROM lifecycle_evictions").all()).toEqual([]);
  await expect(queue()).rejects.toThrow("blocked");
  expect((await stat(shared)).ino).toBe((await stat(canonical)).ino);
  expect(await readFile(canonical)).toEqual(await readFile(seed));
  expect(f.repo.movies.target(requested.targetId)!.active_version_id).toBe(versionId);
  expect(f.db.query("SELECT id FROM lifecycle_evictions").all()).toEqual([]);
});
