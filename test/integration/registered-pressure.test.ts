import { test, expect, spyOn } from "bun:test";
import * as fs from "node:fs";
import { finalizedCanonicalObject } from "../../src/media/canonical-download";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { RetentionRepo } from "../../src/media/retention-repo";
import { BookRemovalInventory } from "../../src/db/lifecycle/evictions";
import { runWorker } from "../../src/worker";
import { fixture } from "../fixtures/pressure";
import { albumClients, album, day } from "../fixtures/album";
import { dispatchUntil } from "../architecture/upgrade";

type Host = Awaited<ReturnType<typeof fixture>>;

async function published(f: Host) {
  const disc = albumClients(f.root);
  const services = { itemServices: disc.services, retentionAdapters: f.adapters };
  const work = await disc.services.families[0]!.resolve(album.catalogId);
  const request = () => f.repo.itemJobs.request(f.user.id, album.family, work);
  const jobId = f.repo.jobs.acquisitionReceipt(request().acquisitionId!);
  await dispatchUntil(f, services, () => f.repo.jobs.getJobStatus(jobId!) === "succeeded");
  const version = [...disc.published.keys()][0]!;
  for (const { id } of work.items) f.repo.itemJobs.store.accessed(id, version);
  f.adapters.now = () => Date.now() + 91 * day * 1000;
  const canonical = disc.disc("original").path, seed = [...disc.downloads.values()][0]!;
  fs.copyFileSync(canonical, seed + ".new");
  fs.renameSync(seed + ".new", seed);
  return { disc, services, work, version, request, canonical, seed };
}

test("a new link during allocation proof blocks registered removal before reservation", async () => {
  await using f = await fixture();
  const { services, canonical, seed, version, work } = await published(f);
  const link = canonical + ".shared";
  f.adapters.reclaimableAllocation = async file => {
    fs.linkSync(file.canonicalPath, link);
    return file.allocatedBytes;
  };
  const job = f.repo.jobs.schedule({ type: "retention_cleanup", maxAttempts: 1 });
  const run = () => dispatchUntil(f, services, () => f.repo.jobs.getJobStatus(job.id) === "succeeded");
  await expect(run()).rejects.toThrow("Retention object changed after preview");
  expect(f.db.query("SELECT id FROM lifecycle_evictions").all()).toEqual([]);
  f.repo.jobs.retry(job.id);
  await run();
  expect(fs.statSync(link).ino).toBe(fs.statSync(canonical).ino);
  expect(fs.readFileSync(canonical)).toEqual(fs.readFileSync(seed));
  expect(f.db.query("SELECT id FROM lifecycle_evictions").all()).toEqual([]);
  for (const item of work.items) expect(f.repo.itemJobs.store.item(item.id).active).toBe(version);
});

for (const low of [false, true])
test("worker schedules registered-only cleanup, low space: " + low, async () => {
  await using f = await fixture();
  const { services, canonical, seed } = await published(f);
  if (!low) f.setAvailable(Number.MAX_SAFE_INTEGER);
  using editions = spyOn(BookRemovalInventory.prototype, "editions");
  using versions = spyOn(RetentionRepo.prototype, "publishedVersions");
  const jobs = () => f.repo.jobs.listJobsByType("retention_cleanup");
  const deadline = Date.now() + 5000;
  let completed = 0;
  await runWorker({ ...f.context, ...services, shouldStop: () => Date.now() > deadline ||
    (jobs()[0]?.status === "succeeded" && ++completed > 3) });
  expect(jobs().map(job => job.status)).toEqual(["succeeded"]);
  expect(versions).toHaveBeenCalledTimes(low ? 1 : 0);
  expect(editions).not.toHaveBeenCalled();
  expect(fs.existsSync(canonical)).toBe(!low);
  expect(fs.existsSync(seed)).toBe(true);
}, 10000);

for (const first of ["renewal", "cleanup"] as const)
test("registered shared file survives interrupted pressure and renewed demand: " + first + " first", async () => {
  await using f = await fixture();
  const { services, disc, version, work, request, canonical, seed } = await published(f);
  const bytes = fs.readFileSync(canonical);
  const inode = fs.statSync(canonical).ino;
  const registrations = [...disc.registrations];
  const job = f.repo.jobs.schedule({ type: "retention_cleanup", maxAttempts: 1 });
  const run = () => dispatchUntil(f, services, () => f.repo.jobs.getJobStatus(job.id) === "succeeded");
  f.adapters.afterCheckpoint = step => { if (step === "file-staged") throw Error("power loss"); };
  await expect(run()).rejects.toThrow("power loss");
  expect(fs.existsSync(canonical)).toBe(false);
  await f.reopen();
  f.repo.jobs.retry(job.id);
  const renewal = f.repo.jobs.acquisitionReceipt(request().acquisitionId!);
  using discovery = spyOn(services.itemServices, "discover");
  delete f.adapters.afterCheckpoint;
  const id = (jobId: number) => f.repo.jobs.getJobExecution(jobId)!.run_id;
  const later = first === "renewal" ? job.id : renewal;
  f.db.run("UPDATE operations SET due_ms=? WHERE id=?", [Date.now() + 60_000, id(later)]);
  const tick = operationDispatcher({ ...f.context, ...services, downloadNetworkAvailable: async () => true });
  expect(await tick()).toBe(true);
  expect(disc.registrations).toEqual(registrations);
  if (first === "renewal") {
    expect(f.repo.operations.get(id(renewal))?.status).toBe("waiting");
    expect(fs.existsSync(canonical)).toBe(false);
  } else expect(f.repo.jobs.getJobStatus(job.id)).toBe("succeeded");
  await dispatchUntil(f, services, () => f.repo.jobs.getJobStatus(job.id) === "succeeded" &&
    f.repo.jobs.getJobStatus(renewal) === "succeeded");
  await f.reopen();
  expect(fs.existsSync(canonical)).toBe(true);
  expect(fs.statSync(canonical).ino).toBe(inode);
  expect(fs.readFileSync(canonical)).toEqual(bytes);
  expect(fs.readFileSync(seed)).toEqual(bytes);
  expect(discovery).not.toHaveBeenCalled();
  expect(disc.registrations).toEqual(registrations);
  expect(disc.published.get(version)).toHaveLength(work.items.length);
  expect(await finalizedCanonicalObject(disc.services.storage.contentRoot, canonical)).toBeTruthy();
  for (const item of work.items) expect(f.repo.itemJobs.store.item(item.id).active).toBe(version);
  expect(f.db.query("SELECT id FROM lifecycle_versions").values()).toEqual([[version]]);
  expect(f.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
});
