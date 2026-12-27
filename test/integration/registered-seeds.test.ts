import { historicalSeed } from "../fixtures/historical-reuse";
import { expect, spyOn, test } from "bun:test";
import { utimes } from "node:fs/promises";
import { formatJobs, libraryFormats } from "@podible/application/formats";
import { seedJobPayload } from "@podible/application/reuse-command";
import { LibraryStore } from "../../src/db/library-store";
import * as registry from "../../src/media/formats";
import { bindWorkerFamilies } from "../../src/runtime/family-host";
import { workerInvoker } from "../../src/worker/invoker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { withLibrary } from "../architecture/application-integration-host";
import { album } from "../fixtures/album";
import { fixture } from "../fixtures/cross-seed";
import { forQueueCrossSeed } from "../fixtures/inputs";

test("persisted seed jobs require their installed storage and family registration after restart", async () => {
  await withLibrary(async app => {
    const { f, families } = app;
    const { ordered } = await app.request();
    await app.drain();
    const match = app.worker(true);
    const later = Date.now() + 60_000;
    for (const media of libraryFormats) {
      f.db.run("UPDATE operations SET due_ms=? WHERE kind='torrent_reuse'", [later]);
      const feed = app.retained(media);
      expect(await match()).toBe(true);
      expect(f.repo.jobs.getJobStatus(feed)).toBe("succeeded");
    }
    await app.serve()("items.reuse", { requestId: ordered.requestId });
    await f.reopen();

    const effects: string[] = [];
    const tick = operationDispatcher({
      ...f.context, ...bindWorkerFamilies(families),
      crossSeedAdapters: { client(scope) { effects.push(scope.media); throw Error("Unexpected seed client"); } },
    });
    using fetch = spyOn(app.disc.clients.indexer, "fetch");
    using invoke = spyOn(workerInvoker, "invoke");
    const storage = registry.familyByStorage;
    const jobs = f.repo.jobs.listJobsByType("torrent_reuse");
    const seen: string[] = [];
    for (const job of jobs) {
      const { operationId } = seedJobPayload.parse(JSON.parse(job.payload_json!));
      const receipt = f.repo.crossSeed.seedReceipt(operationId)!;
      expect(receipt.jobId).toBe(job.id);
      const { command } = receipt;
      seen.push("scope" in command ? command.scope.media : command.grant.family);
      const key = "scope" in command ? formatJobs[command.scope.media].rootId : command.grant.family;
      const entry = storage(key, families.descriptors);
      const run = f.repo.jobs.getJobExecution(job.id)!.run_id;
      const select = () => f.db.run("UPDATE operations SET due_ms=CASE WHEN id=? THEN 0 ELSE ? END WHERE kind='torrent_reuse'",
        [run, later]);
      {
        select();
        using missing = spyOn(registry, "familyByStorage").mockImplementation((id, registrations) =>
          storage(id, registrations?.filter(candidate => candidate !== entry)));
        await expect(tick()).rejects.toThrow("Unsupported or ambiguous media family");
        expect(missing.mock.calls.some(([id, entries]) => id === key && entries === families.descriptors)).toBe(true);
      }
      {
        select();
        const other = families.descriptors.find(candidate => candidate !== entry)!;
        using mismatch = spyOn(registry, "familyById").mockReturnValue(other);
        await expect(tick()).rejects.toThrow("Mismatched seed registration");
        expect(mismatch.mock.calls.some(([id, entries]) => id === entry.family && entries === families.descriptors)).toBe(true);
      }
      expect(f.repo.crossSeed.seedReceipt(operationId)).toEqual(receipt);
      expect(f.repo.crossSeed.pendingAdd(operationId)).toBeNull();
    }
    expect(seen.sort()).toEqual([...libraryFormats, album.family].sort());
    expect(invoke).not.toHaveBeenCalled();
    expect(effects).toEqual([]);
    expect(fetch).not.toHaveBeenCalled();
    expect(app.disc.registrations).toEqual(["original"]);
  });
}, 30_000);

test("missing worker identity leaves a lost seed add pending until its own provider returns", async () => {
  const f = await fixture();
  try {
    await utimes(f.canonical, 1, 1);
    const { operationId, scope } = f.command;
    const client = f.adapters.client!(scope);
    const add = client.ensureAdded.bind(client);
    client.ensureAdded = async input => {
      await add(input);
      throw Error("Lost seed reply");
    };
    const { jobId } = historicalSeed(forQueueCrossSeed(f.repo), f.command);
    const run = f.repo.jobs.getJobExecution(jobId)!.run_id;
    const tick = operationDispatcher(f.ctx);
    expect(await tick()).toBe(true);
    await expect(tick()).rejects.toThrow("Lost seed reply");
    const pending = f.repo.crossSeed.pendingAdd(operationId)!;
    const identity = { clientId: pending.ref.clientId, infoHash: pending.ref.nativeId };
    const holds = () => f.repo.registrations.state(identity).users;
    expect(holds()).toMatchObject([{ operationId }]);
    const resume = operationDispatcher(f.ctx);
    const wake = () => f.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [run]);
    {
      using inspect = spyOn(client, "inspect");
      const bind = LibraryStore.prototype.forFamilies;
      using missing = spyOn(LibraryStore.prototype, "forFamilies").mockImplementation(function (this: LibraryStore, entries) {
        return bind.call(this, entries.filter(entry => entry.family !== "movie"));
      });
      wake();
      await expect(resume()).rejects.toThrow("Mismatched seed registration");
      expect(inspect).not.toHaveBeenCalled();
      expect(f.repo.crossSeed.pendingAdd(operationId)).toEqual(pending);
      expect(holds()).toMatchObject([{ operationId }]);
    }
    wake();
    expect(await resume()).toBe(true);
    expect(f.repo.crossSeed.pendingAdd(operationId)).toBeNull();
    expect(holds()).toEqual([]);
    expect(f.repo.crossSeed.registrationOwner(pending.ref)).toBe(operationId);
    expect(f.counts().adds).toBe(1);
  } finally { await f.cleanup(); }
});
