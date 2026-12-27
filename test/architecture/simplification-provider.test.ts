import { historicalSeed } from "../fixtures/historical-reuse";
import { crossSeedOffer } from "../../src/runtime/persistence/engine-seed";
import { expect, test } from "bun:test";
import { utimes } from "node:fs/promises";
import { fetchAutobrrTorrentBytes, MetainfoHttpError } from "../../src/media/metainfo-client";
import { rememberSelectedCopies } from "../../src/media/selected-copies";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { fixture } from "../fixtures/cross-seed";
import { forCrossSeedOffer, forQueueCrossSeed, forRememberSelectedCopies } from "../fixtures/inputs";
import { movieLibrary } from "../fixtures/movie-library";

test("S3 provider holds apply to acquisition and reuse", async () => {
  for (const status of [503, 429, null]) {
    const movie = await movieLibrary();
    const seed = await fixture(undefined, undefined, "", true);
    try {
      await utimes(seed.canonical, 1, 1);
      movie.fixture.addOffer("selected", 1920);
      const acquire = movie.enqueue().job_id!;
      const { jobId } = historicalSeed(forQueueCrossSeed(seed.repo), seed.command);
      const transport = Object.assign(async () => {
        if (!status) throw Object.assign(new Error("private"), { code: "ECONNRESET" });
        return new Response(null, { status, headers: { "Retry-After": "120" } });
      }, { preconnect: fetch.preconnect });
      const unavailable = () => fetchAutobrrTorrentBytes("https://fixture.invalid/private", transport);
      const fetchMovie = movie.fixture.services.fetchMetainfo;
      movie.fixture.services.fetchMetainfo = seed.adapters.fetchMetainfo = unavailable;
      async function holds(repo: typeof seed.repo, host: typeof seed.ctx, job: number, stage = "wait-provider") {
        const id = repo.jobs.getJobExecution(job)!.run_id;
        const layout = repo.operations.get(id)!.state_json;
        const delay = status ? 120_000 : 60_000;
        for (let turn = 0; turn < 4; turn++) {
          const before = Date.now();
          expect(await operationDispatcher(host)()).toBe(true);
          const row = repo.operations.get(id)!;
          expect(row).toMatchObject({ status: "waiting", stage, failures: 0, lease: null });
          expect(row.due_ms).toBeGreaterThanOrEqual(before + delay);
          expect(row.due_ms).toBeLessThanOrEqual(Date.now() + delay);
          expect(row.state_json ?? "").not.toContain("private");
          if (stage === "register") expect(row.state_json).toBe(layout);
          expect(repo.jobs.activityReuseFailure(job)).toBeNull();
          expect(repo.operations.wake(id)).toBe(true);
        }
      }
      await holds(movie.repo, movie.context, acquire);
      await holds(seed.repo, seed.ctx, jobId);
      expect(movie.fixture.stats.snatches + seed.counts().adds).toBe(0);
      movie.fixture.services.fetchMetainfo = fetchMovie;
      seed.adapters.fetchMetainfo = async () => seed.metainfo;
      await operationDispatcher(movie.context)();
      expect(movie.fixture.stats.snatches).toBe(1);
      const tick = operationDispatcher(seed.ctx);
      await tick();
      seed.adapters.fetchMetainfo = unavailable;
      await holds(seed.repo, seed.ctx, jobId, "register");
      expect(seed.counts().adds).toBe(0);
      seed.adapters.fetchMetainfo = async () => seed.metainfo;
      await tick();
      seed.repo.operations.signalTransfers();
      await tick();
      expect(seed.counts()).toMatchObject({ adds: 1, resumes: 1 });
      expect(seed.repo.crossSeed.receipt(seed.command.operationId)?.outcome).toMatchObject({ kind: "seeding", downloadedBytes: 0 });
    } finally {
      await seed.cleanup();
      await movie.close();
    }
  }
});

test("S3 recovery cannot substitute an unrelated offer", async () => {
  const movie = await movieLibrary();
  const seed = await fixture(undefined, undefined, "", true);
  try {
    const { services, addOffer } = movie.fixture;
    const chosen = addOffer("chosen", 1920);
    const job = movie.enqueue().job_id!;
    const expired = async () => { throw new MetainfoHttpError(410, 0); };
    services.fetchMetainfo = async () => { throw new MetainfoHttpError(503, 120_000); };
    expect(await operationDispatcher(movie.context)()).toBe(true);
    const other = "https://fixture.invalid/other";
    let searches = 0;
    services.search = async () => {
      searches++;
      return { offers: [{ ...chosen, title: "Other", url: other }], warnings: [] };
    };
    const requests: string[] = [];
    services.fetchMetainfo = async offer => {
      requests.push(offer.url);
      return expired();
    };
    movie.repo.operations.wake(movie.repo.jobs.getJobExecution(job)!.run_id);
    await expect(operationDispatcher(movie.context)()).rejects.toThrow("HTTP 410");
    expect(searches).toBe(1);
    expect(requests).toEqual([chosen.url]);
    expect(movie.fixture.stats.snatches).toBe(0);

    const { scope, releaseId } = seed.command;
    const copy = { ...crossSeedOffer(forCrossSeedOffer(seed.repo), seed.command), inboxId: releaseId };
    const group = rememberSelectedCopies(forRememberSelectedCopies(seed.repo), scope, 1,
      { ...copy, key: "selected" }, [copy]);
    const { jobId } = historicalSeed(forQueueCrossSeed(seed.repo), {
      scope, operationId: seed.command.operationId, selectionCopyId: group.copies[0]!.id,
    });
    seed.adapters.fetchMetainfo = expired;
    const tick = operationDispatcher(seed.ctx);
    await expect(tick()).rejects.toThrow("podible:metainfo-http:410");
    const original = seed.repo.releaseInbox.entries([releaseId!])[0]!.result;
    requests.length = 0;
    seed.adapters.fetchMetainfo = async offer => {
      requests.push(offer.url);
      return seed.metainfo;
    };
    const retry = () => seed.db.run("UPDATE operations SET due_ms=0 WHERE id=?", [seed.repo.jobs.getJobExecution(jobId)!.run_id]);
    // Simulate corrupted retained evidence under the exact same inbox ID.
    seed.db.run("UPDATE release_inbox SET payload_json=? WHERE id=?",
      [JSON.stringify({ ...original, title: "Other", url: other }), releaseId!]);
    retry();
    await expect(tick()).rejects.toThrow("reuse-metainfo");
    expect(requests).toEqual([]);
    seed.repo.releaseInbox.ingest("reuse-fixture", [{ ...original, url: copy.url + "?fresh" }], new Date().toISOString());
    retry();
    expect(await tick()).toBe(true);
    expect(requests).toEqual([copy.url + "?fresh"]);
    expect(seed.counts().adds).toBe(0);
  } finally {
    await seed.cleanup();
    await movie.close();
  }
});
