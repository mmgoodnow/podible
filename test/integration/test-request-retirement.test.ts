import { setJob, seedJob } from "../fixtures/jobs";
import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import path from "node:path";
import { MINIMUM_SEED_SECONDS as minimum } from "../../src/media/torrent-stewardship-types";
import { processTorrentRetirements, retireTestRequest } from "../../src/media/torrent-retirement-worker";
import { retirementFixture } from "../fixtures/torrent-retirement";
import { daemonRemovalProof } from "../../src/media/torrent-retirement-transmission";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixtureTvEntry, fixtureTvCatalog } from "../fixtures/tv-catalog";
import { refreshNativeTvRequests, requestTvSelection } from "../../src/tv/service";

test("TV metadata refresh preserves the marker; an explicit re-request adopts the season", async () => {
  const f = await retirementFixture();
  try {
    const { repo } = f, { catalog } = fixtureTvCatalog();
    const admin = repo.identity.upsertUser({ provider: "local", providerUserId: "tester", username: "Tester", isAdmin: true });
    const selection = { tmdbId: 70, seasonNumbers: [1] };
    const request = await requestTvSelection(repo, catalog, admin.id, selection, { testOnly: true });
    expect((await refreshNativeTvRequests(repo, catalog)).refreshed).toBe(1);
    expect(repo.testRequests.pending()[0]?.requestId).toBe(request.requestId);
    await expect(requestTvSelection(repo, catalog, admin.id, selection, { testOnly: true })).rejects.toThrow("existing show");
    await requestTvSelection(repo, catalog, admin.id, selection);
    expect(repo.testRequests.pending()).toEqual([]);
  } finally { await f.close(); }
});

test("test book waits for actual seeding and reconciles a lost acknowledgement without removing twice", async () => {
  const f = await retirementFixture({ testBook: true, frozenSeedSeconds: minimum - 1 });
  try {
    const now = Date.now() + 50 * 86400_000;
    f.setNow(now);
    const tick = () => processTorrentRetirements(f.ctx, f.job, { source: "books", offset: 0 },
      f.adapters);
    const book = f.repo.testRequests.pending()[0]!;
    await tick();
    expect(f.repo.catalog.getBookRow(book.itemId)).not.toBeNull();
    expect(f.removeCount()).toBe(0);
    f.record()!.secondsSeeding = minimum;
    f.record()!.error = 0;
    await tick();
    expect(f.repo.catalog.getBookRow(book.itemId)).not.toBeNull(); // Old tracker report.
    const tracker = (f.record()!.trackerStats as Record<string,unknown>[])[0]!;
    Object.assign(tracker,{lastAnnounceTime:Math.floor(now/1000),lastAnnounceSucceeded:true,lastAnnounceResult:"Success"});
    f.record()!.secondsSeeding--;
    await tick();
    expect(f.repo.catalog.getBookRow(book.itemId)).not.toBeNull(); // Live tracker but still under the minimum.
    f.record()!.secondsSeeding++;
    await tick();
    expect(f.repo.catalog.getBookRow(book.itemId)).toBeNull();
    expect(f.repo.testRequests.pending()[0]!.phase).toBe("withdrawn");
    f.loseAck();
    await tick();
    expect(f.service.pending()[0]?.phase).toBe("uncertain");
    await tick();
    expect(f.repo.testRequests.pending()).toEqual([]);
    expect(f.removeCount()).toBe(1);
    expect(await fs.readFile(f.retainedFile, "utf8")).toBe("seed data must survive");
  } finally { await f.close(); }
});

test("a second item's binding blocks retirement even after 30 seed days", async () => {
  const f = await retirementFixture({ testBook: true });
  try {
    const { repo } = f;
    const book = repo.testRequests.pending()[0]!;
    const movie = repo.movies.request(book.userId, fixtureMovie, repo.getSettings().movies.qualityPolicy);
    const a = repo.movies.startAcquisition(movie.targetId, "initial", () =>
      repo.createJob({ type: "metadata_hydration" }).id).acquisition;
    f.db.query("INSERT INTO movie_acquisition_downloads(acquisition_id,torrent_id) SELECT ?,torrent_id FROM book_torrent_bindings")
      .run(a.id);
    await retireTestRequest(f.ctx, f.job, book, f.service, f.daemon);
    expect(repo.catalog.getBookRow(book.itemId)).not.toBeNull();
    expect(f.readCount()).toBe(0);
    expect(f.removeCount()).toBe(0);
  } finally { await f.close(); }
});

test("an independent book claim blocks test retirement even if the test marker remains", async () => {
  const f = await retirementFixture({ testBook: true });
  try {
    const book = f.repo.testRequests.pending()[0]!;
    const reader = f.repo.identity.upsertUser({ provider: "local", providerUserId: "reader", username: "Reader", isAdmin: false });
    f.repo.catalog.recordRequest(book.itemId, reader.id);
    await retireTestRequest(f.ctx, f.job, book, f.service, f.daemon);
    expect(f.repo.catalog.getBookRow(book.itemId)).not.toBeNull();
    expect(f.readCount()).toBe(0);
    expect(f.removeCount()).toBe(0);
  } finally { await f.close(); }
});

test("ordinary book adoption during client read cancels test cleanup", async () => {
  const f = await retirementFixture({ testBook: true });
  try {
    const book = f.repo.testRequests.pending()[0]!;
    f.setReadHook(() => f.repo.testRequests.adopt("book", book.itemId));
    await expect(retireTestRequest(f.ctx, f.job, book, f.service, f.daemon)).rejects.toThrow("ownership changed");
    expect(f.repo.testRequests.pending()).toEqual([]);
    expect(f.repo.catalog.getBookRow(book.itemId)).not.toBeNull();
    expect(f.removeCount()).toBe(0);
  } finally { await f.close(); }
});

for (const kind of ["movie", "tv"] as const) {
  test(kind + " test withdraws only after all registrations qualify and retires records without data deletion", async () => {
    const f = await retirementFixture();
    try {
      const { repo } = f;
      const settings = repo.getSettings();
      const media = kind === "movie" ? "movies" : "tv";
      settings[media].managedRoot = path.join(f.root, media);
      repo.updateSettings(settings);
      const user = repo.identity.upsertUser({ provider: "local", providerUserId: "tester", username: "Tester", isAdmin: true });
      const policy = settings.movies.qualityPolicy;
      const request = kind === "movie" ? repo.movies.request(user.id, fixtureMovie, policy)
        : repo.tv.requestSeasons(user.id, fixtureTvEntry(), policy, [1]);
      const { targetId, requestId } = request;
      if (kind === "tv") repo.retention.request({ namespace: "tv-target", id: String(targetId) }, { expectedRevision: 0, reason: "Test" });
      repo.transaction(() => repo.testRequests.mark(kind, targetId, requestId, user.id));
      const records = new Map<string, NonNullable<ReturnType<typeof f.record>>>();
      for (const name of ["b", "c"]) {
        const hash = name.repeat(40);
        const create = () => {
          const job = repo.createJob({ type: "metadata_hydration" });
          setJob(repo,job.id,{status:"succeeded"});
          return job.id;
        };
        const a = kind === "movie" ? repo.movies.startAcquisition(targetId, "initial", create).acquisition
          : repo.tv.startAcquisition(targetId, "initial", create, requestId).acquisition;
        repo[media].bindDownload(a.id, { clientId: f.daemon.clientId, nativeId: hash }, { rootId: media, relativePath: name }, "fixture");
        repo[media].finishAcquisition(a.id);
        const dir = path.join(settings[media].managedRoot, "downloads", name);
        await fs.mkdir(dir, { recursive: true });
        records.set(hash, { ...f.record()!, hashString: hash, downloadDir: dir, labels: ["Podible " + (kind === "movie" ? "Movies" : "TV")],
          secondsSeeding: name === "b" ? minimum : minimum - 1 });
      }

      f.daemon.read = async binding => ({ ...f.identities, clientId: binding.clientId, record: records.get(binding.hash) ?? null });
      f.daemon.removeRecord = async (binding, snapshot, obligation, beforeSend) => {
        expect(obligation).toBe("minimum");
        beforeSend(daemonRemovalProof(binding,snapshot,f.now())!);
        records.delete(binding.hash);
      };
      const step = () => retireTestRequest(f.ctx, f.job, repo.testRequests.pending()[0]!, f.service, f.daemon);
      await step();
      expect(repo[media].requestById(requestId)?.withdrawn_at).toBeNull();
      records.get("c".repeat(40))!.secondsSeeding = minimum;
      await step();
      expect(repo[media].requestById(requestId)?.withdrawn_at).toBeTruthy();
      await step();
      await step();
      await step();
      expect(records.size).toBe(0);
      expect(repo.testRequests.pending()).toEqual([]);
    } finally { await f.close(); }
  });
}
