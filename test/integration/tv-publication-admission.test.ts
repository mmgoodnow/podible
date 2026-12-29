import { acquisitionWork } from "../../src/db/lifecycle/acquisition-schedule";
import { forStateWrite } from "../fixtures/inputs";
import { storedTvAttempt, admittedJob } from "../fixtures/jobs";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { openDatabase } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { publishTvVersion, tvRoots } from "../../src/tv/publication";
import { testWorker, tickJob } from "../fixtures/native-worker";
import { admissionKeys } from "../fixtures/job-admission";
import { createFixtureMovieServices } from "../fixtures/movie-services";

async function until(check: () => boolean | Promise<boolean>) {
  const end = Date.now() + 4000;
  while (!await check()) { if (Date.now() > end) throw new Error("Publication admission timed out"); await Bun.sleep(10); }
}

for (const selected of [false, true]) test(`reconciliation clears an abandoned publication; selected=${selected}`, async () => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-abandoned-publication-")));
  const db = openDatabase(path.join(root, "app.sqlite"));
  const repo = testStores(db), settings = repo.settings.ensureSettings();
  settings.tv.managedRoot = root; settings.tv.plexViewPath = "/server/tv"; repo.settings.updateSettings(settings);
  const roots = tvRoots(root, settings.tv.plexViewPath); await prepareVideoStorage(forStateWrite(repo), roots.contentRoot);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "abandoned", username: "abandoned", isAdmin: true });
  const catalog = { key: "tvdb:702", tvdbId: 702, tmdbId: null, title: "Abandoned fixture", aliases: [], year: 2020,
    anime: false, relations: [], episodes: [1, 2].map(id => ({ key: `tvdb:${70200 + id}`, title: `Episode ${id}`,
      airDate: "2020-01-01", runtimeMinutes: 24,
      numbering: [{ scheme: "tvdb:aired", season: 1, episode: id, absolute: id }] })) };
  const request = repo.tv.request(user.id, catalog, settings.movies.qualityPolicy, catalog.episodes.map(ep => ep.key));
  const enqueue = (episodeId: number) => admittedJob(repo.jobs, storedTvAttempt(repo, repo.jobs.admit({ kind: "tv", requestId: request.requestId, reason: "initial", episodes: [episodeId] }).primary!), { maxAttempts: 1 }).acquisition;
  const fixture = createFixtureMovieServices(root);
  let scans = 0, verifications = 0, entered = false;
  const start = () => testWorker({ db: repo.db, getSettings: () => repo.settings.ensureSettings(), onLog() {}, tvServices: {
    ...fixture.services, search: async () => { throw new Error("Reconciliation must not search"); },
    decider: () => { throw new Error("Reconciliation must not invoke an agent"); },
    library: { scan: async () => { scans++; }, verify: async () => { verifications++; return true; } }
  } });
  let runtime: Awaited<ReturnType<typeof start>> | undefined;
  try {
    const owner = enqueue(request.episodeIds[0]!);
    const id = randomUUID(), relativePath = `files/${id.slice(0, 2)}/${id}.mkv`;
    await fs.mkdir(path.dirname(path.join(roots.contentRoot, relativePath)), { recursive: true });
    await fs.writeFile(path.join(roots.contentRoot, relativePath), "episode", { mode: 0o444 });
    const versionId = repo.tv.recordVersion(owner.id, { identityVerified: true }, [{ id, relativePath, sizeBytes: 7,
      probe: {}, episodeIds: [request.episodeIds[0]!] }]);
    repo.tv.stagePublication(request.targetId, versionId);
    if (selected) repo.tv.promotePublication(request.targetId, versionId, 0, {verified:["tv:"+request.targetId+":"+request.episodeIds[0]!]});
    expect(repo.tv.publicationAcquisitionId(request.targetId)).toBe(owner.id);
    expect(repo.tv.transaction(() => repo.tv.publicationRecovery(repo.tv.publications()[0]!))).toBe("wait");
    const run = "acquisition:tv:"+owner.id;
    const claim = repo.operations.claimIndependent(acquisitionWork,run)!;
    repo.operations.advance(claim,()=>({to:"retry",reason:"interrupted publication",at:Date.now(),limit:1}));
    expect(repo.operations.get(run)?.status).toBe("failed");
    if (selected) {
      const retry = repo.jobs.schedule({type:"tv_reconcile"});
      await tickJob({db: repo.db,getSettings:() => settings,tvServices:{
        ...fixture.services,search:async () => { throw new Error("Unexpected search"); },
        decider:() => { throw new Error("Unexpected agent"); },
        library:{scan:async () => {},verify:async () => {
          expect(repo.operations.retryFailed("acquisition",run)).toBe(true);
          return true;
        }},
      }},retry.id);
      expect(repo.jobs.getJobStatus(retry.id)).toBe("succeeded");
      expect(repo.tv.publicationAcquisitionId(request.targetId)).toBe(owner.id);
      expect(repo.operations.get(run)?.status).toBe("ready");
      expect(repo.operations.cancel(run)).toBe(true);
    }
    const contender = enqueue(request.episodeIds[1]!);
    const receipt = repo.jobs.acquisitionReceipt("tv:"+contender.id);
    runtime = await start();
    await runtime.reconcile();
    expect(admissionKeys(repo, receipt) === undefined).toBe(true);
    const maintenance = repo.jobs.schedule({ type: "tv_reconcile" });
    expect(admissionKeys(repo, maintenance.id) === undefined).toBe(false);
    await runtime.reconcile();
    await until(() => repo.jobs.getJobStatus(maintenance.id) === "succeeded");
    expect(repo.tv.publications()).toEqual([]);
    expect(admissionKeys(repo, receipt) === undefined).toBe(false);
    expect(scans).toBeGreaterThan(0); expect(verifications).toBe(selected ? 1 : 0);
    expect(repo.tv.activeEpisodes(request.targetId)).toEqual(selected ? [{ episode_id: request.episodeIds[0]!, version_id: versionId }] : []);
    expect(await fs.readFile(path.join(roots.contentRoot, relativePath), "utf8")).toBe("episode");
  } finally { await runtime?.stop(); db.close(); await fs.rm(root, { recursive: true, force: true }); }
}, 15000);
