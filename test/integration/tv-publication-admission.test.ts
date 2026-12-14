import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { randomUUID } from "node:crypto";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { runMigrations } from "../../src/db";
import { BooksRepo } from "../../src/repo";
import { prepareVideoStorage } from "../../src/media/video-storage";
import { publishTvVersion, tvRoots } from "../../src/tv/publication";
import { createJobExecutionRuntime } from "../../src/worker/execution";
import { CompletionSignals } from "../../src/runtime/completion-signals";
import { jobAdmissionBlocked } from "../../src/worker/locks";
import { reconcileTv } from "../../src/tv/maintenance";
import { createFixtureMovieServices } from "../fixtures/movie-services";

async function until(check: () => boolean | Promise<boolean>) {
  const end = Date.now() + 4000;
  while (!await check()) { if (Date.now() > end) throw new Error("Publication admission timed out"); await Bun.sleep(10); }
}

test.each(["replay", "legacy restart", "restart"])("parallel TV probes share the last admission wake: %s", async mode => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "tv-probe-wake-"));
  const db = new Database(path.join(root, "app.sqlite")); runMigrations(db);
  const repo = new BooksRepo(db), settings = repo.ensureSettings();
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "probe", username: "probe", isAdmin: true });
  const request = repo.tv.request(user.id, { key: "tvdb:703", tvdbId: 703, tmdbId: null, title: "Parallel", aliases: [],
    year: 2020, anime: false, relations: [], episodes: [{ key: "tvdb:70301", title: "Pilot", airDate: "2020-01-01",
      runtimeMinutes: 24, numbering: [{ scheme: "tvdb:aired", season: 1, episode: 1, absolute: 1 }] }]
  }, settings.movies.qualityPolicy, ["tvdb:70301"]);
  const jobId = repo.tv.startAcquisition(request.targetId, "initial", id => repo.createJob({
    type: "tv_acquire", payload: { acquisitionId: id }, maxAttempts: 1
  }).id, request.requestId, request.episodeIds).acquisition.job_id!;
  const file = path.join(root, "execution.sqlite");
  const lane = "tv-target:" + request.targetId;
  const activeLocks = new Set<string>();
  const finished: number[] = [];
  let passes = 0;
  const start = () => createJobExecutionRuntime({ repo, activeLocks, getSettings: () => settings, onLog() {} }, file, {
    torrentCompletionDirectory: path.join(root, "events"),
    processJob: async ctx => {
      if (++passes === 1) activeLocks.add(lane);
      await Promise.all([8, 9].map(async i => {
        // Uneven histories let one sibling reach its next wait before the other replays.
        if (passes > 1 && i === (mode === "restart" ? 8 : 9)) await Bun.sleep(5);
        await ctx.execution!.run("probe:" + i, () => { finished.push(i); });
      }));
      return "done";
    }
  });
  let runtime = await start();
  try {
    using journal = new Database(file);
    const signals = new CompletionSignals(journal, (id, slot) => runtime.engine.sendEvent(id, "podible-admission", slot));
    await runtime.reconcile();
    const runId = repo.getJobExecution(jobId)!.run_id;
    const parked = async () => (await runtime.engine.getRunStatus(runId))?.run.status === "waiting";
    const subscriptions = () => journal.query("SELECT slot FROM podible_completion_waits WHERE run_id=? AND source=?")
      .all(runId, "lane:" + lane);
    await until(parked);
    expect(subscriptions()).toHaveLength(1);
    if (mode === "replay") await signals.signal("lane:" + lane);
    else {
      await runtime.stop();
      if (mode === "legacy restart") {
        // The old journal could hold multiple unbounded waits without subscriptions.
        journal.query("DELETE FROM podible_completion_waits WHERE run_id=?").run(runId);
        journal.query("UPDATE workflow_runs SET wake_at=NULL WHERE id=?").run(runId);
        journal.query("UPDATE workflow_steps SET output='null' WHERE run_id=? AND kind='wait'").run(runId);
        journal.query(`INSERT INTO workflow_steps(id,run_id,name,kind,status,output,attempts,created_at,updated_at)
          VALUES(?,?,'podible:admission:probe:9:0','wait','waiting','null',0,?,?)`)
          .run(randomUUID(), runId, Date.now(), Date.now());
      }
      runtime = await start();
    }
    await until(async () => passes >= 2 && await parked());
    expect(finished).toEqual([]);
    expect(subscriptions()).toHaveLength(1);
    activeLocks.delete(lane);
    await signals.signal("lane:" + lane);
    await until(() => repo.getJobStatus(jobId) === "succeeded");
    expect(finished.sort()).toEqual([8, 9]);
    expect(subscriptions()).toHaveLength(0);
    expect(journal.query("SELECT 1 FROM workflow_steps WHERE run_id=? AND status='waiting'").get(runId)).toBeNull();
    expect(journal.query("SELECT 1 FROM workflow_events WHERE run_id=? AND event_name='podible-admission'").get(runId)).toBeNull();
  } finally { await runtime.stop(); db.close(); await fs.rm(root, { recursive: true, force: true }); }
}, 15000);

test.each([[false, false, false], [true, false, false], [false, true, false], [true, false, true]])(
  "staged TV owner takes next admission; in-flight=%s selected=%s event-driven=%s", async (inFlight, selected, eventDriven) => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-publication-admission-")));
  const db = new Database(path.join(root, "app.sqlite")); runMigrations(db);
  const repo = new BooksRepo(db), settings = repo.ensureSettings();
  settings.tv.managedRoot = root; settings.tv.plexViewPath = "/server/tv"; repo.updateSettings(settings);
  const roots = tvRoots(root, settings.tv.plexViewPath); await prepareVideoStorage(repo, roots.contentRoot);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "admission", username: "admission", isAdmin: true });
  const catalog = { key: "tvdb:701", tvdbId: 701, tmdbId: null, title: "Admission fixture", aliases: [], year: 2020,
    anime: false, relations: [], episodes: [1, 2, 3].map(id => ({ key: `tvdb:${70100 + id}`, title: `Episode ${id}`,
      airDate: "2020-01-01", runtimeMinutes: 24, refs: [{ provider: "tvdb" as const, id: String(70100 + id), source: "fixture" }],
      numbering: [{ scheme: "tvdb:aired", season: 1, episode: id, absolute: id }] })) };
  const request = repo.tv.request(user.id, catalog, settings.movies.qualityPolicy, catalog.episodes.map(ep => ep.key));
  const enqueue = (episodeId: number) => repo.tv.startAcquisition(request.targetId, "initial", id => repo.createJob({
    type: "tv_acquire", payload: { acquisitionId: id }, maxAttempts: 1
  }).id, request.requestId, [episodeId]).acquisition;
  let release!: () => void; const hold = new Promise<void>(resolve => { release = resolve; });
  let held = false, afterRead = 0, published = false, ownerId = 0, versionId = 0;
  const runtime = await createJobExecutionRuntime({ repo, getSettings: () => repo.getSettings(), onLog() {} },
    path.join(root, "execution.sqlite"), { torrentCompletionDirectory: eventDriven ? path.join(root, "events") : undefined, processJob: async (ctx, job) => {
      if (job.id === ownerId) await ctx.execution!.run("publish", () => publishTvVersion({ repo: ctx.repo.tv, roots,
        targetId: request.targetId, versionId, assertActive: () => ctx.execution!.assertActive(), library: {
          scan: async () => {}, verify: async (_entry, files) => {
            expect(afterRead).toBe(0);
            expect(files[0]!.episodes[0]!.refs.some(ref => ref.id === "70101")).toBe(true);
            const local = path.join(roots.viewRoot, path.posix.relative(roots.serverViewRoot, files[0]!.serverPath));
            expect(await fs.readFile(local, "utf8")).toBe("verified episode");
            published = true; return true;
          }
        } }));
      else {
        await ctx.execution!.run("long-read", async () => { if (!published) { held = true; await hold; } });
        await ctx.execution!.run("after-read", () => { expect(published).toBe(true); afterRead++; });
      }
      return "done";
    } });
  const first = enqueue(request.episodeIds[1]!);
  try {
    if (inFlight) { await runtime.reconcile(); await until(() => held); }
    const second = enqueue(request.episodeIds[2]!);
    const owner = enqueue(request.episodeIds[0]!); ownerId = owner.job_id!;
    const id = randomUUID(), relativePath = `files/${id.slice(0, 2)}/${id}.mkv`;
    await fs.mkdir(path.dirname(path.join(roots.contentRoot, relativePath)), { recursive: true });
    await fs.writeFile(path.join(roots.contentRoot, relativePath), "verified episode", { mode: 0o444 });
    versionId = repo.tv.recordVersion(owner.id, { identityVerified: true }, [{ id, relativePath, sizeBytes: 16,
      probe: {}, episodeIds: [request.episodeIds[0]!] }]);
    if (selected) db.query("UPDATE tv_targets SET revision=17 WHERE id=?").run(request.targetId);
    repo.tv.stagePublication(request.targetId, versionId);
    if (selected) {
      repo.tv.promotePublication(request.targetId, versionId, 17);
      expect(repo.tv.publications()[0]!.expected_revision).toBe(17);
      expect(repo.tv.target(request.targetId)!.revision).toBe(18);
    }
    expect(jobAdmissionBlocked(repo, repo.getJob(ownerId)!)).toBe(false);
    expect(jobAdmissionBlocked(repo, repo.getJob(first.job_id!)!)).toBe(true);
    expect(jobAdmissionBlocked(repo, { ...repo.getJob(ownerId)!, type: "tv_reconcile" })).toBe(false);
    await runtime.reconcile();
    if (inFlight) {
      await until(async () => (await runtime.engine.getRunStatus(repo.getJobExecution(second.job_id!)!.run_id))?.run.status === (eventDriven ? "waiting" : "sleeping"));
      expect(published).toBe(false); expect(afterRead).toBe(0);
      expect(runtime.diagnostics().effects.some(effect => effect.jobId === first.job_id && effect.stepName === "long-read")).toBe(true);
      if (eventDriven) {
        // Simulate a lost notification and advance the persisted deadline.
        using journal = new Database(path.join(root, "execution.sqlite"));
        const runId = repo.getJobExecution(second.job_id!)!.run_id;
        const wakeAt = (await runtime.engine.getRunStatus(runId))!.run.wakeAt;
        expect(wakeAt).toBeGreaterThan(Date.now());
        expect(journal.query("DELETE FROM podible_completion_waits WHERE run_id=? AND source LIKE 'lane:%'").run(runId).changes).toBe(1);
        const past = Date.now() - 1;
        journal.query("UPDATE workflow_steps SET output=? WHERE run_id=? AND kind='wait' AND status='waiting'").run(String(past), runId);
        journal.query("UPDATE workflow_runs SET wake_at=? WHERE id=?").run(past, runId);
        // A timeout only rechecks admission; the publisher still has priority.
        await until(() => !!journal.query("SELECT 1 FROM podible_completion_waits WHERE run_id=? AND source LIKE 'lane:%'").get(runId));
        expect(afterRead).toBe(0);
      }
      release();
    }
    await until(() => repo.getJobStatus(ownerId) === "succeeded").catch(async error => {
      throw new Error(`${error.message}: ${JSON.stringify({ jobs: [first, second, owner].map(acq => repo.getJob(acq.job_id!)),
        diagnostics: runtime.diagnostics(), runs: await Promise.all([first, second, owner].map(acq =>
          runtime.engine.getRunStatus(repo.getJobExecution(acq.job_id!)!.run_id))) })}`);
    });
    expect(published).toBe(true);
    if (!inFlight) { expect(held).toBe(false); release(); }
    await until(() => [first, second].every(acq => repo.getJobStatus(acq.job_id!) === "succeeded"));
    expect(afterRead).toBe(2);
    expect(repo.tv.publications()).toEqual([]);
    expect(jobAdmissionBlocked(repo, repo.getJob(first.job_id!)!)).toBe(false);
    expect(repo.tv.activeEpisodes(request.targetId)).toEqual([{ episode_id: request.episodeIds[0]!, version_id: versionId }]);
    expect(repo.tv.target(request.targetId)!.revision).toBe(selected ? 18 : 1);
  } finally { release(); await runtime.stop(); db.close(); await fs.rm(root, { recursive: true, force: true }); }
}, 15000);

test.each([false, true])("unfenced reconciliation clears an abandoned publication; selected=%s", async selected => {
  const root = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "tv-abandoned-publication-")));
  const db = new Database(path.join(root, "app.sqlite")); runMigrations(db);
  const repo = new BooksRepo(db), settings = repo.ensureSettings();
  settings.tv.managedRoot = root; settings.tv.plexViewPath = "/server/tv"; repo.updateSettings(settings);
  const roots = tvRoots(root, settings.tv.plexViewPath); await prepareVideoStorage(repo, roots.contentRoot);
  const user = repo.identity.upsertUser({ provider: "local", providerUserId: "abandoned", username: "abandoned", isAdmin: true });
  const catalog = { key: "tvdb:702", tvdbId: 702, tmdbId: null, title: "Abandoned fixture", aliases: [], year: 2020,
    anime: false, relations: [], episodes: [1, 2].map(id => ({ key: `tvdb:${70200 + id}`, title: `Episode ${id}`,
      airDate: "2020-01-01", runtimeMinutes: 24,
      numbering: [{ scheme: "tvdb:aired", season: 1, episode: id, absolute: id }] })) };
  const request = repo.tv.request(user.id, catalog, settings.movies.qualityPolicy, catalog.episodes.map(ep => ep.key));
  const enqueue = (episodeId: number) => repo.tv.startAcquisition(request.targetId, "initial", id => repo.createJob({
    type: "tv_acquire", payload: { acquisitionId: id }, maxAttempts: 1
  }).id, request.requestId, [episodeId]).acquisition;
  const fixture = createFixtureMovieServices(root);
  let scans = 0, verifications = 0, entered = false;
  const runtime = await createJobExecutionRuntime({ repo, getSettings: () => repo.getSettings(), onLog() {}, tvServices: {
    ...fixture.services, search: async () => { throw new Error("Reconciliation must not search"); },
    decider: () => { throw new Error("Reconciliation must not invoke an agent"); },
    library: { scan: async () => { scans++; }, verify: async () => { verifications++; return true; } }
  } }, path.join(root, "execution.sqlite"), { processJob: async (ctx, job) => {
    if (job.type === "tv_reconcile") return reconcileTv(ctx);
    await ctx.execution!.run("contender", () => { expect(repo.tv.publications()).toEqual([]); entered = true; });
    return "done";
  } });
  try {
    const owner = enqueue(request.episodeIds[0]!);
    const id = randomUUID(), relativePath = `files/${id.slice(0, 2)}/${id}.mkv`;
    await fs.mkdir(path.dirname(path.join(roots.contentRoot, relativePath)), { recursive: true });
    await fs.writeFile(path.join(roots.contentRoot, relativePath), "episode", { mode: 0o444 });
    const versionId = repo.tv.recordVersion(owner.id, { identityVerified: true }, [{ id, relativePath, sizeBytes: 7,
      probe: {}, episodeIds: [request.episodeIds[0]!] }]);
    repo.tv.stagePublication(request.targetId, versionId);
    if (selected) repo.tv.promotePublication(request.targetId, versionId, 0);
    repo.markJobCancelled(owner.job_id!);
    const contender = enqueue(request.episodeIds[1]!);
    await runtime.reconcile();
    await until(async () => (await runtime.engine.getRunStatus(repo.getJobExecution(contender.job_id!)!.run_id))?.run.status === "sleeping");
    expect(entered).toBe(false);
    const maintenance = repo.createJob({ type: "tv_reconcile" });
    expect(jobAdmissionBlocked(repo, maintenance)).toBe(false);
    await runtime.reconcile();
    await until(() => repo.getJobStatus(maintenance.id) === "succeeded");
    await until(() => repo.getJobStatus(contender.job_id!) === "succeeded");
    expect(repo.tv.publications()).toEqual([]); expect(entered).toBe(true);
    expect(scans).toBeGreaterThan(0); expect(verifications).toBe(selected ? 1 : 0);
    expect(repo.tv.activeEpisodes(request.targetId)).toEqual(selected ? [{ episode_id: request.episodeIds[0]!, version_id: versionId }] : []);
    expect(await fs.readFile(path.join(roots.contentRoot, relativePath), "utf8")).toBe("episode");
  } finally { await runtime.stop(); db.close(); await fs.rm(root, { recursive: true, force: true }); }
}, 15000);
