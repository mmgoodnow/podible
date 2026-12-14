import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { hashSessionToken } from "../../src/auth";
import { runMigrations, finalizeJobJournalMigration } from "../../src/db";
import {
  movieRequestViewSchema,
  type MovieRequestView,
} from "../../src/movies/contracts";
import { BooksRepo } from "../../src/repo";
import { jobJournalReader } from "../../src/worker/job-journal";
import { fixtureMovie } from "../fixtures/movie-services";
import { machineReader } from "../fixtures/movie-machine/scheduler";
import {
  checkpointFile,
  upgradeServerViewRoot,
  type UpgradeControl,
  type UpgradeFixtureState,
} from "../fixtures/movie-upgrade-process";

async function waitFor<T>(
  label: string,
  read: () => Promise<T | undefined>,
): Promise<T> {
  const deadline = Date.now() + 12_000;
  while (Date.now() < deadline) {
    const value = await read();
    if (value !== undefined) return value;
    await Bun.sleep(20);
  }
  throw new Error(`Timed out waiting for ${label}`);
}

type Engine = "reflow" | "pilot" | "sqlite";
async function setup(engine: Engine, plexAttempts = 3, initialize: typeof runMigrations = runMigrations) {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-upgrade-acceptance-")),
  );
  const db = new Database(path.join(root, "app.sqlite"));
  db.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000");
  initialize(db);
  if (engine === "sqlite") finalizeJobJournalMigration(db);
  const repo = new BooksRepo(db);
  if (engine === "sqlite") repo.useOperationJobs();
  const settings = repo.ensureSettings();
  Object.assign(settings.movies, {
    managedRoot: root,
    plexViewPath: upgradeServerViewRoot,
  });
  repo.updateSettings(settings);
  for (const token of ["owner", "stranger"]) {
    const user = repo.identity.upsertUser({
      provider: "local", providerUserId: token, username: token, isAdmin: false,
    });
    repo.identity.createSession(user.id, hashSessionToken(token), null, "browser");
  }
  let control: UpgradeControl = {
    offers: ["original"], plexVerified: true, pauseAt: [],
  };
  const configure = async (changes: Partial<UpgradeControl>) => {
    control = { ...control, ...changes };
    await fs.writeFile(
      path.join(root, "control.json.tmp"), JSON.stringify(control),
    );
    await fs.rename(
      path.join(root, "control.json.tmp"), path.join(root, "control.json"),
    );
  };
  await configure({});
  const launch = (previous?: string) => Bun.spawn(
    [
      process.execPath, "run",
      path.resolve(previous ?? path.resolve(import.meta.dir, "../.."), "test/fixtures/movie-upgrade-process.ts"), root, engine, String(plexAttempts),
    ],
    {
      cwd: path.resolve(import.meta.dir, "../.."),
      stdin: "ignore", stdout: "ignore", stderr: "pipe",
    },
  );
  let worker:
    | { child: ReturnType<typeof launch>; stderr: Promise<string> }
    | undefined;
  let port = 0;
  const crash = async () => {
    if (!worker) return;
    worker.child.kill("SIGKILL");
    await worker.child.exited;
    const stderr = await worker.stderr;
    expect(worker.child.signalCode, stderr).toBe("SIGKILL");
    worker = undefined;
    expect(stderr).toBe("");
  };
  const start = async (previous?: string) => {
    await fs.rm(path.join(root, "ready.json"), { force: true });
    const child = launch(previous);
    worker = { child, stderr: new Response(child.stderr).text() };
    const ready = await waitFor("child HTTP/RPC listener", async () => {
      if (child.exitCode !== null)
        throw new Error(`Movie worker exited: ${await worker!.stderr}`);
      const text = await fs.readFile(path.join(root, "ready.json"), "utf8")
        .catch((error: NodeJS.ErrnoException) => {
          if (error.code === "ENOENT") return undefined;
          throw error;
        });
      return text
        ? JSON.parse(text) as { port: number; pid: number }
        : undefined;
    });
    port = ready.port;
    if (engine !== "sqlite") repo.bindJobJournalReader(
      engine === "pilot" ? machineReader(db) : jobJournalReader(path.join(root, "execution.sqlite")),
    );
    return ready.pid;
  };
  const exchange = async (method: string, params: unknown, token = "owner") => {
    const response = await fetch(`http://127.0.0.1:${port}/rpc`, {
      method: "POST",
      headers: {
        cookie: `podible_session=${token}`, "Content-Type": "application/json",
      },
      body: JSON.stringify({ jsonrpc: "2.0", id: 1, method, params }),
      signal: AbortSignal.timeout(3000),
    });
    return await response.json() as {
      result?: { request: unknown };
      error?: { code: number; message: string };
    };
  };
  const rpc = async (method: string, params: unknown) => {
    const body = await exchange(method, params);
    expect(body.error).toBeUndefined();
    return movieRequestViewSchema.parse(body.result?.request);
  };
  const view = (requestId: number) => rpc("requests.get", { requestId });
  const settled = (requestId: number, status = "succeeded") =>
    waitFor(`request job ${status}`, async () => {
      const current = await view(requestId);
      if (current.job?.status === "failed" && status !== "failed")
        throw new Error(JSON.stringify(current));
      return current.job?.status === status ? current : undefined;
    });
  const paused = (name: string) =>
    waitFor(`upgrade checkpoint ${name}`, async () => {
      if (!worker || worker.child.exitCode !== null)
        throw new Error("Movie worker exited before checkpoint");
      return await fs.readFile(checkpointFile(root, name), "utf8")
        .then((text) => JSON.parse(text) as { jobId: number; pid: number })
        .catch((error: NodeJS.ErrnoException) => {
          if (error.code === "ENOENT") return undefined;
          throw error;
        });
    });
  const release = (name: string) =>
    fs.writeFile(`${checkpointFile(root, name)}.continue`, "resume");
  const state = async (): Promise<UpgradeFixtureState> =>
    JSON.parse(await fs.readFile(path.join(root, "torrent-state.json"), "utf8"));
  const version = async (targetId: number) => {
    const id = repo.movies.target(targetId)!.active_version_id!;
    expect(id).toBeGreaterThan(0);
    const file = path.join(
      root, "objects", repo.movies.version(id)!.files[0]!.relativePath,
    );
    return { id, file, bytes: await fs.readFile(file) };
  };
  type ViewLink = { file: string; canonical: string; bytes: Buffer };
  const links = async (
    directory = path.join(root, "views", "plex", "movies"),
  ): Promise<ViewLink[]> => {
    const result: ViewLink[] = [];
    for (const entry of await fs.readdir(directory, { withFileTypes: true })) {
      const file = path.join(directory, entry.name);
      if (entry.isDirectory()) result.push(...await links(file));
      else if (entry.isSymbolicLink())
        result.push({
          file, canonical: await fs.realpath(file), bytes: await fs.readFile(file),
        });
    }
    return result;
  };
  const oldAvailable = async (
    request: MovieRequestView,
    old: Awaited<ReturnType<typeof version>>,
    upgrading: boolean,
  ) => {
    const current = await view(request.id);
    expect(current.available).toBe(true);
    expect(current.state).toBe("available");
    expect(current.upgrading).toBe(upgrading);
    expect(repo.movies.target(request.targetId)!.active_version_id).toBe(old.id);
    expect(await fs.readFile(old.file)).toEqual(old.bytes);
    const originalLink = (await links()).find((link) => link.canonical === old.file);
    expect(originalLink?.bytes).toEqual(old.bytes);
    return current;
  };
  const retained = async (targetId: number, keys: string[]) => {
    const persisted = await state();
    expect(persisted.stats.removals).toBe(0);
    for (const key of keys) {
      const download = repo.movies.downloads(targetId)
        .find((item) => item.offer_key === key)!;
      expect(download).toBeDefined();
      const client = persisted.downloads
        .find(([hash]) => hash === download.native_id)![1];
      expect(client.resumed).toBe(true);
      expect(persisted.quiesced).not.toContain(download.native_id);
      expect(JSON.parse(download.observation_json!)).toMatchObject({
        complete: true, state: "seeding",
      });
      expect(await fs.readFile(
        path.join(root, "downloads", client.location.relativePath, `${key}.mkv`),
        "utf8",
      )).toBe(`synthetic movie bytes ${key}`);
    }
  };
  const reconcile = async () => {
    // Queue the actual maintenance worker, not a direct publication helper call.
    const job = repo.createJob({ type: "movie_reconcile", maxAttempts: 1 });
    await waitFor("movie reconcile worker", async () => {
      const current = repo.getJob(job.id)!;
      if (current.status === "failed") throw new Error(current.error!);
      return current.status === "succeeded" ? current : undefined;
    });
  };
  const count = (table: "movie_versions" | "managed_content_files") =>
    (db.query(`SELECT COUNT(*) AS n FROM ${table}`).get() as { n: number }).n;
  return {
    root, db, repo, configure, start, crash, exchange, rpc, settled, paused, release,
    state, version, links, oldAvailable, retained, reconcile, count,
    close: async () => {
      try {
        await crash();
      } finally {
        db.close();
        await fs.rm(root, { recursive: true, force: true });
      }
    },
  };
}

const rollbackWorker = process.env.PODIBLE_ROLLBACK_WORKER;
if (rollbackWorker) test("restore the baseline pair and resume a pending upgrade with the baseline worker", async () => {
  const baseline = await import(path.join(rollbackWorker, "src/db.ts"));
  const s = await setup("reflow", 3, baseline.runMigrations);
  const schema = (db: Database) => db.query("SELECT max(id) AS id FROM schema_migrations").get();
  try {
    expect(schema(s.db)).toEqual({ id: 70 });
    await s.start(rollbackWorker);
    const request = await s.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
    await s.settled(request.id);
    const old = await s.version(request.targetId);
    const boundary = "movie:attempt:0:publish:0";
    await s.configure({ offers: ["better"], plexVerified: false, pauseAt: [boundary] });
    const upgrade = await s.rpc("requests.checkUpgrade", { requestId: request.id });
    await s.paused(boundary);
    await s.crash();
    const before = await s.state();
    const link = s.repo.getJobExecution(upgrade.job!.id)!;
    expect(s.repo.listJobCommands()).toEqual([]);
    s.db.close();

    // No worker is running. VACUUM INTO includes committed WAL frames.
    // Migrate in isolation, then replace both files, not just the app DB.
    const files = ["app.sqlite", "execution.sqlite"].map(name => path.join(s.root, name));
    for (const file of files) {
      using db = new Database(file, { create: false });
      db.query("VACUUM INTO ?").run(file + ".backup");
    }
    for (const file of files) {
      using db = new Database(file, { create: false });
      if (file === files[0]) {
        runMigrations(db);
        expect(schema(db)).toEqual({ id: 73 });
      }
      db.exec("CREATE TABLE after_snapshot (id INTEGER)");
      expect(db.query("PRAGMA wal_checkpoint(TRUNCATE)").get()).toMatchObject({ busy: 0 });
      expect(db.query("PRAGMA journal_mode=DELETE").get()).toEqual({ journal_mode: "delete" });
    }
    // SQLite can retain an empty WAL and a shared-memory file even when
    // checkpointed. Quarantine each old family, never mix it with a backup.
    const quarantine = path.join(s.root, "migrated");
    await fs.mkdir(quarantine);
    for (const file of files) {
      for (const suffix of ["", "-shm", "-wal", "-journal"]) {
        const name = file + suffix;
        if (await Bun.file(name).exists())
          await fs.rename(name, path.join(quarantine, path.basename(name)));
      }
    }
    for (const file of files) {
      for (const suffix of ["", "-shm", "-wal", "-journal"])
        expect(await Bun.file(file + suffix).exists()).toBe(false);
      await fs.rename(file + ".backup", file);
      using db = new Database(file, { create: false });
      expect(db.query("PRAGMA integrity_check").get()).toEqual({ integrity_check: "ok" });
      expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
      expect(db.query("SELECT name FROM sqlite_master WHERE name='after_snapshot'").get()).toBeNull();
      if (file === files[0]) expect(schema(db)).toEqual({ id: 70 });
    }
    await s.configure({ offers: [], pauseAt: [], plexVerified: true });
    await s.start(rollbackWorker);
    const result = await s.settled(request.id);
    expect(result.available).toBe(true);
    expect(result.job?.id).toBe(upgrade.job!.id);
    const after = await s.state();
    expect(after.addCalls).toEqual(before.addCalls);
    expect(after.stats.searches).toBe(before.stats.searches);
    expect(after.stats.probes).toBe(before.stats.probes);
    using restored = new Database(files[0]!, { readonly: true });
    const repo = new BooksRepo(restored);
    expect(repo.getJobExecution(upgrade.job!.id)?.run_id).toBe(link.run_id);
    expect(repo.movies.target(request.targetId)!.active_version_id).toBeGreaterThan(old.id);
    expect(after.verifications.at(-1)?.accepted).toBe(true);
    expect(await fs.readFile(old.file)).toEqual(old.bytes);
  } finally { await s.close(); }
}, 30_000);

if (!process.env.PODIBLE_PREVIOUS_WORKER) {
  for (const boundary of ["daemon-accepted", "plex-check"]) {
    test(`SQLite RPC upgrade survives SIGKILL at ${boundary} without replay`, async () => {
      const s = await setup("sqlite");
      try {
        const pid = await s.start();
        const request = await s.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
        await s.settled(request.id);
        const old = await s.version(request.targetId);
        await s.configure({ offers: ["better"], plexVerified: false, pauseAt: [boundary] });
        const upgrade = await s.rpc("requests.checkUpgrade", { requestId: request.id });
        expect((await s.paused(boundary)).pid).toBe(pid);
        await s.oldAvailable(request, old, true);
        const link = s.repo.getJobExecution(upgrade.job!.id)!;
        await s.crash();
        const before = await s.state();
        expect(before.addCalls).toHaveLength(2);
        await s.configure({ offers: [], pauseAt: [], plexVerified: true });
        expect(await s.start()).not.toBe(pid);
        expect((await s.settled(request.id)).available).toBe(true);
        expect(s.repo.getJobExecution(upgrade.job!.id)).toEqual(link);
        expect(s.repo.listJobCommands()).toEqual([]);
        expect(await Bun.file(path.join(s.root, "execution.sqlite")).exists()).toBe(false);
        const better = await s.version(request.targetId);
        expect(better.id).not.toBe(old.id);
        expect((await s.links()).map(link => link.canonical)).toEqual([better.file]);
        expect(s.count("movie_versions")).toBe(2);
        const after = await s.state();
        expect(after.stats.searches).toBe(before.stats.searches);
        expect(after.stats.probes).toBe(2);
        // If the daemon accepted but did not acknowledge, ensureAdded must
        // reconcile the same hash. Count real adds separately from lookups.
        expect(after.addCalls).toEqual(boundary === "daemon-accepted"
          ? [...before.addCalls, before.addCalls[1]!] : before.addCalls);
        expect(after.stats.snatches).toBe(2);
        expect(after.downloads).toHaveLength(2);
        await s.retained(request.targetId, ["original", "better"]);
      } finally { await s.close(); }
    }, 25_000);
  }
}

const engines: Engine[] = process.env.PODIBLE_PREVIOUS_WORKER ? ["reflow"] : ["reflow","pilot"];
test.each(engines)("%s RPC upgrade keeps the old movie through a stalled replacement, Plex rejection, and reconcile", async (engine) => {
  const s = await setup(engine);
  try {
    await s.start();
    const request = await s.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
    await s.settled(request.id);
    const old = await s.version(request.targetId);
    const downloading = "movie:attempt:0:poll:1";
    const publishing = "movie:attempt:1:publish:0";
    await s.configure({
      offers: ["original", "stalled", "better"],
      plexVerified: false,
      pauseAt: [downloading, publishing],
    });
    const acquisitions = s.repo.movies.acquisitions(request.targetId).length;
    for (const [token, code] of [["invalid", -32001], ["stranger", -32003]] as const)
      expect((await s.exchange(
        "requests.checkUpgrade", { requestId: request.id }, token,
      )).error?.code).toBe(code);
    expect(s.repo.movies.acquisitions(request.targetId)).toHaveLength(acquisitions);
    const upgrade = await s.rpc("requests.checkUpgrade", { requestId: request.id });
    await s.paused(downloading);
    const inProgress = await s.oldAvailable(request, old, true);
    expect(inProgress.stage).toBe("downloading");
    expect(inProgress.download).toMatchObject({ bytesDone: 0 });
    expect((await s.links()).map((link) => link.canonical)).toEqual([old.file]);
    expect((await s.rpc("requests.checkUpgrade", { requestId: request.id })).job?.id).toBe(upgrade.job!.id);
    expect((await s.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId })).job?.id).toBe(upgrade.job!.id);
    expect(s.repo.movies.acquisitions(request.targetId)).toHaveLength(acquisitions + 1);
    await s.release(downloading);
    await s.paused(publishing);
    const rejected = await s.oldAvailable(request, old, true);
    expect(rejected.stage).toBe("publishing");
    expect(rejected.events.some((event) => event.stage === "replacing")).toBe(true);
    const pending = s.repo.movies.publications()[0]!;
    expect(pending.version_id).not.toBe(old.id);
    const pendingFile = path.join(
      s.root, "objects",
      s.repo.movies.version(pending.version_id)!.files[0]!.relativePath,
    );
    expect((await s.links()).map((link) => link.canonical).sort())
      .toEqual([old.file, pendingFile].sort());
    expect((await s.state()).verifications.at(-1)?.accepted).toBe(false);
    await s.release(publishing);
    await s.settled(request.id, "failed");
    expect((await s.oldAvailable(request, old, false)).stage).toBe("blocked");
    expect(s.repo.movies.publications()).toHaveLength(1);
    expect(s.count("movie_versions")).toBe(2);
    const failed = await s.state();
    expect(failed.stats.snatches).toBe(3);
    expect(failed.addCalls).toHaveLength(3);
    expect(failed.stats.quiesces).toBe(1);
    await s.retained(request.targetId, ["original", "better"]);
    await s.reconcile();
    expect(s.repo.movies.publications()).toHaveLength(0);
    expect((await s.links()).map((link) => link.canonical)).toEqual([old.file]);
    await s.oldAvailable(request, old, false);
    await s.rpc("requests.withdraw", { requestId: request.id });
    await s.reconcile();
    await s.retained(request.targetId, ["original", "better"]);
    expect(await fs.readFile(old.file)).toEqual(old.bytes);
    expect(await fs.readFile(pendingFile, "utf8"))
      .toBe("synthetic movie bytes better");
    expect(s.count("managed_content_files")).toBe(2);
  } finally {
    await s.close();
  }
}, 40_000);

for (const boundary of ["daemon-accepted", "movie:attempt:0:snatch", "movie:attempt:0:publish:0"]) {
  test.each(engines)(`%s authenticated upgrade survives SIGKILL at ${boundary} and suppresses repeated/equal upgrades`, async (engine) => {
    const s = await setup(engine);
    try {
      const firstPid = await s.start(process.env.PODIBLE_PREVIOUS_WORKER);
      const request = await s.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
      await s.settled(request.id);
      const old = await s.version(request.targetId);
      await s.configure({ offers: ["original", "better"], plexVerified: false, pauseAt: [boundary] });
      const upgrade = await s.rpc("requests.checkUpgrade", { requestId: request.id });
      expect((await s.paused(boundary)).pid).toBe(firstPid);
      await s.oldAvailable(request, old, true);
      const acquisition = s.repo.movies.acquisitions(request.targetId)[0]!;
      const execution = s.repo.getJobExecution(upgrade.job!.id)!;
      const generation = s.repo.jobExecutionGeneration(upgrade.job!.id);
      expect(acquisition.reason).toBe("upgrade");
      expect(acquisition.finished_at).toBeNull();
      expect((await s.state()).stats.snatches).toBe(2);
      const pendingId = s.repo.movies.publications()[0]?.version_id;
      if (boundary.endsWith("publish:0")) {
        expect(pendingId).toBeGreaterThan(old.id);
        expect((await s.links())).toHaveLength(2);
        expect((await s.state()).verifications.at(-1)?.accepted).toBe(false);
      }
      await s.crash();
      expect(s.repo.movies.target(request.targetId)!.active_version_id).toBe(old.id);
      expect(await fs.readFile(old.file)).toEqual(old.bytes);
      // Remain unable to publish after restart, to inspect the recovered worker.
      const resumedBoundary = "movie:attempt:0:publish:1";
      await s.configure({ pauseAt: [resumedBoundary] });
      expect(await s.start()).not.toBe(firstPid);
      await s.paused(resumedBoundary);
      await s.oldAvailable(request, old, true);
      expect(s.repo.getJobExecution(upgrade.job!.id)!.run_id).toBe(execution.run_id);
      expect(s.repo.jobExecutionGeneration(upgrade.job!.id)).toBe(generation);
      expect(s.repo.movies.acquisitions(request.targetId)[0]!.id).toBe(acquisition.id);
      const calls = (await s.state()).addCalls;
      expect(calls).toHaveLength(boundary === "daemon-accepted" ? 3 : 2);
      expect(new Set(calls).size).toBe(2);
      expect(s.count("movie_versions")).toBe(2);
      expect(s.count("managed_content_files")).toBe(2);
      await s.configure({ plexVerified: true });
      await s.release(resumedBoundary);
      const available = await s.settled(request.id);
      expect(available.available).toBe(true);
      expect(available.upgrading).toBe(false);
      expect(available.stage).toBe("available");
      const better = await s.version(request.targetId);
      expect(better.id).not.toBe(old.id);
      if (pendingId) expect(better.id).toBe(pendingId);
      expect(better.bytes.toString()).toBe("synthetic movie bytes better");
      expect(await fs.readFile(old.file)).toEqual(old.bytes);
      expect(s.repo.movies.publications()).toHaveLength(0);
      expect((await s.links()).map((link) => link.canonical)).toEqual([better.file]);
      expect((await s.state()).verifications.at(-1)?.accepted).toBe(true);
      const before = await s.state();
      const revision = s.repo.movies.target(request.targetId)!.revision;
      for (const offers of [["original", "better"], ["original", "better", "equal"]]) {
        await s.configure({ offers, pauseAt: [] });
        const noOp = await s.rpc("requests.checkUpgrade", { requestId: request.id });
        expect(noOp.job!.id).not.toBe(upgrade.job!.id);
        const retained = await s.settled(request.id);
        expect(retained.available).toBe(true);
        expect(retained.stage).toBe("retained");
        expect(retained.decisionNote).toBe("No eligible improvement");
        if (offers.includes("equal")) {
          expect((await s.state()).equalProposals).toBe(1);
          expect(retained.events.some((event) =>
            event.message === "Release does not improve the current version",
          )).toBe(true);
        }
        expect(s.repo.movies.target(request.targetId)).toMatchObject({ active_version_id: better.id, revision });
      }
      await s.reconcile();
      const after = await s.state();
      expect(after.stats.searches).toBe(before.stats.searches + 3);
      expect(after.stats.snatches).toBe(2);
      expect(after.addCalls).toEqual(before.addCalls);
      expect(after.stats.probes).toBe(before.stats.probes);
      expect(after.verifications).toEqual(before.verifications);
      expect(s.count("movie_versions")).toBe(2);
      expect(s.count("managed_content_files")).toBe(2);
      expect(s.repo.movies.acquisitions(request.targetId)).toHaveLength(4);
      const eventIds = s.repo.movies.events(request.targetId).filter((event) => event.stage === "available");
      expect(eventIds).toHaveLength(2);
      await s.retained(request.targetId, ["original", "better"]);
      expect((await s.links()).map((link) => link.canonical)).toEqual([better.file]);
      expect(await fs.readFile(old.file)).toEqual(old.bytes);
    } finally {
      await s.close();
    }
  }, 40_000);
}

for (const boundary of ["version-committed", "promoted-before-cleanup"]) {
  test(`pilot finishes a partially published upgrade after SIGKILL at ${boundary}`, async () => {
    const s = await setup("pilot");
    try {
      await s.start();
      const request = await s.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
      await s.settled(request.id);
      const old = await s.version(request.targetId);
      await s.configure({ offers: ["better"], pauseAt: [boundary] });
      await s.rpc("requests.checkUpgrade", { requestId: request.id });
      await s.paused(boundary);
      await s.crash();
      const before = await s.state();
      const promoted = boundary === "promoted-before-cleanup";
      expect((await s.version(request.targetId)).id !== old.id).toBe(promoted);
      expect(s.count("movie_versions")).toBe(2);
      expect(s.db.query("SELECT stage FROM pilot_runs ORDER BY job DESC LIMIT 1").get()).toEqual({
        stage: "publish",
      });
      await s.configure({ pauseAt: [] });
      await s.start();
      await s.settled(request.id);
      const better = await s.version(request.targetId);
      expect(better.id).not.toBe(old.id);
      expect((await s.links()).map((link) => link.canonical)).toEqual([better.file]);
      expect(s.repo.movies.publications()).toHaveLength(0);
      expect(s.count("movie_versions")).toBe(2);
      const after = await s.state();
      expect(after.stats.searches).toBe(before.stats.searches);
      expect(after.stats.probes).toBe(before.stats.probes);
      expect(after.addCalls).toEqual(before.addCalls);
      if (promoted) expect(after.verifications).toEqual(before.verifications);
      await s.retained(request.targetId, ["original", "better"]);
    } finally {
      await s.close();
    }
  }, 20_000);
}

// Opt-in, paired, fresh databases. Count serialized continuation payloads, not
// SQLite page allocation (which includes indexes, WAL and unrelated app data).
const samples = Number(process.env.PODIBLE_MOVIE_SAMPLES ?? 0);
if (samples > 0 && !process.env.PODIBLE_PREVIOUS_WORKER) {
  test(
    "paired movie benchmark",
    async () => {
      const checks = Number(process.env.PODIBLE_MOVIE_CHECKS ?? 1);
      expect(Number.isInteger(checks) && checks >= 1 && checks < 120).toBe(true);
      for (let i = 0; i < samples; i++) {
        for (const engine of i % 2 ? [...engines].reverse() : engines) {
          const s = await setup(engine, 120);
          try {
            await s.start();
            const start = performance.now();
            const request = await s.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
            await s.settled(request.id);
            const initial = performance.now() - start;
            const boundary = `movie:attempt:0:publish:${checks - 1}`;
            await s.configure({ offers: ["better"], plexVerified: false, pauseAt: [boundary] });
            const upgrade = await s.rpc("requests.checkUpgrade", { requestId: request.id });
            await s.paused(boundary);
            await s.crash();
            const id = s.repo.getJobExecution(upgrade.job!.id)!.run_id;
            const payload = () => {
              type Size = { rows: number; bytes: number };
              if (engine === "pilot")
                return s.db
                  .query<
                    Size,
                    [string]
                  >("SELECT count(*) AS rows, sum(length(CAST(state AS BLOB))) AS bytes FROM pilot_runs WHERE id=?")
                  .get(id)!;
              using execution = new Database(path.join(s.root, "execution.sqlite"), { readonly: true });
              return execution
                .query<
                  Size,
                  [string]
                >("SELECT count(*) AS rows, sum(length(CAST(output AS BLOB))) AS bytes FROM workflow_steps WHERE run_id=?")
                .get(id)!;
            };
            const waiting = payload();
            expect(waiting.bytes).toBeGreaterThan(0);
            await s.configure({ plexVerified: true, pauseAt: [] });
            const restart = performance.now();
            await s.start();
            await s.settled(request.id);
            const recovery = performance.now() - restart;
            const state = await s.state();
            expect(state.stats).toMatchObject({ searches: 2, probes: 2, snatches: 2 });
            expect(state.verifications.map((v) => v.accepted)).toEqual([true, ...Array(checks).fill(false), true]);
            expect(state.searchToVerifyMs).toHaveLength(2);
            expect((await s.version(request.targetId)).bytes.toString()).toBe("synthetic movie bytes better");
            console.log(
              JSON.stringify({
                engine,
                checks,
                initial,
                recovery,
                searchToVerify: state.searchToVerifyMs[1],
                waiting,
                finished: payload(),
              }),
            );
          } finally {
            await s.close();
          }
        }
      }
    },
    samples * 40000,
  );
}
