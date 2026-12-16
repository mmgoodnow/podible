import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { hashSessionToken } from "../../src/auth";
import { finalizeJobJournalMigration } from "../../src/db";
import { runMigrations } from "../../src/db/offline-migrations";
import { convertApplication } from "../../src/db/lifecycle/application";
import { videoVersionKeys } from "../../src/db/lifecycle/video-versions";
import {
  movieRequestViewSchema,
  type MovieRequestView,
} from "../../src/movies/contracts";
import { BooksRepo } from "../../src/repo";
import { fixtureMovie } from "../fixtures/movie-services";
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

type Engine = "sqlite";
async function setup(engine: Engine, plexAttempts = 3, initialize: typeof runMigrations = runMigrations) {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-upgrade-acceptance-")),
  );
  const database = path.join(root, "app.sqlite");
  function open() {
    const connection = new Database(database);
    connection.exec("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000");
    return connection;
  }
  let db = open();
  initialize(db);
  if (engine === "sqlite") finalizeJobJournalMigration(db);
  let repo = new BooksRepo(db);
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
  const versionCount = () =>
    db.query<{ n:number },[]>(`SELECT COUNT(*) AS n FROM ${videoVersionKeys(db,"movie")}`).get()!.n;
  async function restoreAfter(exercise: () => Promise<void>) {
    if (worker) throw new Error("Stop the worker before restoring the backup");
    const backup = path.join(root, "before-upgrade.sqlite");
    db.query("VACUUM INTO ?").run(backup);
    await exercise();
    if (worker) throw new Error("Stop the upgraded worker before restoring the backup");
    expect(db.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    // A restored snapshot must never inherit the converted database's WAL.
    db.close();
    const quarantine = path.join(root,"converted.sqlite");
    await fs.rename(database,quarantine);
    for (const suffix of ["-wal","-shm","-journal"]) {
      if (await Bun.file(database + suffix).exists()) await fs.rename(database + suffix,quarantine + suffix);
      expect(await Bun.file(database + suffix).exists()).toBe(false);
    }
    await fs.rename(backup,database);
    db = open();
    expect(db.query("SELECT 1 FROM sqlite_schema WHERE name='lifecycle_installation'").get()).toBeNull();
    expect(db.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    repo = new BooksRepo(db);
  }
  return {
    root, get db() { return db; }, get repo() { return repo; }, restoreAfter,
    configure, start, crash, exchange, rpc, settled, paused, release,
    state, version, links, oldAvailable, retained, reconcile, versionCount,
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

// The pinned rollback worker understands only the original schema.
const modes = process.env.PODIBLE_ROLLBACK_WORKER ? ["original", "restore at crash"]
  : process.env.PODIBLE_PREVIOUS_WORKER ? ["original", "convert at crash"]
  : ["original", "convert at crash", "converted", "restore at crash"];
for (const mode of modes) {
  for (const boundary of ["daemon-accepted", "plex-check"]) {
    test(`SQLite RPC upgrade survives SIGKILL at ${boundary} without replay (${mode})`, async () => {
      const s = await setup("sqlite");
      try {
        if (mode === "converted") convertApplication(s.db);
        // The previous worker cannot read a new verification cursor. Even
        // without conversion it must restart on its own pre-upgrade backup.
        const rollback = boundary === "plex-check" && process.env.PODIBLE_ROLLBACK_WORKER;
        const pid = await s.start(rollback || process.env.PODIBLE_PREVIOUS_WORKER);
        const request = await s.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
        await s.settled(request.id);
        const old = await s.version(request.targetId);
        await s.configure({ offers: ["better"], plexVerified: false, pauseAt: [boundary] });
        const upgrade = await s.rpc("requests.checkUpgrade", { requestId: request.id });
        expect((await s.paused(boundary)).pid).toBe(pid);
        await s.oldAvailable(request, old, true);
        const link = s.repo.getJobExecution(upgrade.job!.id)!;
        await s.crash();
        if (mode === "restore at crash" || rollback) await s.restoreAfter(async () => {
          if (mode === "restore at crash") {
            convertApplication(s.db);
            expect(s.db.query("SELECT reason,status FROM lifecycle_acquisitions ORDER BY reason").values())
              .toEqual([["initial","finished"],["upgrade","open"]]);
          }
          if (rollback) {
            const marker = checkpointFile(s.root,boundary);
            await fs.rename(marker, marker + ".before");
            const before = await s.state();
            const upgraded = await s.start();
            expect((await s.paused(boundary)).pid).toBe(upgraded);
            expect(s.repo.operations.get(link.run_id!)).toMatchObject({stage:"verify-publication",status:"running"});
            await s.oldAvailable(request, old, true);
            await s.crash();
            const interrupted = await s.state();
            expect(interrupted.addCalls).toEqual(before.addCalls);
            expect(interrupted.stats.searches).toBe(before.stats.searches);
            expect(interrupted.stats.probes).toBe(before.stats.probes);
          }
        });
        if (rollback) expect(s.repo.operations.get(link.run_id!)!.stage).not.toBe("verify-publication");
        if (mode === "convert at crash") convertApplication(s.db);
        const converted = mode === "convert at crash" || mode === "converted";
        if (converted) {
          expect(s.db.query("SELECT reason,status FROM lifecycle_acquisitions ORDER BY reason").values())
            .toEqual([["initial","finished"],["upgrade","open"]]);
        }
        const before = await s.state();
        expect(before.addCalls).toHaveLength(2);
        await s.configure({ offers: [], pauseAt: [], plexVerified: true });
        expect(await s.start(process.env.PODIBLE_ROLLBACK_WORKER)).not.toBe(pid);
        expect((await s.settled(request.id)).available).toBe(true);
        expect(s.repo.getJobExecution(upgrade.job!.id)).toEqual(link);
        expect(s.repo.listExecutionJobs().every(job => s.repo.getJobExecution(job.id) !== null)).toBe(true);
        expect(await Bun.file(path.join(s.root, "execution.sqlite")).exists()).toBe(false);
        const better = await s.version(request.targetId);
        expect(better.id).not.toBe(old.id);
        expect((await s.links()).map(link => link.canonical)).toEqual([better.file]);
        expect(s.versionCount()).toBe(2);
        if (converted) {
          expect(s.db.query("SELECT reason,status FROM lifecycle_acquisitions ORDER BY reason").values())
            .toEqual([["initial","finished"],["upgrade","finished"]]);
          expect(s.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
        }
        const after = await s.state();
        expect(after.stats.searches).toBe(before.stats.searches);
        expect(after.stats.probes).toBe(2);
        // Only the pinned rollback binary sends another add to reconcile.
        // Current workers inspect the transfer and must never repeat it.
        expect(after.addCalls).toEqual(boundary === "daemon-accepted" && process.env.PODIBLE_ROLLBACK_WORKER
          ? [...before.addCalls, before.addCalls[1]!] : before.addCalls);
        expect(after.stats.snatches).toBe(2);
        expect(after.downloads).toHaveLength(2);
        await s.retained(request.targetId, ["original", "better"]);
      } finally { await s.close(); }
    }, 25_000);
  }
}
