import { observedTransfer } from "../../src/db/lifecycle/playback-record";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { hashSessionToken } from "../../src/auth";
import { defaultSettings } from "@podible/application/settings";
import { initializeApplication } from "../../src/db";
import { application, bridge } from "../fixtures/application";
import {
  movieRequestViewSchema,
  type MovieRequestView,
} from "../../src/movies/contracts";
import { testStores, type TestStores } from "../fixtures/stores";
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

const rollback = process.env.PODIBLE_ROLLBACK_WORKER;
const previous = rollback ?? process.env.PODIBLE_PREVIOUS_WORKER;
type Mode = "fresh" | "converted" | "convert at crash" | "restore at crash";

async function setup(mode: Mode) {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-upgrade-acceptance-")),
  );
  const database = path.join(root, "app.sqlite");
  // The pinned process is the only application allowed on the historical schema.
  if (previous) {
    await Bun.$`bun -e ${"import { openDatabase } from './src/db'; openDatabase(process.env.FIXTURE).close()"}`
      .cwd(previous).env({...process.env,FIXTURE:database});
  }
  let db = mode === "fresh" || mode === "converted" ? application(database, mode) : new Database(database);
  const sourceRevision = Number(process.env.PODIBLE_UPGRADE_FROM ?? 38);
  db.exec("PRAGMA foreign_keys=ON");
  const settings = defaultSettings();
  Object.assign(settings.movies, { managedRoot: root, plexViewPath: upgradeServerViewRoot });
  db.run("INSERT INTO settings(id,value_json) VALUES(1,?)", [JSON.stringify(settings)]);
  const now = new Date().toISOString();
  for (const token of ["owner", "stranger"]) {
    db.run(`INSERT INTO users(provider,provider_user_id,username,created_at,updated_at)
      VALUES('local',?,?,?,?)`, [token, token, now, now]);
    db.run(`INSERT INTO sessions(user_id,kind,token_hash,created_at,last_seen_at)
      VALUES(last_insert_rowid(),'browser',?,?,?)`, [hashSessionToken(token), now, now]);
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
      path.resolve(previous ?? path.resolve(import.meta.dir, "../.."), "test/fixtures/movie-upgrade-process.ts"), root, "sqlite", "3",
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
      // The test kills the listener between requests; its port can be reused.
      keepalive: false,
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
  const settled = (requestId: number, status = "succeeded") => {
    const child = worker?.child;
    let resetRetries = 2;
    return waitFor(`request job ${status}`, async () => {
      if (!child || child !== worker?.child || child.exitCode !== null || child.signalCode !== null)
        throw new Error("Movie worker exited before request settled");
      const current = await view(requestId).catch((error: unknown) => {
        // Only poll requests.get again, within this wait and on the same live worker.
        if (!(error instanceof TypeError) || !("code" in error) || error.code !== "ECONNRESET" ||
            child.exitCode !== null || child.signalCode !== null || !resetRetries) throw error;
        resetRetries--;
        return undefined;
      });
      if (!current) return undefined;
      if (current.acquisition?.status === "failed" && status !== "failed")
        throw new Error(JSON.stringify(current));
      return current.acquisition?.status === status ? current : undefined;
    });
  };
  const paused = (name: string) =>
    waitFor(`upgrade checkpoint ${name}`, async () => {
      if (!worker || worker.child.exitCode !== null)
        throw new Error("Movie worker exited before checkpoint");
      return await fs.readFile(checkpointFile(root, name), "utf8")
        .then((text) => JSON.parse(text) as { pid: number })
        .catch((error: NodeJS.ErrnoException) => {
          if (error.code === "ENOENT") return undefined;
          throw error;
        });
    });
  const state = async (): Promise<UpgradeFixtureState> =>
    JSON.parse(await fs.readFile(path.join(root, "torrent-state.json"), "utf8"));
  const execution = (id: number) => testStores(db).operations.get("acquisition:movie:" + id)!.id;
  type ViewLink = { file: string; canonical: string; bytes: Buffer<ArrayBuffer> };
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
    old: ViewLink,
  ) => {
    const current = await view(request.id);
    expect(current.available).toBe(true);
    expect(current.state).toBe("available");
    expect(current.upgrading).toBe(true);
    expect(await fs.readFile(old.canonical)).toEqual(old.bytes);
    expect((await links()).find(link => link.file === old.file)).toEqual(old);
  };
  const retained = async (repo: TestStores, targetId: number, keys: string[]) => {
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
      if (download.observation_json) {
        expect(JSON.parse(download.observation_json)).toMatchObject({complete:true,state:"seeding"});
      } else {
        const owned = db.query<{owner:string;transfer:string},[number]>(`
          SELECT p.acquisition_id owner,t.id transfer FROM lifecycle_source_pairs p JOIN lifecycle_transfers t ON t.id=p.transfer_id
          WHERE t.registration_id=?`).all(download.id);
        expect(owned).toHaveLength(1);
        const seen=observedTransfer(db,owned[0]!.owner,owned[0]!.transfer);
        expect(seen).toMatchObject({identity:download.native_id,state:"seeding"});
        expect(seen!.members.length).toBeGreaterThan(0);
        expect(seen!.members.every(member=>member.complete)).toBe(true);
      }
      const directory = path.join(root, "downloads", client.location.relativePath);
      const files = await fs.readdir(directory);
      expect(files).toHaveLength(1);
      expect(await fs.readFile(path.join(directory, files[0]!), "utf8")).toBe(`synthetic movie bytes ${key}`);
    }
  };
  function convert() {
    if (worker) throw new Error("Stop the previous worker before offline conversion");
    expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[sourceRevision]]);
    if (sourceRevision === 38) {
      db.close();
      bridge(database);
      db = new Database(database);
    }
    initializeApplication(db);
  }
  async function restoreAfter(exercise: () => Promise<number>) {
    if (worker) throw new Error("Stop the worker before taking the backup");
    const backup = path.join(root, "before-upgrade.sqlite");
    db.query("VACUUM INTO ?").run(backup);
    const id = await exercise();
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
    db = new Database(database);
    db.exec("PRAGMA foreign_keys=ON");
    expect(db.query("SELECT revision FROM lifecycle_installation").values()).toEqual([[sourceRevision]]);
    expect(db.query("PRAGMA integrity_check").values()).toEqual([["ok"]]);
    expect(db.query("PRAGMA foreign_key_check").all()).toEqual([]);
    return id;
  }
  return {
    root, get db() { return db; }, restoreAfter, convert, execution,
    configure, start, crash, rpc, settled, paused, state, links, oldAvailable, retained,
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

const modes: Mode[] = rollback ? ["restore at crash"] : previous ? ["convert at crash"] : ["fresh", "converted"];
for (const mode of modes) {
  for (const boundary of ["daemon-accepted", "plex-check"]) {
    test(`SQLite RPC upgrade survives SIGKILL at ${boundary} without replay (${mode})`, async () => {
      const s = await setup(mode);
      try {
        const pid = await s.start(previous);
        const request = await s.rpc("movies.request", { tmdbId: fixtureMovie.tmdbId });
        expect((await s.settled(request.id)).available).toBe(true);
        const links = await s.links();
        expect(links).toHaveLength(1);
        const old = links[0]!;
        await s.configure({ offers: ["better"], plexVerified: false, pauseAt: [boundary] });
        const upgrade = await s.rpc("requests.checkUpgrade", { requestId: request.id });
        expect((await s.paused(boundary)).pid).toBe(pid);
        await s.oldAvailable(request, old);
        const run = s.execution(upgrade.acquisition!.id);
        await s.crash();
        const before = await s.state();
        const savedOperation = s.db.query("SELECT * FROM operations WHERE id=?").get(run);
        expect(savedOperation).toBeDefined();
        expect(before.addCalls).toHaveLength(2);

        async function checkCandidate() {
          if (previous) s.convert();
          expect(s.db.query("SELECT reason,status FROM lifecycle_acquisitions ORDER BY reason").values())
            .toEqual([["initial","finished"],["upgrade","open"]]);
          const repo = testStores(s.db);
          const id = repo.movies.target(request.targetId)!.active_version_id!;
          expect(path.join(s.root, "objects", repo.movies.version(id)!.files[0]!.relativePath)).toBe(old.canonical);
          expect(s.execution(upgrade.acquisition!.id)).toBe(run);
          if (rollback && boundary === "plex-check") {
            // Advance verification on the candidate before restoring the original cursor.
            const marker = checkpointFile(s.root, boundary);
            await fs.rename(marker, marker + ".before");
            const upgraded = await s.start();
            expect((await s.paused(boundary)).pid).toBe(upgraded);
            expect(repo.operations.get(run)).toMatchObject({kind:"acquisition",stage:"run",status:"running"});
            await s.oldAvailable(request, old);
            await s.crash();
            const interrupted = await s.state();
            expect(interrupted.addCalls).toEqual(before.addCalls);
            expect(interrupted.stats.searches).toBe(before.stats.searches);
            expect(interrupted.stats.probes).toBe(before.stats.probes);
          }
          return id;
        }

        const oldId = rollback ? await s.restoreAfter(checkCandidate) : await checkCandidate();
        if (rollback) {
          expect(s.db.query("SELECT * FROM operations WHERE id=?").get(run)).toEqual(savedOperation);
        }
        await s.configure({ offers: [], pauseAt: [], plexVerified: true });
        expect(await s.start(rollback)).not.toBe(pid);
        expect((await s.settled(request.id)).available).toBe(true);
        await s.crash();
        // Inspect the restored worker's output only after a second offline conversion.
        if (rollback) s.convert();
        const repo = testStores(s.db);
        expect(repo.operations.get("acquisition:movie:"+upgrade.acquisition!.id)?.id).toBe(run);
        expect(repo.jobs.listExecutionJobs().every(job => repo.jobs.getJobExecution(job.id) !== null)).toBe(true);
        expect(await Bun.file(path.join(s.root, "execution.sqlite")).exists()).toBe(false);
        const better = repo.movies.target(request.targetId)!.active_version_id!;
        expect(better).not.toBe(oldId);
        const file = path.join(s.root, "objects", repo.movies.version(better)!.files[0]!.relativePath);
        expect((await s.links()).map(link => link.canonical)).toEqual([file]);
        expect(s.db.query("SELECT count(*) FROM movie_version_keys").values()).toEqual([[2]]);
        expect(s.db.query("SELECT reason,status FROM lifecycle_acquisitions ORDER BY reason").values())
          .toEqual([["initial","finished"],["upgrade","finished"]]);
        expect(s.db.query("PRAGMA foreign_key_check").all()).toEqual([]);
        const after = await s.state();
        expect(after.stats.searches).toBe(before.stats.searches);
        expect(after.stats.probes).toBe(2);
        expect(after.addCalls).toEqual(before.addCalls);
        expect(after.stats.snatches).toBe(2);
        expect(after.downloads).toHaveLength(2);
        await s.retained(repo, request.targetId, ["original", "better"]);
      } finally { await s.close(); }
    }, 25_000);
  }
}
