import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { openDatabase, runMigrations } from "../../src/db";
import { inspectMetainfo } from "../../src/media/metainfo";
import { withdrawMediaRequest } from "../../src/media/request-lifecycle";
import { TorrentNotFoundError, type DownloadLocation, type TorrentClient } from "../../src/media/torrent-client";
import { queueMovieAcquisition } from "../../src/movies/service";
import { BooksRepo } from "../../src/repo";
import { LostLease } from "../../src/runtime/lease";
import { machineHandlers } from "../../src/worker/operation-dispatcher";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { createPackJob, packServices } from "../fixtures/parallel-pilot/pack";

type Media = "movies" | "tv";
const scenarios = ["lost reply", "withdraw during add", "wrong location", "absent", "retries exhausted"] as const;
type Scenario = typeof scenarios[number];

function enqueue(repo: BooksRepo, media: Media) {
  if (media === "tv") {
    const job = createPackJob(repo);
    const acquisition = repo.tv.acquisition(JSON.parse(job.payload_json!).acquisitionId)!;
    return { acquisition, requestId: acquisition.request_id! };
  }
  const owner = repo.identity.upsertUser({ provider: "local", providerUserId: "owner", username: "owner", isAdmin: false });
  const { targetId, requestId } = repo.movies.request(owner.id, fixtureMovie, repo.getSettings().movies.qualityPolicy);
  const { acquisition } = queueMovieAcquisition(repo, targetId, "initial");
  return { acquisition, requestId };
}

test("an archived failure has no writer and cannot prevent withdrawal", () => {
  using db = new Database(":memory:");
  runMigrations(db);
  db.exec(`CREATE TABLE terminal_history(job_id INTEGER PRIMARY KEY,run_id TEXT,generation INTEGER,
    type TEXT,status TEXT,updated_at TEXT,error TEXT,attempt_count INTEGER,failure_json TEXT)`);
  const repo = new BooksRepo(db);
  repo.ensureSettings();
  const { acquisition, requestId } = enqueue(repo,"movies");
  const id = acquisition.job_id!;
  db.run("DELETE FROM operations WHERE id=?",[repo.getJobExecution(id)!.run_id]);
  db.run("UPDATE job_executions SET run_id='old' WHERE job_id=?",[id]);
  db.run(`INSERT INTO terminal_history SELECT id,'old',execution_generation,type,'failed',created_at,NULL,1,NULL
    FROM jobs WHERE id=?`,[id]);
  expect(repo.getJobStatus(id)).toBe("failed");
  withdrawMediaRequest(repo,"movies",requestId);
  expect(repo.movies.requestById(requestId)?.withdrawn_at).toEqual(expect.any(String));
  expect(repo.getJobStatus(id)).toBe("failed");
});

async function exercise(root: string, media: Media, storage: "shared" | "legacy", scenario: Scenario) {
  const file = path.join(root, "app.sqlite");
  if (storage === "legacy") {
    using legacy = new Database(file);
    runMigrations(legacy);
  }
  let db = openDatabase(file);
  try {
    let repo = new BooksRepo(db);
    const settings = repo.ensureSettings();
    settings[media].managedRoot = root;
    settings[media].plexViewPath = "/view";
    repo.updateSettings(settings);
    const { acquisition, requestId } = enqueue(repo, media);
    const jobId = acquisition.job_id!;
    // The pilot pack normally exhausts its retries on the first lost reply.
    db.query("UPDATE jobs SET max_attempts=? WHERE id=?").run(scenario === "retries exhausted" ? 1 : 3,jobId);
    const runId = repo.getJobExecution(jobId)!.run_id!;
    const operation = () => repo.operations.get(runId)!;
    const withdraw = () => withdrawMediaRequest(repo, media, requestId);
    const linked = () => media === "movies" ? repo.movies.downloads(acquisition.target_id, acquisition.id)
      : repo.tv.acquisitionDownloads(acquisition.id);

    const movie = createFixtureMovieServices(root);
    movie.addOffer("film", 1280);
    let packAdds = 0;
    const tv = packServices({ root, fault: "adding", async checkpoint() {},
      trace(event) { if (event === "add") packAdds++; } });
    const daemon = media === "movies" ? movie.services.client : tv.client;
    const clientId = "transmission:" + crypto.randomUUID();
    let infoHash!: string, location!: DownloadLocation, token!: string;
    let manifest!: ReturnType<typeof inspectMetainfo>["files"];
    const tokens = () => repo.registrations.state({ clientId, infoHash }).users.map(user => user.token);
    let attempts = 0, resumes = 0, inspections = 0;
    const client: TorrentClient = {
      ...daemon, id: clientId,
      async ensureAdded(input) {
        attempts++;
        ({infoHash, files: manifest} = inspectMetainfo(input.metainfo));
        location = { ...input.location };
        expect(tokens()).toHaveLength(1);
        token = tokens()[0]!;
        if (scenario !== "absent") {
          const ref = await daemon.ensureAdded(input);
          if (scenario === "withdraw during add") {
            withdraw();
            return { ...ref, clientId };
          }
        }
        throw new Error("Lost add reply");
      },
      async inspect(ref,files) {
        expect(files).toEqual(manifest);
        expect(ref).toEqual({ clientId, nativeId: infoHash });
        expect(tokens()).toEqual([token]);
        inspections++;
        if (scenario === "absent") {
          const missing = new TorrentNotFoundError();
          if (inspections === 1) throw new Error(missing.message);
          throw missing;
        }
        const snapshot = await daemon.inspect(ref);
        if (scenario === "wrong location" && inspections === 1)
          return { ...snapshot, location: { ...location, relativePath: "elsewhere" } };
        return snapshot;
      },
      async resume() { resumes++; },
    };
    async function advance() {
      const claim = repo.operations.claim(operation().kind, { id: runId, leaseMs: 30_000, concurrency: 1 });
      expect(claim).not.toBeNull();
      const ctx = { repo, getSettings: () => repo.getSettings() };
      if (media === "movies") await machineHandlers({...ctx,movieServices:{...movie.services,client}}).movie_acquire(claim!);
      else await machineHandlers({...ctx,tvServices:{...tv,client}}).tv_acquire(claim!);
    }
    function pending() {
      expect(repo.getJobExecution(jobId)?.run_id).toBe(runId);
      expect(repo[media].requestById(requestId)?.withdrawn_at).toEqual(expect.any(String));
      expect(repo[media].acquisition(acquisition.id)?.finished_at).toEqual(expect.any(String));
      if (storage === "shared")
        expect(db.query("SELECT status FROM lifecycle_acquisitions").values()).toEqual([["cancelled"]]);
      expect(tokens()).toEqual([token]);
      expect(repo[media].torrent(clientId, infoHash)).toBeNull();
      expect(linked()).toEqual([]);
      expect(operation()).toMatchObject({ stage: "settle-add", status: "ready", lease: null });
    }

    if (scenario === "withdraw during add") {
      // The withdrawn lease cannot publish the late, successful reply.
      await expect(advance()).rejects.toBeInstanceOf(LostLease);
    } else {
      await expect(advance()).rejects.toThrow("Lost add reply");
      expect(tokens()).toEqual([token]);
      if (scenario === "retries exhausted") expect(repo.getJobStatus(jobId)).toBe("failed");
      withdraw();
    }
    pending();
    db.close();
    db = openDatabase(file);
    repo = new BooksRepo(db);
    pending();

    const retry = scenario === "absent" || scenario === "wrong location";
    if (retry) {
      await expect(advance()).rejects.toThrow();
      expect(inspections).toBe(1);
      pending();
      // Skip only the retry backoff; withdrawal itself must be immediately claimable.
      db.query("UPDATE operations SET due_ms=0 WHERE id=?").run(runId);
    }
    await advance();
    expect(operation().status).toBe("cancelled");
    expect(repo.getJobStatus(jobId)).toBe("cancelled");
    expect(inspections).toBe(retry ? 2 : 1);
    expect(attempts).toBe(1);
    expect(movie.stats.snatches + packAdds).toBe(scenario === "absent" ? 0 : 1);
    expect(resumes).toBe(0);
    expect(tokens()).toEqual([]);
    if (scenario === "absent") {
      expect(repo[media].torrent(clientId, infoHash)).toBeNull();
      expect(linked()).toEqual([]);
    } else {
      const rows = linked();
      expect(rows).toHaveLength(1);
      expect(rows[0]).toMatchObject({
        client_id: clientId, native_id: infoHash,
        offer_key: media === "movies" ? "film" : "season",
        ownership_tag: media === "movies" ? "Podible Movies" : "Podible TV",
      });
      expect(JSON.parse(rows[0]!.location_json)).toEqual(location);
    }
  } finally {
    db.close();
  }
}

for (const media of ["movies", "tv"] as const) {
  for (const storage of ["shared", "legacy"] as const) {
    test.each([...scenarios])(`${media} withdrawal settles the original add after restart: %s (${storage})`, async scenario => {
      const root = await realpath(await mkdtemp(path.join(os.tmpdir(), "withdrawn-registration-")));
      try {
        await exercise(root, media, storage, scenario);
      } finally {
        await rm(root, { recursive: true, force: true });
      }
    });
  }
}
