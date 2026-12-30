import { operationRow } from "../fixtures/operation-row";
import { videoProviders } from "../fixtures/video-providers";
import { expect, test } from "bun:test";
import { Database } from "bun:sqlite";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { initializeApplication } from "../../src/db";
import { testStores } from "../fixtures/stores";
import { setJob } from "../fixtures/jobs";
import { seerrInstance } from "../../src/media/seerr";
import { defaultVideoQualityPolicy } from "@podible/video/quality";
import { testWorker, tickJob, type WorkerHost } from "../fixtures/native-worker";
import { createPodibleFetchHandler } from "../../src/http";
import { hashSessionToken } from "../../src/auth";
import { createFixtureMovieServices } from "../fixtures/movie-services";
import { createFixtureSeerrSource, seerrRequest } from "../fixtures/seerr";

async function setup() {
  const root = await fs.realpath(
    await fs.mkdtemp(path.join(os.tmpdir(), "movie-seerr-")),
  );
  const db = new Database(path.join(root, "app.sqlite"));
  db.exec("PRAGMA busy_timeout=5000");
  initializeApplication(db);
  const repo = testStores(db);
  const settings = repo.settings.ensureSettings();
  settings.movies.seerr = {
    url: "https://seerr.invalid/base",
    apiKey: "seerr-private-key",
    pollIntervalMinutes: 1,
  };
  settings.movies.managedRoot = root;
  settings.movies.plexViewPath = "/isolated/movies";
  repo.settings.updateSettings(settings);
  const fixture = createFixtureMovieServices(root);
  const feed = createFixtureSeerrSource([seerrRequest(100)]);
  const ctx: WorkerHost = {
    db: repo.db,
    getSettings: () => repo.settings.ensureSettings(),
    movieServices: fixture.services,
    seerrSource: feed.source,
    onLog() {},
  };
  const instance = seerrInstance(settings.movies.seerr.url);
  async function poll(jobId: number, context = ctx) {
    // These tests observe fanout, not the separately scheduled acquisitions.
    db.run("UPDATE operations SET due_ms=? WHERE kind='acquisition' AND id LIKE 'acquisition:movie:%' AND status IN ('ready','waiting')", [Date.now()+60_000]);
    await tickJob(context, jobId);
    expect(repo.jobs.getJobStatus(jobId)).toBe("succeeded");
  }
  const sync = async (payload = {}, context = ctx) => {
    const job = repo.jobs.schedule({ type: "movie_dual_write_sync", payload });
    await poll(job.id, context);
    return job;
  };
  const count = (table: string) =>
    (db.query(`SELECT COUNT(*) AS n FROM ${table}`).get() as { n: number }).n;
  const ports = videoProviders({ movie: fixture.services });
  return {
    root,
    db,
    repo,
    fixture,
    feed,
    ctx,
    instance,
    sync, poll,
    count,
    close: async () => {
      ports[Symbol.dispose]();
      db.close();
      await fs.rm(root, { recursive: true, force: true });
    },
  };
}

test("Seerr activation never backfills history; later approvals of new pending requests are imported once", async () => {
  const s = await setup();
  try {
    await s.sync();
    expect(s.repo.movieSeerr.feed(s.instance)?.baselineId).toBe(100);
    expect(s.count("movie_request_keys")).toBe(0);
    s.feed.records.set(101, seerrRequest(101, 1));
    s.feed.records.set(102, seerrRequest(102, 3));
    s.feed.records.set(103, seerrRequest(103, 2, { type: "tv" }));
    await s.sync();
    expect(s.count("movie_request_keys")).toBe(0);
    s.feed.records.set(
      100,
      seerrRequest(100, 2, { updatedAt: "2026-11-02T15:00:00.000Z" }),
    );
    s.feed.records.set(
      101,
      seerrRequest(101, 2, { updatedAt: "2026-11-02T15:00:00.000Z" }),
    );
    await s.sync();
    await s.sync();
    expect(s.repo.movieSeerr.list().map((r) => r.externalRequestId)).toEqual([
      101,
    ]);
    expect(s.count("movie_request_keys")).toBe(1);
    expect(s.count("movie_attempt_keys")).toBe(1);
    expect(s.repo.jobs.listJobsByType("movie_acquire")).toHaveLength(0);
    expect(s.db.query("SELECT id FROM operations WHERE kind='acquisition' AND id LIKE 'acquisition:movie:%'").all()).toHaveLength(1);
    expect(s.feed.calls.movies).toHaveLength(1);
    const user = s.repo.identity.listUsers()[0]!;
    expect(user).toMatchObject({
      provider: "local",
      provider_user_id: `seerr:${s.instance}:42`,
      is_admin: 0,
    });
    expect(s.repo.identity.listUsers("plex")).toHaveLength(0);
    expect(s.count("sessions")).toBe(0);
  } finally {
    await s.close();
  }
});

test("explicit backfill is bounded, validates all IDs, and preserves existing Plex owner privileges", async () => {
  const s = await setup();
  try {
    const owner = s.repo.identity.upsertUser({
      provider: "plex",
      providerUserId: "10332114",
      username: "owner",
      isAdmin: true,
    });
    s.feed.records.set(
      98,
      seerrRequest(98, 2, {
        requestedBy: { id: 1, plexId: 10332114, displayName: "owner" },
      }),
    );
    s.feed.records.set(99, seerrRequest(99, 1));
    await expect(s.sync({ backfillRequestIds: [98, 99] })).rejects.toThrow(
      "not an approved movie",
    );
    expect(s.count("movie_request_keys")).toBe(0);
    await expect(
      s.sync({ backfillRequestIds: [1, 2, 3, 4, 5, 6] }),
    ).rejects.toThrow();
    await expect(s.sync({ backfillRequestIds: [] })).rejects.toThrow();
    await s.sync({ backfillRequestIds: [98, 98, 100] });
    await s.sync({ backfillRequestIds: [98, 100] });
    expect(s.count("movie_request_origins")).toBe(2);
    expect(s.count("movie_request_keys")).toBe(2);
    expect(s.count("movie_attempt_keys")).toBe(1);
    const origin = s.repo.movieSeerr.origin(s.instance, 98)!;
    expect(s.repo.movies.requestById(origin.requestId)?.user_id).toBe(owner.id);
    expect(s.repo.identity.getUserById(owner.id)?.is_admin).toBe(1);
    expect(s.count("sessions")).toBe(0);
    expect(s.feed.calls.requests).not.toContain(1);
  } finally {
    await s.close();
  }
});

test("4K Seerr intent creates a 2160-only target without dropping explicit cut/language/HDR constraints", async () => {
  const s = await setup();
  try {
    const settings = s.repo.settings.ensureSettings();
    settings.movies.qualityPolicy = {
      ...defaultVideoQualityPolicy,
      cut: "extended",
      audioLanguages: ["es"],
      allowHdr: false,
    };
    s.repo.settings.updateSettings(settings);
    await s.sync();
    s.feed.records.set(101, seerrRequest(101, 4, { is4k: true }));
    s.feed.records.set(102, seerrRequest(102, 5));
    await s.sync();
    const origin = s.repo.movieSeerr.origin(s.instance, 101)!;
    const target = s.repo.movies.target(
      s.repo.movies.requestById(origin.requestId)!.target_id,
    )!;
    const policy = JSON.parse(target.policy_json);
    expect(
      policy.tiers.every((t: { resolution: number }) => t.resolution === 2160),
    ).toBe(true);
    expect(policy).toMatchObject({
      cut: "extended",
      audioLanguages: ["es"],
      allowHdr: false,
    });
    expect(s.count("movie_target_keys")).toBe(2);
    expect(s.count("movie_request_origins")).toBe(2);
  } finally {
    await s.close();
  }
});

test("failed job creation rolls back principal, origin, native request, acquisition and outbox atomically", async () => {
  const s = await setup();
  try {
    await s.sync();
    s.feed.records.set(101, seerrRequest(101));
    s.db.exec(
      "CREATE TRIGGER fail_movie_job BEFORE INSERT ON operations WHEN NEW.kind='acquisition' AND NEW.id LIKE 'acquisition:movie:%' BEGIN SELECT RAISE(ABORT,'injected crash before job'); END",
    );
    await expect(s.sync()).rejects.toThrow("injected crash");
    for (const table of [
      "users",
      "movie_request_origins",
      "movie_request_keys",
      "movie_target_keys",
      "movie_attempt_keys",
    ])
      expect(s.count(table)).toBe(0);
    expect(s.repo.movieSeerr.feed(s.instance)?.cursor).toBe(
      seerrRequest(100).createdAt,
    );
    s.db.exec("DROP TRIGGER fail_movie_job");
    await s.sync();
    expect(s.count("movie_request_origins")).toBe(1);
    expect(s.count("movie_attempt_keys")).toBe(1);
    expect(s.db.query("PRAGMA foreign_key_check").all()).toHaveLength(0);
  } finally {
    await s.close();
  }
});

test("crash after atomic fanout but before cursor advancement retries without duplicates or orphans", async () => {
  const s = await setup();
  try {
    await s.sync();
    s.feed.records.set(101, seerrRequest(101));
    s.db.exec(
      "CREATE TRIGGER fail_cursor BEFORE UPDATE ON movie_request_feeds BEGIN SELECT RAISE(ABORT,'crash after fanout'); END",
    );
    await expect(s.sync()).rejects.toThrow("crash after fanout");
    expect(s.count("movie_request_origins")).toBe(1);
    expect(s.count("movie_attempt_keys")).toBe(1);
    s.db.exec("DROP TRIGGER fail_cursor");
    await s.sync();
    expect(s.count("movie_request_origins")).toBe(1);
    expect(s.count("movie_request_keys")).toBe(1);
    expect(s.count("movie_attempt_keys")).toBe(1);
    expect(s.feed.calls.movies).toHaveLength(1);
    expect(s.db.query("PRAGMA foreign_key_check").all()).toHaveLength(0);
  } finally {
    await s.close();
  }
});

test("Seerr baseline survives failed polling and in-flight connection changes block writes", async () => {
  const s = await setup();
  try {
    const { changes } = s.feed.source;
    s.feed.source.changes = async () => { throw new Error("poll failed"); };
    const job = s.repo.jobs.schedule({ type: "movie_dual_write_sync", maxAttempts: 2 });
    await expect(s.poll(job.id)).rejects.toThrow(
      "poll failed",
    );
    s.feed.source.changes = changes;
    s.feed.records.set(101, seerrRequest(101));
    setJob(s.repo.jobs, job.id, { next_run_at: new Date(0).toISOString() });
    await s.poll(job.id);
    expect(s.repo.movieSeerr.feed(s.instance)?.baselineId).toBe(100);
    expect(s.feed.calls.latest).toBe(1);
    expect(s.count("movie_request_origins")).toBe(1);
    const settings = s.repo.settings.ensureSettings();
    s.feed.source.changes = async cursor => {
      settings.movies.seerr.url = "https://other-seerr.invalid";
      s.repo.settings.updateSettings(settings);
      return changes(cursor);
    };
    await expect(s.sync()).rejects.toThrow(
      "connection changed",
    );
  } finally {
    await s.close();
  }
});

test("SQLite Seerr fanout independently downloads, verifies and publishes with no external download adoption", async () => {
  const s = await setup();
  let runtime:
    | Awaited<ReturnType<typeof testWorker>>
    | undefined;
  try {
    s.fixture.addOffer("independent-canary", 1920);
    s.repo.movieSeerr.start(s.instance, 100, seerrRequest(100).createdAt);
    s.feed.records.set(101, seerrRequest(101));
    const sync = s.repo.jobs.schedule({
      type: "movie_dual_write_sync",
      maxAttempts: 1,
    });
    runtime = await testWorker(s.ctx);
    const deadline = Date.now() + 7000;
    const acquisitionFinished = () => {
      const target = s.repo.movies.targets()[0];
      if (!target?.active_version_id) return false;
      const acquisition = s.repo.movies.acquisitions(target.id)[0];
      return !!acquisition && s.repo.operations.get("acquisition:movie:"+acquisition.id)?.status === "done";
    };
    while (
      !acquisitionFinished() ||
      s.repo.jobs.getJob(sync.id)?.status !== "succeeded"
    ) {
      await runtime.reconcile();
      if (Date.now() > deadline)
        throw new Error(
          `Seerr fanout did not publish: ${JSON.stringify(s.repo.jobs.listRecentJobs(10))}`,
        );
      await Bun.sleep(10);
    }
    const target = s.repo.movies.targets()[0]!;
    const version = s.repo.movies.version(target.active_version_id!)!;
    expect(
      await fs.readFile(
        path.join(s.root, "objects", version.files[0]!.relativePath),
        "utf8",
      ),
    ).toContain("independent-canary");
    expect(s.fixture.stats.snatches).toBe(1);
    expect(s.fixture.stats.scans).toBeGreaterThan(0);
    expect(s.fixture.stats.removals).toBe(0);
    expect(s.repo.movies.events(target.id).at(-1)?.stage).toBe("available");
    expect(s.count("books")).toBe(0);
    expect(s.count("book_offers")).toBe(0);
    expect(s.count("sessions")).toBe(0);
    const acquisition = s.repo.movies.acquisitions(target.id)[0]!;
    expect(s.repo.operations.get("acquisition:movie:"+acquisition.id)?.status).toBe("done");
  } finally {
    await runtime?.stop();
    await s.close();
  }
}, 10_000);

test("Seerr control/status/progress RPCs are admin-only and omit source credentials and requester secrets", async () => {
  const s = await setup();
  try {
    for (const [token, isAdmin] of [
      ["admin", true],
      ["viewer", false],
    ] as const) {
      const user = s.repo.identity.upsertUser({
        provider: "local",
        providerUserId: token,
        username: token,
        isAdmin,
      });
      s.repo.identity.createSession(user.id, hashSessionToken(token), null, "browser");
    }
    const syncJob = await s.sync({ backfillRequestIds: [100] });
    const handler = createPodibleFetchHandler(s.repo.db, Date.now(), null, {
      movieServices: s.fixture.services,
    });
    const rpc = async (
      method: string,
      params: unknown = {},
      token = "admin",
    ) => {
      const response = await handler(
        new Request("http://localhost/rpc", {
          method: "POST",
          headers: {
            cookie: `podible_session=${token}`,
            "Content-Type": "application/json",
          },
          body: JSON.stringify({
            jsonrpc: "2.0",
            id: 1,
            method: method.includes(".") ? method : `movieDualWrite.${method}`,
            params,
          }),
        }),
      );
      return (await response.json()) as any;
    };
    for (const method of ["status", "list", "sync", "backfill"]) {
      const params = method === "backfill" ? { backfillRequestIds: [100] } : {};
      expect((await rpc(method, params, "viewer")).error.code).toBe(-32003);
      expect((await rpc(method, params, "invalid")).error.code).toBe(-32001);
    }
    expect((await rpc("backfill", {})).error.code).toBe(-32602);
    expect(
      (await rpc("backfill", { backfillRequestIds: [1, 2, 3, 4, 5, 6] })).error
        .code,
    ).toBe(-32602);
    const list = await rpc("list");
    expect(list.result.items[0].request.stage).toBe("requested");
    expect(list.result.items[0].requester).toBe("Katya");
    const status = await rpc("status");
    expect(status.result.keyConfigured).toBe(true);
    expect(JSON.stringify([list, status])).not.toContain("seerr-private-key");
    expect(JSON.stringify([list, status])).not.toContain("120148426");
    expect((await rpc("jobs.get", { jobId: syncJob.id })).result.job.type).toBe(
      "movie_dual_write_sync",
    );
    expect(
      (await rpc("jobs.list", { type: "movie_dual_write_sync" })).result.jobs[0]
        .id,
    ).toBe(syncJob.id);
    expect(
      (await rpc("jobs.list")).result.jobs.some(
        (job: { id: number }) => job.id === syncJob.id,
      ),
    ).toBe(true);
    const trpc = await handler(
      new Request(
        "http://localhost/api/trpc/movieDualWrite.list?input=" +
          encodeURIComponent("{}"),
        { headers: { cookie: "podible_session=viewer" } },
      ),
    );
    expect(trpc.status).toBe(403);
  } finally {
    await s.close();
  }
});

for (const checkpoint of ["seerr:metadata:101", "seerr:import:101"]) {
  test(`Seerr real process death after ${checkpoint} resumes fanout without duplicate imports`, async () => {
    const s = await setup();
    const job = s.repo.jobs.schedule({
      type: "movie_dual_write_sync",
      maxAttempts: 1,
    });
    const launch = (stopAt = "") =>
      Bun.spawn(
        [
          process.execPath,
          "run",
          "test/fixtures/movie-seerr-process.ts",
          s.root,
          stopAt,
        ],
        {
          cwd: path.resolve(import.meta.dir, "../.."),
          stdout: "pipe",
          stderr: "pipe",
        },
      );
    const first = launch(checkpoint);
    let second: ReturnType<typeof launch> | undefined;
    try {
      const deadline = Date.now() + 5000;
      while (
        !(
          await fs.readFile(`${s.root}/events`, "utf8").catch(() => "")
        ).includes(checkpoint)
      ) {
        if (Date.now() > deadline)
          throw new Error("Seerr process fixture did not checkpoint");
        await Bun.sleep(10);
      }
      const runId = operationRow(s.repo.db, job.id)!.id;
      first.kill("SIGKILL");
      await first.exited;
      expect(s.count("movie_request_origins")).toBe(
        checkpoint.includes(":import:") ? 1 : 0,
      );
      second = launch();
      const exit = await Promise.race([
        second.exited,
        Bun.sleep(8000).then(() => -1),
      ]);
      expect(exit).toBe(0);
      expect(await new Response(second.stderr).text()).toBe("");
      expect(s.repo.jobs.getJob(job.id)?.status).toBe("succeeded");
      expect(operationRow(s.repo.db, job.id)?.id).toBe(runId);
      expect(s.count("movie_request_origins")).toBe(1);
      expect(s.count("movie_request_keys")).toBe(1);
      expect(s.count("movie_attempt_keys")).toBe(1);
      expect(
        s.repo.movies.downloads(s.repo.movies.targets()[0]!.id),
      ).toHaveLength(1);
      expect(s.repo.movies.targets()[0]?.active_version_id).not.toBeNull();
      expect(
        s.db
          .query(
            "SELECT kind,COUNT(*) AS n FROM fixture_seerr_calls GROUP BY kind ORDER BY kind",
          )
          .all(),
      ).toEqual([
        { kind: "latest", n: 1 },
        { kind: "metadata", n: checkpoint.includes(":import:") ? 1 : 2 },
      ]);
      expect(s.db.query("PRAGMA foreign_key_check").all()).toHaveLength(0);
    } finally {
      first.kill();
      second?.kill();
      if (second) await second.exited;
      await s.close();
    }
  }, 15_000);
}
