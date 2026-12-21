import { Database } from "bun:sqlite";
import { expect, test } from "bun:test";
import { z } from "zod";
import { withdrawMovieRequest } from "../../src/application/movies";
import { fixtureMovie } from "../fixtures/movie-services";
import { method } from "./application-rpc-grants";
import { inspectDispatch, inspectValue, probeGrants } from "./application-rpc-probe";
import { applicationWire, observeInvocation, type ApplicationWire, type WireCall } from "./application-wire";
import { diagnosis, libraryJobs } from "./application-worker-library";
import { workerSweep } from "./application-worker-probe";
import { requestSync, shadows } from "./application-worker-sync";
import { maintenance } from "./application-worker-maintenance";
import { discoveryJobs } from "./application-worker-discovery";
import { bookJobs } from "./application-worker-books";
import { videoJobs } from "./application-worker-video";
import { orderedJobs } from "./application-worker-ordered";
import { runBoundOperations } from "./application-dispatch";
import { checkApplicationImports } from "./application-imports";

// Unlike the exhaustive sweep, execute these decisions and check what the
// caller receives, as well as what the decision (before presentation) can see.
function liveCalls(wire: ApplicationWire, hostile: boolean) {
  const inspect = inspectDispatch(wire, hostile);
  return async (protocol: WireCall["protocol"], name: string, params?: WireCall["input"],
    examine?: (grants: unknown) => void) => {
    const sample = wire.calls.find(c => c.protocol === protocol && c.name === name);
    if (!sample) throw new Error("No sample for " + name);
    const call = params ? { ...sample, input: params } : sample;
    const { visits, result } = await observeInvocation(call, () => wire.fetch(wire.request(call)), "run",
      (_, visit, grants) => {
        expect(visit.name).toBe(name);
        expect(visit.userId).toBe(call.auth === "public" ? null : wire[call.auth].id);
        inspect(call, visit.operation, grants, visit.input);
        examine?.(grants);
      });
    expect(visits, name).toHaveLength(1);
    expect(result.status, name).toBe(200);
    const body = await result.json() as { result: unknown };
    expect(body, name).toHaveProperty("result");
    return protocol === "rpc" ? body.result : (body.result as { data: unknown }).data;
  };
}

test("A2.1 probe the capabilities passed by real RPC dispatch", async () => {
  using wire = applicationWire();
  await probeGrants(wire, false);
  const call = liveCalls(wire, false);
  using persisted = new Database(wire.file, { readonly: true });
  const version = persisted.query("PRAGMA data_version");
  const before = version.get();

  for (const protocol of ["rpc", "trpc"] as const) {
    const profile = {
      user: { id: wire.user.id, username: "reader", displayName: "reader", provider: "local", thumbUrl: null, isAdmin: false },
      session: { kind: protocol === "rpc" ? "app" : "browser", expiresAt: null },
    };
    const page = await call(protocol, "library.bootstrap", {}, grants => {
      const { profile: read } = grants as { profile(): unknown };
      inspectValue(read(), profile, "bootstrap profile", true);
    });
    expect(page).toMatchObject({ ...profile, library: { items: [{ id: wire.bookId, title: "Sample" }] } });
    const settings = await call(protocol, "settings.get", {}, grants => {
      const { readForResponse } = grants as { readForResponse(): unknown };
      expect(readForResponse()).toBeUndefined();
    });
    expect(settings).toMatchObject({ agents: { apiKey: "stored-private-key" } });
    expect(version.get()).toEqual(before);
  }

  const changed = { feed: { title: "Updated" }, agents: { apiKey: "replacement-private-key" } };
  expect(await call("trpc", "settings.update")).toMatchObject(changed);
  expect(version.get()).not.toEqual(before);
  expect(wire.repo.settings.readSettings()).toMatchObject(changed);
  expect(await call("rpc", "settings.get")).toMatchObject(changed);
  expect(persisted.query("SELECT * FROM jobs").all()).toEqual([]);
});

test("A2.1 deny unrelated writes and hidden context access from a dispatched read", async () => {
  using wire = applicationWire();
  await probeGrants(wire, true);
  const call = liveCalls(wire, true);
  // Seed another account's claim, which supplies local catalog data for
  // movies.request. The viewer must not inherit that account's authority.
  const other = wire.repo.movies.request(wire.admin.id, fixtureMovie, wire.repo.settings.ensureSettings().movies.qualityPolicy);
  const created = await call("rpc", "movies.request", { tmdbId: fixtureMovie.tmdbId });
  const { request } = z.object({ request: z.object({
    id: z.number(), state: z.literal("queued"), job: z.object({ id: z.number(), status: z.literal("queued") }),
  }) }).parse(created);
  const params = { requestId: request.id };
  using persisted = new Database(wire.file, { readonly: true });
  const active = persisted.query("SELECT user_id FROM lifecycle_requests WHERE id LIKE 'movie:%' AND withdrawn_at IS NULL ORDER BY user_id");
  const jobs = persisted.query("SELECT id, type FROM jobs ORDER BY id");
  const version = persisted.query("PRAGMA data_version");
  const before = version.get();
  expect(active.values()).toEqual([[wire.user.id], [wire.admin.id]]);
  expect(jobs.values()).toEqual([[request.job.id, "movie_acquire"]]);
  expect(wire.repo.jobs.getJobStatus(request.job.id)).toBe("queued");

  for (const protocol of ["rpc", "trpc"] as const) {
    const read = await call(protocol, "requests.get", params, grants => {
      // Even a detached lookup with a forged receiver and extra argument
      // cannot select someone else's claim or recover the write variant.
      const alias = grants as Parameters<typeof withdrawMovieRequest>[0];
      const mine = alias.mine;
      expect(Reflect.apply(mine, { userId: wire.admin.id }, [other.requestId, wire.admin.id])).toBeNull();
      const nested = mine(request.id)!;
      inspectValue(nested, { view: method }, "owned read", true);
      expect(nested.view()).toMatchObject(request);
      expect(() => withdrawMovieRequest(alias, params)).toThrow(TypeError);
      expect(() => nested.withdraw()).toThrow(TypeError);
    });
    expect(read).toEqual(created);
    expect(version.get()).toEqual(before);
    expect(active.values()).toEqual([[wire.user.id], [wire.admin.id]]);
    expect(jobs.values()).toEqual([[request.job.id, "movie_acquire"]]);
    expect(wire.repo.jobs.getJobStatus(request.job.id)).toBe("queued");
  }

  const withdrawn = await call("trpc", "requests.withdraw", params);
  expect(withdrawn).toMatchObject({ request: { id: request.id, state: "withdrawn" } });
  expect(version.get()).not.toEqual(before);
  expect(active.values()).toEqual([[wire.admin.id]]);
});

async function dispatchWorkers(hostile: boolean) {
  const sweep = workerSweep(hostile);
  await libraryJobs(sweep);
  await diagnosis(sweep);
  await maintenance(sweep);
  await requestSync(sweep);
  await shadows(sweep);
  await discoveryJobs(sweep);
  await bookJobs(sweep);
  await videoJobs(sweep);
  await orderedJobs(sweep);
  return sweep;
}

test("A2.2 probe actual handler values for every dispatched job kind", async () => {
  (await dispatchWorkers(false)).verify();
}, 30_000);

test("A2.2 reject extra powers reachable through supplied worker dependencies", async () => {
  (await dispatchWorkers(true)).verify();
}, 30_000);

test("A2.3 run production operations with independently bound dependencies", async () => {
  await runBoundOperations();
}, 30_000);

test("A2.3 reject indirect imports and type backdoors into aggregate contexts", () => {
  checkApplicationImports();
}, 30_000);
