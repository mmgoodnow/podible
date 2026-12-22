import { expect, spyOn } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createIssue, issueInbox } from "../../src/application/issues";
import { getMovieRequest, requestMovie } from "../../src/application/movies";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { screenIssueSchema } from "../../src/issues/contracts";
import type { Diagnosis } from "../../src/issues/diagnosis";
import { processScreenIssueDiagnosisJob } from "../../src/issues/diagnosis-job";
import { addIntent } from "../../src/movies/acquisition-state";
import { issuesRouter } from "../../src/rpc/issues-router";
import { moviesRouter } from "../../src/rpc/movies-router";
import { currentEffects } from "../../src/runtime/execution-effects";
import { LostLease } from "../../src/runtime/lease";
import { identity, settings } from "../../src/runtime/persistence/accounts";
import { operations, startJobs } from "../../src/runtime/persistence/jobs";
import { registrations } from "../../src/runtime/persistence/lifecycle";
import { movies, screenIssues } from "../../src/runtime/persistence/video";
import { createRpcDispatcher } from "../../src/runtime/rpc/dispatch";
import { rpcInvoker } from "../../src/runtime/rpc/invoker";
import { readAcquisition } from "../../src/worker/acquisition";
import { bindings as diagnoses } from "../../src/worker/bindings/diagnosis";
import { bindJobRunner, workerInvoker } from "../../src/worker/invoker";
import { createAdmission } from "../../src/worker/operation-admission";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import { createOperationRuntime } from "../../src/worker/operation-runtime";
import { movieRequest } from "../../src/worker/video-input";
import { createFixtureMovieServices, fixtureMovie } from "../fixtures/movie-services";
import { method } from "./application-rpc-grants";
import { inspectValue } from "./application-rpc-probe";
import { applicationGraph, applicationViolations } from "../../scripts/history/application-boundaries";
import { isolatedApplication, writeModules } from "./application-imports";

const issue = {
  subject: { media: "movie", tmdbId: fixtureMovie.tmdbId },
  category: "playback", description: "Private report from the viewer",
} as const;
const evidence = {
  scope: "movie", category: "playback", filedFinding: "no-publication-recorded", currentFinding: "no-publication-recorded",
} as const;

function fixture() {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "application-dispatch-")));
  const file = join(root, "app.sqlite");
  using db = openDatabase(file);
  const config = settings(db);
  const initial = config.ensureSettings();
  initial.movies.managedRoot = root;
  initial.movies.plexViewPath = "/library/movies";
  initial.agents.apiKey = "private-dispatch-key";
  config.updateSettings(initial);
  const accounts = identity(db);
  function account(username: string, isAdmin: boolean) {
    const user = accounts.upsertUser({ provider: "local", providerUserId: username, username, isAdmin });
    accounts.createSession(user.id, hashSessionToken(username), null, "browser");
    return user.id;
  }
  return {
    root, file, reader: account("reader", false), admin: account("admin", true),
    [Symbol.dispose]() { rmSync(root, { recursive: true, force: true }); },
  };
}

function request(name: string, params: object, user = "reader") {
  return new Request("http://localhost/rpc", {
    method: "POST", headers: { "content-type": "application/json", cookie: "podible_session=" + user },
    body: JSON.stringify({ jsonrpc: "2.0", id: 1, method: name, params }),
  });
}

async function result(response: Response) {
  expect(response.status).toBe(200);
  const body = await response.json() as { result: unknown };
  expect(body).toHaveProperty("result");
  expect(body).not.toHaveProperty("error");
  return body.result;
}

function host(db: Database) {
  const config = settings(db);
  return { db, getSettings: () => config.readSettings()! };
}

export async function runBoundOperations() {
  using f = fixture();
  using server = openDatabase(f.file);
  using worker = openDatabase(f.file);
  using observer = new Database(f.file, { readonly: true });
  const films = movies(server);
  films.request(f.reader, fixtureMovie, settings(server).readSettings()!.movies.qualityPolicy);
  const fetch = createPodibleFetchHandler(server, Date.now());
  using rpc = spyOn(rpcInvoker, "invoke");
  using jobs = spyOn(workerInvoker, "invoke");
  const calls: unknown[] = [];
  const logs: string[] = [];
  const runtime = createOperationRuntime({
    ...host(worker), onLog: message => logs.push(message),
    async assessScreenIssue(...args) {
      calls.push({ args, transaction: worker.inTransaction, run: currentEffects()?.runId });
      return { focus: "publication-gap" };
    },
  });
  try {
    const report = screenIssueSchema.parse(await result(await fetch(request("issues.create", issue))));
    expect(report).toMatchObject({ ...issue, title: fixtureMovie.title });
    const [name, operation, grants, input, userId] = rpc.mock.calls[0];
    expect([name, userId]).toEqual(["issues.create", f.reader]);
    expect(Object.is(operation, createIssue)).toBe(true);
    inspectValue(grants, { fileAndQueueDiagnosis: method }, name, true);
    inspectValue(input, issue, name + " input", true);

    const id = observer.query<{ id: number }, []>("SELECT id FROM jobs WHERE type='screen_issue_diagnosis'").get()!.id;
    const run = observer.query<{ run_id: string }, [number]>("SELECT run_id FROM job_executions WHERE job_id=?").get(id)!.run_id;
    const queue = operations(observer);
    expect(queue.get(run)).toMatchObject({ status: "ready", lease: null });
    expect(jobs).not.toHaveBeenCalled();
    await runtime.reconcile();
    await runtime.stop();
    expect(logs).toEqual([]);
    expect(calls).toEqual([{ args: [evidence], transaction: false, run }]);
    expect(jobs).toHaveBeenCalledTimes(1);
    const [kind, task, powers, argument] = jobs.mock.calls[0];
    expect([kind, task, argument]).toEqual(["screen_issue_diagnosis", processScreenIssueDiagnosisJob, undefined]);
    inspectValue(powers, { readInput: method, assess: method, assertActive: method, save: method }, kind, true);
    const saved = screenIssues(observer).diagnosisInput(report.id)!;
    expect(saved).toMatchObject({ saved: { focus: "publication-gap", evidence } });
    inspectValue((powers as Diagnosis).readInput(), saved, "diagnosis receipt", true);
    expect(queue.get(run)).toMatchObject({ status: "done", failures: 0, lease: null });

    const before = observer.query("PRAGMA data_version").get();
    const inbox = await result(await fetch(new Request("http://localhost/api/trpc/issues.inbox?input=%7B%7D", {
      headers: { cookie: "podible_session=admin" },
    })));
    expect(inbox).toMatchObject({ data: { reports: [{ ...report, assessment: saved.saved }] } });
    expect(observer.query("PRAGMA data_version").get()).toEqual(before);
    expect(rpc).toHaveBeenCalledTimes(2);
    const [read, reader, access, page, admin] = rpc.mock.calls[1];
    expect([read, admin]).toEqual(["issues.inbox", f.admin]);
    expect(Object.is(reader, issueInbox)).toBe(true);
    inspectValue(access, { inbox: method }, read, true);
    inspectValue(page, { limit: 20 }, read + " input", true);
  } finally {
    await runtime.stop();
  }
}

export async function dispatchAndRecover() {
  using f = fixture();
  const movie = createFixtureMovieServices(f.root, "transmission:" + crypto.randomUUID());
  const offer = movie.addOffer("saved", 1920);
  const { client } = movie.services;
  const ref = { clientId: client.id, nativeId: offer.infoHash! };
  const key = { clientId: client.id, infoHash: ref.nativeId };
  const services = { movieServices: movie.services, downloadNetworkAvailable: async () => true };
  using rpc = spyOn(rpcInvoker, "invoke");
  const invoke = workerInvoker.invoke;
  using tasks = spyOn(workerInvoker, "invoke");
  const sends: string[] = [];
  const { ensureAdded, inspect } = client;
  async function interrupt() {
    using db = openDatabase(f.file);
    const fetch = createPodibleFetchHandler(db, Date.now(), null, services);
    const tick = operationDispatcher({ ...host(db), ...services });
    const reply = await result(await fetch(request("movies.request", { tmdbId: fixtureMovie.tmdbId })));
    const { request: claim } = moviesRouter.routes.request.resultSchema.parse(reply);
    const job = claim.job!.id;
    expect(claim).toMatchObject({ state: "queued", available: false });
    const [name, decision, grants] = rpc.mock.calls[0];
    expect(name).toBe("movies.request");
    expect(Object.is(decision, requestMovie)).toBe(true);
    inspectValue(grants, {
      saved: method, fetchMovie: method, transaction: method, qualityPolicy: method, claim: method,
    }, name, true);
    const run = startJobs(db).getJobExecution(job)!.run_id!;
    const queue = operations(db);
    expect(queue.get(run)).toMatchObject({ status: "ready", stage: "acquire" });

    // Expire only the lease, after the client commits. The dispatcher can
    // no longer acknowledge the add or write a retry over the saved command.
    client.ensureAdded = async input => {
      expect(db.inTransaction).toBe(false);
      expect(currentEffects()).toMatchObject({ runId: run, jobId: job });
      const added = await ensureAdded(input);
      sends.push(added.nativeId);
      expect(db.run("UPDATE operations SET due_ms=0 WHERE id=? AND status='running'", [run]).changes).toBe(1);
      throw Error("Reply interrupted after add");
    };
    await expect(tick()).rejects.toBeInstanceOf(LostLease);
    expect(tasks).toHaveBeenCalledTimes(1);
    expect(tasks.mock.calls[0][0]).toBe("movie_acquire");
    expect(Object.is(tasks.mock.calls[0][1], readAcquisition)).toBe(true);
    const saved = queue.get(run)!;
    expect(saved).toMatchObject({ stage: "register", status: "running", failures: 0, lease: expect.any(String) });
    const pin = addIntent.parse(JSON.parse(saved.state_json!));
    expect(pin).toMatchObject({ jobId: job, clientId: client.id, cache: { infoHash: ref.nativeId },
      location: movie.downloads.get(ref.nativeId)!.location, offer: { key: offer.key } });
    expect(movie.downloads.get(ref.nativeId)!.resumed).toBe(false);
    expect(registrations(db).state(key).users).toHaveLength(1);
    expect(movies(db).downloads(pin.targetId, pin.acquisitionId)).toEqual([]);
    return { requestId: claim.id, saved, pin };
  }

  const { requestId, saved, pin } = await interrupt();
  movie.clearOffers();
  movie.addOffer("replacement", 1920);
  using db = openDatabase(f.file);
  const fetch = createPodibleFetchHandler(db, Date.now(), null, services);
  const queue = operations(db);
  expect(queue.get(saved.id)).toEqual(saved);
  const reads: string[] = [];
  client.ensureAdded = async input => {
    const added = await ensureAdded(input);
    sends.push(added.nativeId);
    return added;
  };
  client.inspect = async (observed, files) => {
    if (!reads.length) {
      expect(db.inTransaction).toBe(false);
      expect(observed).toEqual(ref);
      expect(currentEffects()).toMatchObject({ runId: saved.id, stepName: "register" });
      const live = queue.get(saved.id)!;
      expect(live).toMatchObject({ status: "running", state_json: saved.state_json, lease: expect.any(String) });
      expect(live.lease).not.toBe(saved.lease);
      expect(registrations(db).state(key).users).toHaveLength(1);
    }
    reads.push(observed.nativeId);
    return inspect(observed, files);
  };
  const tick = operationDispatcher({ ...host(db), ...services });
  expect(await tick()).toBe(true);
  expect(reads[0]).toBe(ref.nativeId);
  expect(registrations(db).state(key).users).toEqual([]);
  expect(movies(db).downloads(pin.targetId, pin.acquisitionId)).toMatchObject([
    { client_id: client.id, native_id: ref.nativeId, offer_key: offer.key },
  ]);
  expect(queue.signalTransfers("torrent:" + ref.nativeId)).toBe(1);
  expect(await tick()).toBe(true);
  expect(queue.get(saved.id)).toMatchObject({ status: "done", failures: 0, lease: null });
  expect(await tick()).toBe(false);
  expect(tasks).toHaveBeenCalledTimes(3);
  const attempts = tasks.mock.calls.map(([kind, operation, grant, input]) => {
    expect(kind).toBe("movie_acquire");
    expect(Object.is(operation, readAcquisition)).toBe(true);
    expect(input).toEqual({ id: pin.jobId, acquisitionId: pin.acquisitionId });
    expect(Reflect.ownKeys(grant).sort()).toEqual(["project", "register", "task"]);
    expect(Reflect.get(grant, "project")).toBe(movieRequest);
    expect(Reflect.get(grant, "register")).toBeFunction();
    const task = Reflect.get(grant, "task");
    expect(task).not.toHaveProperty("register");
    expect(() => invoke(kind, operation, grant, input)).toThrow("Missing worker invocation");
    return task;
  });
  expect(new Set(attempts).size).toBe(3);
  expect(new Set(tasks.mock.calls.map(call => call[2])).size).toBe(3);
  expect(sends).toEqual([ref.nativeId]);
  expect(movie.stats).toMatchObject({ searches: 1, snatches: 1, scans: 1, removals: 0 });
  const page = await result(await fetch(request("requests.get", { requestId })));
  expect(rpc.mock.calls[1].slice(0, 2)).toEqual(["requests.get", getMovieRequest]);
  expect(page).toMatchObject({ request: { id: requestId, state: "available", available: true } });
}

export async function denyAlternativeDispatch() {
  const forged = {intent:"offers" as const,requiresCommit:true};
  await expect(readAcquisition({
    task:{},
    // @ts-expect-error An adapter cannot substitute an already assembled plan.
    project:()=>forged,
  },{})).rejects.toThrow("Acquisition plan must come from the engine");
  isolatedApplication(root => {
    writeModules(root, {
      "src/runtime/persistence/books.ts": "export function catalog() { return {}; }",
      "src/runtime/persistence/video.ts": "export function movies() { return {}; }",
      "src/application/lookup.ts": "export const lookUp = (read: () => string) => read();",
    });
    expect(applicationViolations(applicationGraph(root))).toEqual([]);
    writeModules(root, {
      "src/library/context.ts": [
        'import { catalog } from "../runtime/persistence/books";',
        'import { movies } from "../runtime/persistence/video";',
        'export const everything = () => ({ catalog: catalog(), movies: movies() });',
      ].join("\n"),
      "src/application/lookup.ts": 'export { everything as lookUp } from "../library/context";',
    });
    const problems = applicationViolations(applicationGraph(root));
    for (const store of ["books", "video"])
      expect(problems.some(p => p.endsWith("src/library/context.ts -> src/runtime/persistence/" + store + ".ts"))).toBe(true);
  });

  using f = fixture();
  using db = openDatabase(f.file);
  const config = settings(db);
  movies(db).request(f.reader, fixtureMovie, config.readSettings()!.movies.qualityPolicy);
  const dispatch = createRpcDispatcher(db, { startTime: Date.now() });
  const name = "issues.create";
  const reader = dispatch(request(name, issue));
  const route = issuesRouter.routes.create;
  using rpc = spyOn(rpcInvoker, "invoke");
  const queued = () => db.query("SELECT id FROM jobs WHERE type='screen_issue_diagnosis'").values();
  await expect(reader.execute({ ...route }, issue, name)).rejects.toMatchObject({ code: -32601 });
  await expect(reader.execute(route, issue, "other.create")).rejects.toMatchObject({ code: -32601 });
  await expect(reader.execute(issuesRouter.routes.inbox, {}, "issues.inbox")).rejects.toMatchObject({ code: -32003 });
  expect(rpc).not.toHaveBeenCalled();
  expect(queued()).toEqual([]);
  await reader.execute(route, issue, name);
  expect(rpc).toHaveBeenCalledTimes(1);
  expect(queued()).toHaveLength(1);

  const calls: unknown[] = [];
  const worker = { ...host(db), assessScreenIssue: async (input: unknown) => {
    calls.push(input);
    return { focus: "publication-gap" as const };
  } };
  const kind = "screen_issue_diagnosis";
  const jobs = startJobs(db);
  const run = bindJobRunner(worker, {});
  const held = createAdmission(db, new Set())()!;
  expect(held.kind).toBe(kind);
  try {
    const job = jobs.getJob(held.jobId)!;
    const binding = diagnoses(db, worker)[0];
    const before = operations(db).get(held.claim.id);
    expect(() => Reflect.apply(binding.select, undefined, [held, { job }, jobs])).toThrow("Missing worker selection");
    using tasks = spyOn(workerInvoker, "invoke");
    await expect(run({ ...held }, new Set())).rejects.toThrow("Missing worker admission");
    expect(operations(db).get(held.claim.id)).toEqual(before);
    expect(calls).toEqual([]);
    expect(tasks).not.toHaveBeenCalled();
    await run(held, new Set());
    expect(operations(db).get(held.claim.id)?.status).toBe("done");
    expect(tasks).toHaveBeenCalledTimes(1);
    const [jobKind, operation, grants, input] = tasks.mock.calls[0];
    expect(() => workerInvoker.invoke(jobKind, operation, grants, input)).toThrow("Missing worker invocation");
    await expect(run(held, new Set())).rejects.toThrow("Missing worker admission");
    expect(calls).toEqual([evidence]);
  } finally {
    held.release();
  }
}
