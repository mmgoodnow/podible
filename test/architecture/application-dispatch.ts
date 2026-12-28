import { expect, spyOn } from "bun:test";
import { Database } from "bun:sqlite";
import { executeOperation } from "../../src/worker/operation-dispatcher";
import { bindServices, workerInvoker } from "../../src/worker/invoker";
import type { Admission } from "../../src/worker/operation-admission";
import { fixtureMovie } from "../fixtures/movie-services";
import { fixture as library } from "../fixtures/pressure";
import { scenario } from "./lifecycle-library";
import { calls } from "./lifecycle-client";
import { mkdtempSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createIssue, issueInbox } from "../../src/application/issues";
import { hashSessionToken } from "../../src/auth";
import { openDatabase } from "../../src/db";
import { createPodibleFetchHandler } from "../../src/http";
import { screenIssueSchema } from "../../src/issues/contracts";
import type { Diagnosis } from "../../src/issues/diagnosis";
import { processScreenIssueDiagnosisJob } from "../../src/issues/diagnosis-job";
import { issuesRouter } from "../../src/rpc/issues-router";
import { currentEffects } from "../../src/runtime/execution-effects";
import { identity, settings } from "../../src/runtime/persistence/accounts";
import { operations, openLibraryStore } from "../../src/runtime/persistence/operations";
import { movies, screenIssues } from "../../src/runtime/persistence/video";
import { createRpcDispatcher } from "../../src/runtime/rpc/dispatch";
import { rpcInvoker } from "../../src/runtime/rpc/invoker";
import { bindings as diagnoses } from "../../src/worker/bindings/diagnosis";
import { createAdmission } from "../fixtures/job-admission";
import { createOperationRuntime } from "../../src/worker/operation-runtime";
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

    const {run} = observer.query<{run:string}, []>(
      "SELECT id AS run FROM operations WHERE kind='screen_issue_diagnosis'").get()!;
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
  await using f = await library();
  const app = await scenario(f, "worker-recovery");
  const {request} = await app.rpc("movies.request", {tmdbId:fixtureMovie.tmdbId});
  const key = "acquisition:movie:" + request.acquisition.id;
  expect(f.repo.operations.get(key)).toMatchObject({status:"ready",kind:"acquisition",stage:"run"});
  await app.run("crash");
  const interrupted = f.repo.operations.get(key)!;
  expect(interrupted).toMatchObject({status:"running", lease:expect.any(String)});
  expect(app.count("accepted")).toBe(1);
  expect(app.active()).toEqual([]);
  const accepted = calls(f.root).find(row => row.kind === "accepted")!;
  await app.run();
  expect(f.repo.operations.get(key)).toMatchObject({status:"done",lease:null,failures:0});
  expect(app.count("accepted")).toBe(1);
  expect(app.count("add-request")).toBe(1);
  expect(calls(f.root).some(row => row.kind === "inspect-client" && row.pid !== accepted.pid)).toBe(true);
  const after = await app.rpc("requests.get", {requestId:request.id});
  expect(after.request.available).toBe(true);
  expect(app.active()).toEqual(["movie:" + request.targetId]);
}

export async function denyAlternativeDispatch() {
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
  const queued = () => db.query("SELECT id FROM operations WHERE kind='screen_issue_diagnosis'").values();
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
  const jobs = openLibraryStore(db);
  const service = bindServices(worker, {});
  const run = (ticket: Admission) => executeOperation(db,ticket,service);
  const held = createAdmission(db, new Set())()!;
  expect(held.kind).toBe(kind);
  try {
    const binding = diagnoses(db, worker)[0];
    const before = operations(db).get(held.claim.id);
    expect(() => Reflect.apply(binding.select, undefined, [held, { receipt:held.receipt }, jobs])).toThrow("Missing worker selection");
    using tasks = spyOn(workerInvoker, "invoke");
    await expect(run({ ...held })).rejects.toThrow("Missing worker admission");
    expect(operations(db).get(held.claim.id)).toEqual(before);
    expect(calls).toEqual([]);
    expect(tasks).not.toHaveBeenCalled();
    await run(held);
    expect(operations(db).get(held.claim.id)?.status).toBe("done");
    expect(tasks).toHaveBeenCalledTimes(1);
    const [jobKind, operation, grants, input] = tasks.mock.calls[0];
    expect(() => workerInvoker.invoke(jobKind, operation, grants, input)).toThrow("Missing worker invocation");
    await expect(run(held)).rejects.toThrow("Missing worker admission");
    expect(calls).toEqual([evidence]);
  } finally {
    held.release();
  }
}
