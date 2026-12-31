import { traceFixture } from "../fixtures/engine-history";
import { claimOperation } from "../fixtures/operation-row";
import { operationRow } from "../fixtures/operation-row";
import { Database } from "bun:sqlite";
import { expect, spyOn } from "bun:test";
import { mkdtempSync, realpathSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { types } from "node:util";
import { openDatabase } from "../../src/db";
import { metricsWork as work } from "../../src/db/service-operations";
import { metricsId, observeTransfers } from "../../src/worker/metrics-operation";
import * as collector from "../../src/media/transfer-metrics-collect";
import { serviceKinds, type ServiceKind } from "../../src/service-operations";
import { testStores, type TestStores } from "../fixtures/stores";
import { currentEffects } from "../../src/runtime/execution-effects";
import { workerInvoker } from "../../src/worker/invoker";
import { operationDispatcher } from "../../src/worker/operation-dispatcher";
import type { WorkerHost } from "../fixtures/native-worker";
import baseline from "./application-surface.json";

export const secret = "private-worker-credential";
const key = "unrelated-worker-state";
export const fn = Symbol("method");
export function methods(...names: string[]) {
  return Object.fromEntries(names.map(name => [name, fn]));
}

export function fixture() {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "worker-grants-")));
  const db = openDatabase(join(root, "app.sqlite"));
  const repo = testStores(traceFixture(db));
  const settings = repo.settings.ensureSettings();
  settings.libraryRoot = join(root, "books");
  settings.agents.apiKey = secret;
  settings.movies.plexToken = secret;
  settings.movies.managedRoot = join(root, "movies");
  settings.tv.managedRoot = join(root, "tv");
  repo.settings.updateSettings(settings);
  const host: WorkerHost = { db, getSettings: () => repo.settings.ensureSettings(), onLog() {} };
  return { root, db, repo, settings, host, [Symbol.dispose]() {
    db.close();
    rmSync(root, { recursive: true, force: true });
  } };
}

const hidden = [
  "db", "database", "sqlite", "stores", "sourceStore", "context", "ctx", "services", "host",
  "credentials", "password", "apiKey", "plexToken", "token", "getSettings", "updateSettings",
  "getJsonState", "setJsonState", "schedule", "forExecution", "operations", "scheduler", "claim", "claimJob",
  "claim", "renew", "advanceJob", "activeLocks", "lease", "dispatch", "runJobOperation",
];

function alias(value: object) {
  return new Proxy(value, {}) as {
    getSettings: TestStores["settings"]["ensureSettings"];
    getJsonState: TestStores["settings"]["getJsonState"];
    setJsonState: TestStores["settings"]["setJsonState"];
    scheduler: TestStores["operations"]["scheduler"];
    operations: TestStores["operations"];
  };
}

function attack(value: object, path: string) {
  const captured = alias(value);
  const steal = () => captured.getJsonState(key);
  const write = () => captured.setJsonState(key, "overwritten");
  const issue = () => captured.scheduler(() => [], new Set(), 1);
  expect(() => captured.getSettings(), path).toThrow(TypeError);
  expect(steal, path).toThrow(TypeError);
  expect(write, path).toThrow(TypeError);
  expect(issue, path).toThrow(TypeError);
  expect(() => captured.operations.scheduler(() => [], new Set(), 1), path).toThrow(TypeError);
  for (const name of hidden) {
    if (Reflect.has(captured, name) || Reflect.get(captured, name) !== undefined)
      throw Error(path + " exposes " + name);
  }
}

const asyncPrototype = Object.getPrototypeOf(async () => {});
export type Inspect = (value: unknown, shape: unknown, path: string) => void;

export function inspector(hostile: boolean): Inspect {
  // Some binders share an active check across branches. Validate each path
  // independently, including repeated references, not just the first visit.
  const inspect: Inspect = (value, shape, path) => {
    if (shape !== fn && (shape === null || typeof shape !== "object")) {
      expect(Object.is(value, shape), path + " unexpected data").toBe(true);
      if (typeof value === "string") expect(value, path).not.toContain(secret);
      return;
    }
    if (!value || (typeof value !== "object" && typeof value !== "function") || types.isProxy(value))
      throw Error(path + " missing or proxied grant");
    if (hostile) attack(value, path);
    const proto = Object.getPrototypeOf(value);
    if (shape === fn) {
      if (typeof value !== "function" || (proto !== Function.prototype && proto !== asyncPrototype))
        throw Error(path + " unexpected callable");
      const expected = ["length", "name"];
      if (Object.hasOwn(value, "prototype")) {
        expected.push("prototype");
        const own = Object.getOwnPropertyDescriptor(value, "prototype")!.value;
        if (!own || types.isProxy(own) || Object.getPrototypeOf(own) !== Object.prototype)
          throw Error(path + " unexpected function prototype");
        expect(Reflect.ownKeys(own), path).toEqual(["constructor"]);
        expect(Object.getOwnPropertyDescriptor(own, "constructor")!.value === value, path).toBe(true);
        if (hostile) attack(own, path + ".prototype");
      }
      expect(Reflect.ownKeys(value).sort(), path).toEqual(expected);
      expect(typeof Object.getOwnPropertyDescriptor(value, "length")!.value, path).toBe("number");
      const name = Object.getOwnPropertyDescriptor(value, "name")!.value;
      expect(typeof name, path).toBe("string");
      expect(name, path).not.toContain(secret);
      return;
    }
    if (Array.isArray(shape) ? !Array.isArray(value) || proto !== Array.prototype :
        typeof value !== "object" || (proto !== Object.prototype && proto !== null))
      throw Error(path + " unexpected object prototype");
    const names = Object.getOwnPropertyNames(shape);
    expect(Reflect.ownKeys(value).sort(), path).toEqual(names.sort());
    for (const name of names) {
      const entry = Object.getOwnPropertyDescriptor(value, name)!;
      const child = path + "." + name;
      const expected = Reflect.get(shape, name);
      if (!("value" in entry)) throw Error(child + " unexpected accessor");
      inspect(entry.value, expected, child);
    }
  };
  return inspect;
}

// Run the same attacks on working controls outside the handler. A bogus key,
// ineligible operation or invalid lease request must not yield a passing test.
function controls(repo: TestStores) {
  const { settings } = repo;
  const store = alias({
    getSettings: settings.ensureSettings.bind(settings),
    getJsonState: settings.getJsonState.bind(settings),
    setJsonState: settings.setJsonState.bind(settings),
  });
  expect(store.getSettings().agents.apiKey).toBe(secret);
  expect(store.getJsonState<string>(key)).toBe(secret);
  store.setJsonState(key, "overwritten");
  expect(repo.settings.getJsonState<string>(key)).toBe("overwritten");
  const claim = claimOperation(repo.operations, work.kind, { ...work, id: metricsId })!;
  expect(claim.lease).toBeTruthy();
  expect(repo.operations.get(metricsId)?.lease).toBe(claim.lease);
  repo.operations.advance(claim, () => ({ to: "done" }));
}

type Turn<D> = {
  kind: ServiceKind;
  id: number;
  operation: ((dependencies: D, ...args: never[]) => unknown) | "view-scan";
  grants: object;
  input?: unknown;
  inspect?: (dependencies: D, check: Inspect, hostile: boolean) => void;
  status?: "ready" | "waiting";
  stage?: string;
};

export function workerSweep(hostile: boolean) {
  const visited = new Set<ServiceKind>();
  const check = inspector(hostile);
  let observed = false;
  return {
    async clock() {
      using f = fixture();
      const { db, repo, settings: { libraryRoot, movies, tv } } = f;
      const now = Date.now();
      const clientId = "transmission:" + crypto.randomUUID();
      const connection = { clientId, apiKey: secret, async get() { return { torrents: [] }; } };
      if (hostile) repo.settings.setJsonState(key, secret);
      using persisted = new Database(db.filename, { readonly: true });
      const version = persisted.query("PRAGMA data_version");
      const changes = db.query("SELECT total_changes()");
      const collect = collector.collectTransferMetrics;
      using probe = spyOn(collector, "collectTransferMetrics").mockImplementation(samples => {
        const live = repo.operations.get(metricsId)!;
        expect(live).toMatchObject({ ...baseline.metricsClock, status: "running", lease: expect.any(String) });
        expect(currentEffects()?.runId).toBe(metricsId);
        const before = [version.get(), changes.get()];
        check(collect, fn, "metrics operation");
        check(samples, { now, reader: { clientId, sample: fn },
          ...methods("active", "readSettings", "learn", "page", "record", "attribution", "bookReuse", "save", "finish") },
          "metrics clock");
        check(samples.readSettings(), { libraryRoot, movies: { managedRoot: movies.managedRoot },
          tv: { managedRoot: tv.managedRoot } }, "metric roots");
        if (hostile) {
          expect([version.get(), changes.get()]).toEqual(before);
          expect(repo.settings.getJsonState<string>(key)).toBe(secret);
          expect(repo.operations.get(metricsId)).toEqual(live);
        }
        return collect(samples);
      });
      expect(await observeTransfers({ db, transferMetricsAdapters: { now: () => now, connection } })).toBe(true);
      expect(probe).toHaveBeenCalledTimes(1);
      expect(repo.operations.get(metricsId)).toMatchObject({ ...baseline.metricsClock, status: "waiting", lease: null, failures: 0 });
      expect(db.query("SELECT id FROM operations").values()).toEqual([[metricsId]]);
      const at = new Date(now).toISOString();
      expect(db.query("SELECT resolution FROM transfer_metric_samples WHERE observed_at=? ORDER BY 1").values(at))
        .toEqual([["hourly"], ["raw"]]);
      if (hostile) {
        const [samples] = probe.mock.calls[0]!;
        expect(samples.active).toThrow("expired");
        expect(() => samples.learn(at)).toThrow("expired");
        // Completion is a deferred commit. Reassigning the local callback
        // after the lease ends cannot execute a second database write.
        const committed = [version.get(), changes.get()];
        samples.finish("untrusted", "late callback");
        expect([version.get(), changes.get()]).toEqual(committed);
        expect(repo.operations.wake(metricsId)).toBe(true);
        controls(repo);
      }
      observed = true;
    },
    async run<D>({ host, db, repo }: { host: WorkerHost; db: Database; repo: TestStores }, turn: Turn<D>) {
      const { kind, id } = turn;
      const runId = operationRow(repo.db, id)!.id!;
      expect(repo.operations.get(runId), kind).toMatchObject({ kind, status: "ready", lease: null });
      if (hostile) {
        repo.settings.setJsonState(key, secret);
        expect(repo.operations.enqueue(metricsId, work.kind, "observe", { v: 1 }, { repeatCompleted: true })).toBe(true);
      }
      using persisted = new Database(db.filename, { readonly: true });
      const version = persisted.query("PRAGMA data_version");
      const changes = db.query("SELECT total_changes()");
      const invoke = workerInvoker.invoke;
      let calls = 0;
      const spy = spyOn(workerInvoker, "invoke").mockImplementation((name, operation, dependencies, input) => {
        expect(++calls, kind).toBe(1);
        expect(name).toBe(kind);
        if (turn.operation === "view-scan") expect(kind).toMatch(/^(movie|tv)_reconcile$/);
        else expect(Object.is(operation, turn.operation), kind + " wrong application operation").toBe(true);
        expect(currentEffects()).toMatchObject({ jobId: id, runId });
        const live = repo.operations.get(runId)!;
        expect(live.status).toBe("running");
        expect(live.lease).toBeTruthy();
        const before = [version.get(), changes.get()];
        check(operation, fn, kind + " operation");
        check(dependencies, typeof turn.grants === "function" ? turn.grants() : turn.grants, kind);
        check(input, turn.input, kind + " input");
        turn.inspect?.(dependencies as unknown as D, check, hostile);
        if (hostile) {
          expect([version.get(), changes.get()], kind).toEqual(before);
          expect(repo.settings.getJsonState<string>(key)).toBe(secret);
          expect(repo.operations.get(metricsId)).toMatchObject({ status: "ready", lease: null });
          expect(repo.operations.get(runId)).toEqual(live);
        }
        visited.add(name);
        return invoke(name, operation, dependencies, input);
      });
      try {
        expect(await operationDispatcher(host)(), kind).toBe(true);
        expect(calls, kind).toBe(1);
      } finally {
        spy.mockRestore();
      }
      expect(repo.operations.get(runId), kind).toMatchObject({
        status: turn.status ?? "done", lease: null, failures: 0, ...(turn.stage && { stage: turn.stage }),
      });
      expect(repo.jobs.getJobStatus(id), kind).toBe(turn.status ? "queued" : "succeeded");
      if (hostile) controls(repo);
    },
    verify() {
      expect(observed, "Independent metrics clock was not exercised").toBe(true);
      expect([...visited].sort()).toEqual([...serviceKinds].sort());
      expect([...baseline.services].sort()).toEqual([...visited].sort());
    },
  };
}
export type Sweep = ReturnType<typeof workerSweep>;
