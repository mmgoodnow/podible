import { expect, test } from "bun:test";
import { execFileSync } from "node:child_process";
import { appendFileSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { applicationGraph, applicationViolations, cyclicFiles, reachable } from "../../scripts/history/application-boundaries";
import { isolatedApplication, writeModules } from "./application-imports";
import { denyAlternativeDispatch, dispatchAndRecover } from "./application-dispatch";
import { serveMixed, restartMixed } from "./application-mixed";

test("A6.3 serve mixed family work through the normal application together", serveMixed, 30_000);

test("A6.3 restart mixed work during withdrawal and cleanup without loss duplication or leaks", restartMixed, 30_000);

test("A6.1 dispatch and recover without repository access shims or the worker proxy", dispatchAndRecover, 30_000);

test("A6.1 reject renamed shims direct handler bypasses and alternate dispatch", denyAlternativeDispatch, 30_000);

// The child has no inherited credentials, listener, or external transport.
// Seed on another connection/process so setup cannot warm the loader cache.
const seed = `
  import { openDatabase } from "./src/db";
  import { openLibraryStore } from "./src/runtime/persistence/operations";
  import { CURRENT_OPENLIBRARY_METADATA_VERSION } from "./src/library/hydration";
  const db = openDatabase(process.env.CONFIG_DIR + "/podible.sqlite");
  const job = openLibraryStore(db).schedule({ type: "metadata_hydration",
    payload: { targetVersion: CURRENT_OPENLIBRARY_METADATA_VERSION } });
  db.close();
  console.log(job.id);
`;

const preload = String.raw`
  import { appendFileSync, readFileSync } from "node:fs";
  import { relative } from "node:path";
  const threads = require("node:worker_threads");
  const { isMainThread } = threads;
  // Bun's --preload is not inherited by node:worker_threads.
  if (isMainThread) threads.Worker = class extends threads.Worker {
    constructor(url, options) { super(url, { ...options, preload: import.meta.path }); }
  };
  const trace = isMainThread ? "server.trace" : "worker.trace";
  const record = file => appendFileSync(trace, file + "\n");
  globalThis.fetch = () => { record("unexpected network"); throw Error("Unexpected network"); };
  Bun.serve = options => ({ port: 0, fetch: options.fetch, stop() {} });
  const expected = new Map();
  globalThis.observeOperation = (name, fn) => { expected.set(name, fn); };
  globalThis.observeInvoker = invoker => {
    const invoke = invoker.invoke;
    invoker.invoke = function(name, operation, ...args) {
      if (typeof operation === "function" && operation === expected.get(name)) record("invoke:" + name);
      return invoke.call(this, name, operation, ...args);
    };
  };
  const observers = new Map([
    ["src/application/auth.ts", "observeOperation('help', describeMethods)"],
    ["src/runtime/rpc/invoker.ts", "observeInvoker(rpcInvoker)"],
    ["src/worker/metadata-hydration.ts", "observeOperation('metadata_hydration', processMetadataHydrationJob)"],
    ["src/worker/invoker.ts", "observeInvoker(workerInvoker)"],
  ]);
  Bun.plugin({
    name: "startup-paths",
    setup(build) {
      const root = process.cwd().replace(/[^\w/]/g, "\\$&");
      build.onLoad({ filter: new RegExp("^" + root + "/(?!.*node_modules/).*\\.[cm]?[jt]sx?$") }, ({ path }) => {
        const file = relative(process.cwd(), path);
        record(file);
        const observer = observers.get(file);
        const contents = readFileSync(path, "utf8") + (observer ? "\n;globalThis." + observer : "");
        return { loader: file.endsWith("x") ? "tsx" : "ts", contents };
      });
    },
  });
`;

const start = `
  import { Database } from "bun:sqlite";
  import { startServer } from "./server";
  const server = await startServer();
  const response = await server.fetch(new Request("http://local/rpc", { method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ jsonrpc: "2.0", id: 7, method: "help", params: {} }) }));
  const { id, result } = await response.json();
  const db = new Database(process.env.CONFIG_DIR + "/podible.sqlite", { readonly: true });
  const status = db.query("SELECT o.status FROM operations o WHERE o.receipt=? AND o.kind='metadata_hydration'");
  const until = Date.now() + 5000;
  while (status.get(process.env.JOB)?.status !== "done" && Date.now() < until) await Bun.sleep(25);
  await Bun.write("receipt.json", JSON.stringify({ status: response.status, id,
    method: result?.methods?.find(m => m.name === "auth.me"), job: status.get(process.env.JOB)?.status }));
  db.close();
  process.emit("SIGTERM");
`;

function observeStartup(root: string) {
  const env = { HOME: root, TMPDIR: root, CONFIG_DIR: join(root, "config"), PORT: "0" };
  const run = (code: string, job?: string) => execFileSync(process.execPath, [
    "--no-install", "--no-env-file", ...(job ? ["--preload", "./observe.ts"] : []), "-e", code,
  ], { cwd: root, env: { ...env, JOB: job }, timeout: 20_000, encoding: "utf8", killSignal: "SIGKILL" });
  writeModules(root, { "observe.ts": preload });
  const job = run(seed).trim();
  expect(job).toMatch(/^\d+$/);
  run(start, job);
  const read = (path: string) => readFileSync(join(root, path), "utf8");
  expect(JSON.parse(read("receipt.json"))).toMatchObject({
    status: 200, id: 7, method: { name: "auth.me", auth: "user", readOnly: true }, job: "done",
  });
  function trace(role: string, invocation: string) {
    const seen = read(role + ".trace").trim().split("\n");
    expect(seen.filter(file => file.startsWith("invoke:"))).toEqual(["invoke:" + invocation]);
    expect(seen).not.toContain("unexpected network");
    return seen.filter(file => !file.startsWith("invoke:"));
  }
  return { server: trace("server", "help"), worker: trace("worker", "metadata_hydration") };
}

test("A6.2 verify production startup paths against the enforced import graph", () => {
  isolatedApplication(root => {
    const graph = applicationGraph(root);
    const trace = observeStartup(root);
    for (const [role, entry, required] of [
      ["server", "server.ts", ["src/http.ts", "src/runtime/rpc/dispatch.ts", "src/runtime/rpc/auth.ts", "src/application/auth.ts"]],
      ["worker", "src/runtime/worker-entry.ts", ["src/runtime/worker-bootstrap.ts", "src/worker/operation-dispatcher.ts",
        "src/worker/operation-admission.ts", "src/worker/bindings/library.ts", "src/worker/metadata-hydration.ts",
        "src/worker/bindings/lifecycle.ts", "src/worker/lifecycle/driver.ts", "src/worker/lifecycle/host.ts",
        "src/runtime/persistence/engine-library.ts", "src/runtime/persistence/engine-ordered-output.ts"]],
    ] as const) {
      const seen = trace[role];
      const paths = reachable(graph.runtime, [entry]);
      for (const file of [entry, ...required]) expect(seen).toContain(file);
      expect(seen.filter(file => !paths.has(file))).toEqual([]);
    }
    expect(applicationViolations(graph)).toEqual([]);
  }, true);
}, 45_000);

test("A6.2 catch disguised forbidden edges even at unchanged cycle counts", () => {
  isolatedApplication(root => {
    const config = Bun.JSONC.parse(readFileSync(join(root, "tsconfig.json"), "utf8")) as {
      compilerOptions: { paths?: Record<string, string[]> };
    };
    config.compilerOptions.paths = { ...config.compilerOptions.paths, "facets/*": ["./bridges/*"] };
    writeModules(root, { "tsconfig.json": JSON.stringify(config) });
    const clean = applicationGraph(root);
    expect(applicationViolations(clean)).toEqual([]);

    // Cross to the *other* host, not back to our own importer. None of
    // these edges needs to close a cycle to break dependency inversion.
    appendFileSync(join(root, "src/application/auth.ts"), '\nexport type { Token } from "facets/session";\n');
    appendFileSync(join(root, "src/application/periodic.ts"), '\nexport type Source = typeof import("facets/status").open;\n');
    appendFileSync(join(root, "src/worker/metadata-hydration.ts"), '\nimport { load } from "facets/view"; await load();\n');
    appendFileSync(join(root, "src/worker/acquisition.ts"), '\nexport { info } from "facets/help";\n');
    writeModules(root, {
      "bridges/session.ts": 'export type { Ticket as Token } from "./state";',
      "bridges/state.ts": 'export type { Admission as Ticket } from "../src/worker/operation-admission";',
      "bridges/status.ts": 'export { openLibraryStore as open } from "../src/runtime/persistence/operations";',
      "bridges/view.ts": 'export const load = () => import("facets/lazy");',
      "bridges/lazy.ts": 'export { createRpcDispatcher as use } from "../src/runtime/rpc/dispatch";',
      "bridges/help.ts": 'export { helpMethod as info } from "../src/rpc/auth-router";',
    });
    const changed = applicationGraph(root);
    for (const kind of ["edges", "runtime"] as const)
      expect(cyclicFiles(changed[kind])).toEqual(cyclicFiles(clean[kind]));
    const errors = applicationViolations(changed);
    expect(errors).toContain("src/application/auth.ts -> bridges/session.ts -> bridges/state.ts -> src/worker/operation-admission.ts");
    expect(errors).toContain("src/application/periodic.ts -> bridges/status.ts -> src/runtime/persistence/operations.ts");
    expect(errors).toContain("src/worker/acquisition.ts -> bridges/help.ts -> src/rpc/auth-router.ts");
    expect(errors).toContain("src/worker/metadata-hydration.ts -> bridges/view.ts -> bridges/lazy.ts -> src/runtime/rpc/dispatch.ts");

    const trace = observeStartup(root);
    const worker = "src/runtime/worker-entry.ts";
    const before = reachable(clean.runtime, [worker]), after = reachable(changed.runtime, [worker]);
    for (const path of ["bridges/view.ts", "bridges/lazy.ts", "src/runtime/rpc/dispatch.ts"]) {
      expect(before.has(path)).toBe(false);
      expect(after.has(path)).toBe(true);
      expect(trace.worker).toContain(path);
    }
    for (const path of ["bridges/session.ts", "bridges/state.ts", "bridges/status.ts"]) {
      expect(reachable(changed.runtime, ["server.ts", worker]).has(path)).toBe(false);
      expect([...trace.server, ...trace.worker]).not.toContain(path);
    }
  }, true);
}, 45_000);
