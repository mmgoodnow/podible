import assert from "node:assert/strict";

type Graph = Map<string, Set<string>>;
const selector = "packages/operations/scheduler.ts";
const store = "packages/operations/store.ts";
const queue = "src/runtime/persistence/lifecycle-operations.ts";
const snapshot = "src/db/operation-schedule.ts";
const sqlite = "src/db/operations.ts";
const admission = "src/worker/operation-admission.ts";
const dispatcher = "src/worker/operation-dispatcher.ts";
const metrics = "src/worker/metrics-operation.ts";
const binding = "src/worker/bindings/lifecycle.ts";
const invoker = "src/worker/invoker.ts";
const driver = "src/worker/lifecycle/driver.ts";
const required = new Map([
  [store, [selector]], [sqlite, [snapshot]], [dispatcher, [admission, invoker, binding]], [binding, [driver, queue]],
  [admission, [snapshot, queue]], [metrics, [admission]],
]);
const ownership = new Map([
  [selector, [store]], [snapshot, [admission, sqlite]], [queue, [binding, admission]],
  [binding, [dispatcher]], [driver, [binding]], ["src/db/operation-upgrade.ts", ["src/db.ts"]],
]);

// A raw claim remains useful in a store test. Worker paths, including timers,
// must enter the same scheduler and use its reservation until I/O settles.
export function schedulingViolations(files: Map<string, string>, graph: {edges: Graph; runtime: Graph}) {
  const errors: string[] = [];
  const js = new Bun.Transpiler({loader:"ts",target:"bun"});
  for (const [file, deps] of required) for (const dep of deps)
    if (!graph.runtime.get(file)?.has(dep)) errors.push(file + " missing scheduler dependency " + dep);
  for (const [file, deps] of graph.runtime) for (const dep of deps)
    if (ownership.has(dep) && !ownership.get(dep)!.includes(file)) errors.push(file + " bypasses scheduling via " + dep);
  for (const dep of graph.edges.get(selector) ?? [])
    if (dep !== store) errors.push("Scheduler imports " + dep);

  const code = (file: string) => js.transformSync(files.get(file) ?? "");
  for (const [file, pattern] of [
    [store, /new Scheduler\s*\(/g], [store, /\.scheduler\s*\(/g],
    [admission, /\.scheduler\s*\(/g], [admission, /\.claim\s*\(/g],
    [dispatcher, /\bcreateWorkerAdmission\s*\(/g], [dispatcher, /\bbindLifecycle\s*\(/g],
    [dispatcher, /\bbindServices\s*\(/g], [binding, /\.yieldToReady\s*\(/g],
    [dispatcher, /\bawait executeOperation\s*\(/g], [metrics, /\bexecuteOperation\s*\(/g],
    [metrics, /\bclaimObservation\s*\(/g],
  ] as const) {
    if (code(file).match(pattern)?.length !== 1) errors.push(file + " expected one scheduling step matching " + pattern);
  }
  // The promise returned by the effect gateway must settle (including its
  // receipt transaction) before the worker can release its operation.
  // Bun may inline a single-use local into the comparison.
  const execution = code(driver).replace(
    /\b(?:const|let)\s+([\w$]+)\s*=\s*await\s+([\w$]+)\s*;\s*if\s*\(\s*\1\s*===/g, "if (await $2 ===");
  const effect = /\b(?:const|let)\s+([\w$]+)\s*=\s*runEffect\s*\(/.exec(execution);
  const handoff = /\bif\s*\(\s*await\s+([\w$]+)\s*===\s*["']read["']\s*&&\s*[\w$]+\(\)\s*\)\s*\{?\s*return\s*\{\s*to:\s*["']yielded["']/.exec(execution);
  if (!effect || !handoff || handoff[1] !== effect[1] || effect.index >= handoff.index)
    errors.push("Lifecycle driver must yield after a committed passive receipt");
  if (/\b(?:kind|family|media|acquisition|reuse|job|catalog|book|tv|movie|audio|ebook|seed|transfer)\b|\.startsWith\s*\(/i.test(code(selector)))
    errors.push("The scheduler interprets workload identity");
  if (/\b(?:family|adapter|acquisition|reuse|jobPolicy|jobResources|servicePolicy|observeDisk|acquisitionQueue)\b/.test(code(dispatcher)))
    errors.push("Dispatcher makes workload decisions");
  const retired = new Set([
    "src/db/job-store.ts", "src/db/operation-jobs.ts", "src/db/job-records.ts", "src/db/execution-link.ts",
    "src/runtime/persistence/jobs.ts", "src/worker/job-connection.ts", "src/worker/job-operation.ts",
  ]);
  for (const [file, source] of files) {
    // The upgrade is the only code allowed to read or drop the previous schema.
    // Public jobs.* calls and historical type names remain valid wire contracts.
    const checked = file === "src/db/lifecycle/installation.ts"
      ? source.replace(/tables\.has\("(?:jobs|job_executions|job_commands)"\)/g, "") : source;
    if (retired.has(file) || /\b(?:bindScheduledJobs|bindJobRunner|runJob|JobStore|jobPolicy|createJob|enqueueExecution)\b/.test(source) ||
        (file !== "src/db/operation-upgrade.ts" &&
          /\b(?:job_executions|job_commands)\b|\b(?:from|join|into|update|table|view|references)\s+(?:if\s+(?:not\s+)?exists\s+)?["'\[]?jobs\b/i.test(checked)))
      errors.push(file + " reintroduces the job execution path");
    if (file === "src/runtime/persistence/acquisition-queue.ts" || file === "packages/operations/admission.ts")
      errors.push("Retired scheduler " + file);
    if (file.endsWith(".sql") || !/claim|[Ss]cheduler|[Aa]dmission|[Rr]eservations|[Ll]ifecycle|yieldToReady|dueJobs|firstDue|runningAtOffset|bindServices|executeOperation|acquisitionQueue/.test(source)) continue;
    const text = code(file);
    if (/\b(?:FairAdmission|Reservations|claimJob|dueJobs|firstDue|runningAtOffset|preferLifecycle|acquisitionQueue|createAdmission)\b/.test(text) ||
        (file !== store && /\bnew Scheduler\b/.test(text)) ||
        (![admission, store].includes(file) && /(?:\.scheduler\s*\(|\[\s*["']scheduler["']\s*\])/.test(text)) ||
        (![metrics, admission].includes(file) && /\bclaimObservation\b/.test(text)) ||
        (![dispatcher, metrics].includes(file) && /\bexecuteOperation\b/.test(text)) ||
        (![admission, dispatcher].includes(file) && /\bcreateWorkerAdmission\b/.test(text)) ||
        (![binding, dispatcher].includes(file) && /\bbindLifecycle\b/.test(text)) ||
        (![invoker, dispatcher].includes(file) && /\bbindServices\b/.test(text)) ||
        (![selector, admission, binding, driver].includes(file) && /\byieldToReady\b/.test(text)))
      errors.push(file + " uses an unauthorized scheduling path");
    // Other domains have claim methods too (outbox, file ownership). Check
    // operation consumers as well as direct calls and aliases on the worker.
    if ([store, admission].includes(file)) continue;
    const direct = /(?:\.claim|\[\s*["']claim["']\s*\])\s*(?:\(|\.bind\b)|\{\s*claim\s*:\s*\w+\s*\}\s*=/.test(text);
    if (direct && (file.startsWith("src/worker/") || [queue, snapshot].includes(file) ||
        /\b(?:ops|scheduler|OperationStore|queue)\b|\boperations\s*[.(\[]|\/operations["\x27]/.test(text)))
      errors.push(file + " claims an operation directly");
  }
  return errors;
}

export function checkSchedulingControls() {
  const runtime: Graph = new Map([...required].map(([file,deps]) => [file,new Set(deps)]));
  const graph = {edges:runtime,runtime};
  const files = new Map([
    [selector,"export class Scheduler { claim() {} }"],
    [store,"export function create() { return new Scheduler(storage) } export function one() { return this.scheduler(read) }"],
    [admission,"export function poll() { return ops.scheduler(read, locks, 8).claim() }"],
    [dispatcher,"export async function start() { await executeOperation(db, ticket, run); return [createWorkerAdmission(), bindLifecycle(), bindServices()] }"],
    [metrics,"export function observe(db) { return executeOperation(db, claimObservation(db), run) }"],
    [binding,"export function run(a) { return a.yieldToReady() }"],
    [driver,'export async function drive() { const observed = runEffect(); if (!observed) return; const result = await observed; if (result === "read" && giveWay()) return {to:"yielded"} }'],
  ]);
  assert.deepEqual(schedulingViolations(files, graph), []);
  const renamed = files.get(driver)!.replaceAll("observed", "action").replaceAll("result", "boundary");
  assert.deepEqual(schedulingViolations(new Map(files).set(driver, renamed), graph), []);
  const side = "src/media/alternate.ts";
  for (const [file, bad] of [
    [selector,'if (row.kind === "acquisition") prefer(row)'], [selector,'if (id.startsWith("reuse:")) returnEarly()'],
    [store,"rows.firstDue(kind)"], [sqlite,"rows.runningAtOffset(kind, 3)"],
    [side,"operations.claim(kind, lease)"], [queue,"ops.claimJob(kind)"], [side,"ops.claim(kind, lease)"], [side,'ops["claim"](kind, lease)'],
    [side,"const {claim: steal} = operations(db); steal(kind, lease)"], [side,"ops.scheduler(data).claim()"],
    [side,"bindServices(host, options)"], [side,"executeOperation(db, ticket, run)"],
    [side,"runJob(input)"], [invoker,"bindScheduledJobs(host)"], [side,"store.createJob(input)"],
    ["src/db/schema.sql","CREATE TABLE IF NOT EXISTS jobs(id INTEGER)"], [side,'db.run("INSERT INTO job_executions VALUES (?, ?)")'],
    [side,"bindLifecycle(host, options)"], [dispatcher,"queue.claim()"], [dispatcher,"new FairAdmission(kinds)"],
    [driver,renamed.replace('"read"', '"atomic"')],
    [side,"claimObservation(db)"], [side,"bindJobRunner(host)"], [side,"createAdmission(db, locks)"],
    [driver,'export async function drive() { const observed = runEffect(); if (!observed) return; if (giveWay()) return {to:"yielded"}; await observed; }'],
    [driver,'export async function drive() { const result = runEffect(); if (!result) return; if (await unrelated === "read" && giveWay()) return {to:"yielded"}; }'],
  ]) {
    const broken = new Map(files).set(file, file === driver ? bad : (files.get(file) ?? "") + "\n" + bad);
    assert(schedulingViolations(broken, graph).length, "Missed scheduling bypass " + bad);
  }
  for (const [from,to] of [[side,driver],[side,"src/db/operation-upgrade.ts"],[side,selector],[selector,"src/media/adapter.ts"]]) {
    const edges = new Map(runtime).set(from,new Set([to]));
    assert(schedulingViolations(files,{edges,runtime:edges}).length, from + " -> " + to);
  }
  for (const file of required.keys())
    assert(schedulingViolations(files,{edges:runtime,runtime:new Map(runtime).set(file,new Set())}).length,
      "A type-only import hid a missing scheduler connection in " + file);
}
