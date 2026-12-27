import { expect, test } from "bun:test";
import { rejects } from "node:assert/strict";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { applicationMetrics } from "./application-metrics";

async function measure(files: Record<string, string>) {
  const root = mkdtempSync(join(tmpdir(), "application-metrics-test-"));
  try {
    for (const [file, source] of Object.entries(files)) {
      mkdirSync(dirname(join(root, file)), { recursive: true });
      writeFileSync(join(root, file), source);
    }
    if (files["packages/shared/package.json"]) {
      mkdirSync(join(root, "node_modules/@podible"), { recursive: true });
      symlinkSync(join(root, "packages/shared"), join(root, "node_modules/@podible/shared"));
    }
    return await applicationMetrics(root);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

test("counts current service policies independently of receipt names and historical policies", async () => {
  const historical = { "src/job-types.ts": "export const jobPolicy = { obsolete: {} };" };
  const registry = "src/service-operations.ts";
  const result = await measure({ ...historical, [registry]: "export const servicePolicy = { sync: {}, inspect: {} };" });
  expect(result.workerKinds).toBe(2);
  await rejects(measure({ ...historical, [registry]: "const servicePolicy = { ...other }" }), /servicePolicy/);
});

test("counts RPC expressions and top-level jobPolicy keys without running sources", async () => {
  expect(await measure({
    "src/job-types.ts": [
      '// const jobPolicy = { fake: job() };',
      'const other = { wrong: job() }; throw Error("never execute");',
      'export const jobPolicy = ({ import: job({ nested: job() }), "two": other, ["third"]: {} } as const);',
    ].join("\n"),
    "src/rpc/framework.ts": 'function defineMethod<T>(item: T) { return item; }',
    "src/rpc/route.ts": [
      'declare function defineMethod(value: unknown): unknown;',
      'interface Other { defineMethod(): void }',
      'const text = "defineMethod(ctx.repo)"; // defineMethod(ctx.repo)',
      'const pattern = /defineMethod(ctx.repo)/; /* ctx.repo */',
      'other.defineMethod(other.ctx.repo); use(ctx.repository, context.repo);',
      'defineMethod /* note */ <T>(ctx /* comment */ .repo);',
      'defineMethod({ handler: () => [ctx?.repo, ctx["repo"], (ctx!).repo] });',
    ].join("\n"),
    "src/rpc/route.test.ts": 'defineMethod(ctx.repo);',
    "src/rpc/__tests__/route.ts": 'defineMethod(ctx.repo);',
    "src/worker/other.ts": 'defineMethod(ctx.repo);',
  })).toEqual({ rpcMethods: 2, rpcRepoRefs: 4, workerKinds: 3, storeConsumers: 0, repoConsumers: 0,
    rpcCycle: 0, workerCycle: 0, cyclicModules: 0, runtimeCyclicModules: 0 });
});

test("counts resolved direct consumers once and separates type-inclusive and runtime components", async () => {
  expect(await measure({
    "src/job-types.ts": 'export const jobPolicy = {};',
    "src/runtime/store-ports.ts": 'export type Store = {};',
    "src/repo.ts": 'export class Repo {}',
    "server.ts": 'import "./src/repo"; void import("./src/repo.js");',
    "dev.ts": 'export type { Repo } from "./src/repo.js";',
    "src/movies/repo.ts": 'export class Repo {}',
    "src/consumer.ts": 'import "./movies/repo"; import "../server";',
    "src/consumer.spec.ts": 'import "./repo";',
    // Four files across a workspace, closed only by the erased re-export.
    "src/rpc.ts": 'import "./rpc/router"; export type Router = {};',
    "src/rpc/router.ts": 'import "./helper";',
    "src/rpc/helper.ts": 'import "@podible/shared";',
    "packages/shared/package.json": '{"name":"@podible/shared","exports":"./index.ts"}',
    "packages/shared/index.ts": 'export type { Router } from "../../src/rpc.js";',
    "src/rpc/self.ts": 'import "./self";',
    // Two overlapping cycles share the dispatcher; only the inner pair survives.
    "src/worker.ts": 'import "./worker/dispatcher"; export type Worker = {};',
    "src/worker/dispatcher.ts": 'type W = import("../worker").Worker; require("./run");',
    "src/worker/run.ts": 'import "./dispatcher"; export type { Store } from "../runtime/store-ports";',
    "web/src/main.tsx": 'import "./page"; import type { Store } from "../../src/runtime/store-ports.js";' +
      'export type { Store } from "../../src/runtime/store-ports";',
    "web/src/page.tsx": 'void import("./main"); export const page = <div/>;',
    "web/dist/bundle.js": 'import "./bundle";',
  })).toEqual({ rpcMethods: 0, rpcRepoRefs: 0, workerKinds: 0, storeConsumers: 2, repoConsumers: 2,
    rpcCycle: 4, workerCycle: 3, cyclicModules: 10, runtimeCyclicModules: 5 });
});

test("a missing or dynamic policy is not a measured zero", async () => {
  await rejects(measure({ "src/job-types.ts": "export const other = {};" }), /jobPolicy/);
  await rejects(measure({ "src/job-types.ts": "const jobPolicy = { ...other };" }), /jobPolicy/);
});

test("a revision cannot invoke Bun macros during graph construction", async () => {
  await rejects(measure({
    "src/job-types.ts": 'const jobPolicy = {};',
    "src/entry.ts": 'import { run } from "./never" with { type: "macro" }; run();',
  }), /Macros are disabled/);
});
