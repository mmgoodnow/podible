import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { boundaries } from "./boundaries";

test("current checkout satisfies every production boundary", () => {
  const checks = boundaries(join(import.meta.dir, "../.."));
  expect(checks.map(check => check.id)).toEqual(
    Array.from({ length: 14 }, (_, i) => "BD" + String(i + 1).padStart(2, "0")),
  );
  expect(checks.filter(check => !check.pass)).toEqual([]);
}, 60_000);

function analyze(changes: Record<string, string>) {
  const root = mkdtempSync(join(tmpdir(), "boundary-test-"));
  function write(file: string, text: string) {
    mkdirSync(dirname(join(root, file)), { recursive: true });
    writeFileSync(join(root, file), text);
  }
  try {
    mkdirSync(join(root, "node_modules/@podible"), { recursive: true });
    for (const name of ["engine", "books", "movies", "tv", "shared", "application"]) {
      const dir = "packages/" + name;
      write(dir + "/package.json", JSON.stringify({
        name: "@podible/" + name, private: true, exports: { ".": "./entry.ts" },
      }));
      write(dir + "/tsconfig.json", '{"include":["*.ts"],"compilerOptions":{"skipLibCheck":true}}');
      write(dir + "/entry.ts", "export type Item = string;");
      symlinkSync(join(root, dir), join(root, "node_modules/@podible", name));
    }
    for (const [file, text] of Object.entries(changes)) write(file, text);
    return Object.fromEntries(boundaries(root).map(c => [c.id, c]));
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

test("generic contracts, cycles inside a package and the worker composition root are allowed", () => {
  const checks = analyze({
    "packages/books/entry.ts": 'export type { Item } from "@podible/shared";',
    "packages/shared/entry.ts": 'import "./other"; export type { Item } from "@podible/engine";',
    "packages/shared/other.ts": 'import "./entry";',
    "packages/engine/entry.ts": '// case "movie":\nexport type Item = { media: string };',
    "packages/application/entry.ts": 'import type { Item } from "@podible/engine"; export type Media = "tv" | "movie";',
    "src/runtime/worker-entry.ts": 'import "./worker-bootstrap";',
    "src/runtime/worker-bootstrap.ts": 'import "../worker"; import "../worker/context";',
    "src/worker.ts": 'import "./worker/context";',
    "src/worker/context.ts": 'import "../worker";',
    "src/movies/service.ts": 'import "../media/shared"; import "../media/torrent-worker"; import "@podible/movies";',
    "src/media/shared.ts": 'import "../tv/entry";',
    "src/tv/entry.ts": 'export {};',
    "src/media/torrent-worker.ts": 'export const label = "src/worker/context";',
    "src/db/types.ts": 'import type { Item } from "@podible/tv";',
  });
  expect(Object.values(checks).filter(c => !c.pass)).toEqual([]);
});

test("all production areas are fenced from worker internals, including erased and indirect edges", () => {
  const checks = analyze({
    "src/worker/context.ts": "export type Context = string;",
    "src/worker.ts": "export {};",
    "src/media/types.ts": 'import type { Context } from "../worker/context.js";',
    "src/runtime/worker-helper.ts": 'export type { Context } from "../worker/context";',
    "src/rpc/get.ts": 'type T = import("../worker/context").Context;',
    "src/db/load.ts": 'void import("../worker");',
    "src/other.ts": 'import "./config"; const ctx = require("./worker/context");',
    "src/config.ts": "export {};",
    "src/service.ts": 'import "../bridge";',
    "bridge.ts": 'export * from "./src/worker";',
    "src/require.ts": 'require("../shim");',
    "shim.ts": 'export type { Context } from "./src/worker/context";',
  });
  for (const path of ["media/types", "runtime/worker-helper", "rpc/get", "db/load", "other", "service"])
    expect(checks.BD09.detail).toContain("src/" + path + ".ts -> ");
  expect(checks.BD09.detail).toContain("bridge.ts -> src/worker.ts");
  expect(checks.BD09.detail).toContain("src/require.ts -> shim.ts -> src/worker/context.ts");
});

test("non-family packages cannot reach src or form cycles through separate entry points", () => {
  const checks = analyze({
    "packages/shared/entry.ts": 'export type { Item } from "../../src/entry";',
    "src/entry.ts": "export type Item = string;",
    "packages/shared/other.ts": 'import type { Item } from "@podible/engine";',
    "packages/engine/other.ts": 'require("../shared/entry");',
  });
  expect(checks.BD10.detail).toContain("packages/shared/entry.ts -> src/entry.ts");
  expect(checks.BD11.detail).toContain("engine -> shared -> engine");
});

test("declared package dependencies count even without a runtime import", () => {
  const checks = analyze({
    "packages/shared/package.json": '{"name":"@podible/shared","dependencies":{"@podible/application":"workspace:*"}}',
    "packages/application/package.json": '{"name":"@podible/application","private":true,"dependencies":{"@podible/shared":"workspace:*"}}',
  });
  expect(checks.BD11.pass).toBe(false);
  expect(checks.BD13.detail).toContain("@podible/shared");
});

test("application stays independently typed and cannot depend on persistence or adapters", () => {
  const checks = analyze({
    "packages/application/entry.ts": 'export type { Item } from "@podible/shared";',
    "packages/application/adapter.ts": 'export * from "../../src/runtime/capabilities";',
    "src/runtime/capabilities.ts": "export {};",
    "packages/application/io.ts": 'const db = require("bun:sqlite");',
    "packages/application/tsconfig.json": '{"files":["entry.ts"],"compilerOptions":{"skipLibCheck":true}}',
  });
  expect(checks.BD12.detail).toContain("not typechecked:");
  for (const target of ["packages/shared/entry.ts", "src/runtime/capabilities.ts", "bun:sqlite"])
    expect(checks.BD13.detail).toContain(target);
});

test("application must be private and cannot import concrete stores even through core contracts", () => {
  const checks = analyze({
    "packages/application/package.json": '{"name":"@podible/application","private":false}',
    "packages/application/entry.ts": 'export type { Store } from "@podible/engine";',
    "packages/engine/entry.ts": 'export type { Store } from "../lifecycle/store";',
    "packages/lifecycle/store.ts": "export type Store = {};",
  });
  expect(checks.BD12.detail).toContain("private");
  expect(checks.BD13.detail).toContain("packages/engine/entry.ts -> packages/lifecycle/store.ts");
});

test("family adapters and database code cannot directly import another source family", () => {
  const checks = analyze({
    "src/library/entry.ts": 'export type { Episode } from "../tv/entry.js";',
    "src/tv/entry.ts": 'export type Episode = number; void import("../movies/entry");',
    "src/movies/entry.ts": 'require("../library/entry");',
    "src/library/types.ts": 'import type { Item } from "@podible/movies";',
    "src/db/lifecycle/video-versions.ts": 'import type { Episode } from "../../tv/entry";',
    "src/db/load.ts": 'export * from "../library/entry";',
    "src/db/media.ts": 'type T = import("../media/torrent-client").Client;',
    "src/media/torrent-client.ts": "export type Client = {};",
  });
  for (const path of ["library/entry", "tv/entry", "movies/entry", "library/types", "db/lifecycle/video-versions", "db/load", "db/media"])
    expect(checks.BD14.detail).toContain("src/" + path + ".ts -> ");
});

test("type-only imports and reexports cannot tunnel through shared exports", () => {
  const checks = analyze({
    "packages/books/entry.ts": 'import type { Item } from "@podible/shared";',
    "packages/shared/entry.ts": 'export type { Item } from "../tv/entry.js";',
    "packages/movies/entry.ts": 'type D = import("../shared/db").D;',
    "packages/shared/db.ts": 'export type { Database as D } from "bun:sqlite";',
    "packages/engine/entry.ts": 'export type { Item } from "@podible/shared";',
  });
  expect(checks.BD02.detail).toContain("packages/shared/entry.ts -> packages/tv/entry.ts");
  expect(checks.BD04.detail).toContain("packages/shared/db.ts -> bun:sqlite");
  expect(checks.BD07.detail).toContain("packages/tv/entry.ts");
});

test("worker, client control and application paths are forbidden even through adapters", () => {
  const checks = analyze({
    "packages/books/entry.ts": 'import "../shared/work";',
    "packages/shared/work.ts": 'import "../../src/worker";',
    "src/worker.ts": "export {};",
    "packages/tv/entry.ts": 'import("../shared/adapter");',
    "packages/shared/adapter.ts": 'import "../../src/media/torrent-client";',
    "src/media/torrent-client.ts": "export {};",
    "packages/engine/entry.ts": 'import "../../src/config"; switch (kind) { case "movie": break; }',
    "src/config.ts": "export {};",
  });
  expect(checks.BD02.detail).toContain("packages/shared/work.ts -> src/worker.ts");
  expect(checks.BD06.detail).toContain("src/media/torrent-client.ts");
  expect(checks.BD07.detail).toContain("src/config.ts");
  expect(checks.BD08.detail).toContain("movie");
});

test("require calls cannot hide client control behind a shared module", () => {
  const checks = analyze({
    "packages/tv/entry.ts": 'const adapter = require("../shared/adapter");',
    "packages/shared/adapter.ts": 'const client = require("../../src/rtorrent");',
    "src/rtorrent.ts": "export {};",
    "packages/engine/entry.ts": "const select = (x: string) => x === 'audiobook';",
  });
  expect(checks.BD06.detail).toContain("packages/shared/adapter.ts -> src/rtorrent.ts");
  expect(checks.BD08.detail).toContain("audiobook");
});

test("private manifests and independent typechecks cannot be replaced with empty configs", () => {
  const checks = analyze({
    "packages/books/package.json": '{"name":"@podible/books","private":false}',
    "packages/movies/entry.ts": "const value: number = 'bad';",
    "packages/tv/tsconfig.json": '{"files":["entry.ts"]}',
    "packages/tv/omitted.ts": "export {};",
  });
  expect(checks.BD01.detail).toContain("private");
  expect(checks.BD03.detail).toContain("TS2322");
  expect(checks.BD05.detail).toContain("omitted.ts");
});
