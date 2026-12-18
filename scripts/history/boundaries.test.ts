import { expect, test } from "bun:test";
import { mkdirSync, mkdtempSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { boundaries } from "./boundaries";

function analyze(changes: Record<string, string>) {
  const root = mkdtempSync(join(tmpdir(), "boundary-test-"));
  function write(file: string, text: string) {
    mkdirSync(dirname(join(root, file)), { recursive: true });
    writeFileSync(join(root, file), text);
  }
  try {
    mkdirSync(join(root, "node_modules/@podible"), { recursive: true });
    for (const name of ["engine", "books", "movies", "tv", "shared"]) {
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

test("generic engine contracts and shared cycles are allowed", () => {
  const checks = analyze({
    "packages/books/entry.ts": 'export type { Item } from "@podible/shared";',
    "packages/shared/entry.ts": 'import "./other"; export type { Item } from "@podible/engine";',
    "packages/shared/other.ts": 'import "./entry";',
    "packages/engine/entry.ts": '// case "movie":\nexport type Item = { media: string };',
  });
  expect(Object.values(checks).filter(c => !c.pass)).toEqual([]);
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
