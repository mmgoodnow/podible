import { expect, test } from "bun:test";
import path from "node:path";

const src = path.resolve(import.meta.dir, "../../src");

test("only the journal adapter knows Reflow storage tables", async () => {
  const readers = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    if (/\bworkflow_(runs|steps|events|signals)\b/.test(source)) readers.push(file);
  }
  expect(readers).toEqual(["worker/job-journal.ts"]);
});

test("engine decisions do not import format workflows or application storage", async () => {
  const units = ["formats", "feed-identity", "download-lifecycle",
    "transfer-controls", "transfer-manager", "file-inventory", "publication"];
  for (const file of [
    ...units.map(unit => "media/" + unit + ".ts"),
    ...["acquisition", "item", "activation", "rules"].map(unit => "../packages/engine/" + unit + ".ts"),
  ]) {
    const source = await Bun.file(path.join(src, file)).text();
    const dependencies = [...source.matchAll(/(?:from\s+|import\s*\(\s*|import\s+)["']([^"']+)["']/g)]
      .map(match => match[1]!)
      .filter(name => /^\.\.\/(movies|tv|library|worker|repo)(?:[/.]|$)/.test(name));
    expect({ file, dependencies }).toEqual({ file, dependencies: [] });
  }
});

test("only inventory writes claims and only verified publication adapters can promote", async () => {
  const claims: string[] = [], promotions: string[] = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    if (/\b(?:insert(?:\s+or\s+\w+)?|replace)\s+into\s+["`\[]?(?:asset_files|managed_content_files)\b/i.test(source))
      claims.push(file);
    if (/\.(?:stagePublication|selectVersion|promotePublication)\s*\(/.test(source)) promotions.push(file);
  }
  expect(claims).toEqual(["media/file-inventory.ts"]);
  expect(promotions.sort()).toEqual(["movies/publication.ts", "tv/publication.ts"]);
  for (const file of promotions) expect(await Bun.file(path.join(src, file)).text()).toContain("publishToPlex(");
  for (const file of ["library/importer.ts", "library/quality-state.ts"])
    expect(await Bun.file(path.join(src, file)).text()).toContain("activateVerified(");
});

test("media workflows share the attempt loop and screen registration checkpoints", async () => {
  for (const file of ["movies/acquisition.ts", "tv/acquisition.ts", "worker/acquire.ts"]) {
    const source = await Bun.file(path.join(src, file)).text();
    expect(source).toContain("acquire({");
    expect(source).not.toContain("registerLibraryDownload(");
    if (file !== "worker/acquire.ts") expect(source).toContain("attachDownload(ctx,");
  }
  expect(await Bun.file(path.join(src, "worker/downloads.ts")).text()).toContain("receiveDownload({");
  expect(await Bun.file(path.join(src, "worker/imports.ts")).text()).toContain("importVersion({");
});

test("only execution adapters import Reflow", async () => {
  const adapters = [];
  for await (const file of new Bun.Glob("**/*.ts").scan(src)) {
    const source = await Bun.file(path.join(src, file)).text();
    if (/(?:from\s+|import\s*\(\s*|require\s*\(\s*|import\s+)["']reflow-ts(?:\/|["'])/.test(source))
      adapters.push(file);
  }
  expect(adapters.sort()).toEqual(["runtime/execution-control.ts", "worker/execution.ts", "worker/job-journal.ts"]);
});
