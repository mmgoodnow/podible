import { expect, test } from "bun:test";
import path from "node:path";
import { createScanner, SyntaxKind } from "typescript/unstable/ast";

const root = path.resolve(import.meta.dir, "../..");

test("runtime modules form an acyclic graph after TypeScript erasure", async () => {
  const ts = new Bun.Transpiler({ loader: "ts", target: "bun" });
  const files = new Set([...new Bun.Glob("src/**/*.ts").scanSync(root)].filter(f => !f.endsWith(".d.ts")));
  const graph = new Map<string, string[]>();
  for (const file of files) {
    const js = ts.transformSync(await Bun.file(path.join(root, file)).text());
    graph.set(file, ts.scanImports(js).flatMap(edge => {
      if (!edge.path.startsWith(".") || edge.kind === "dynamic-import") return [];
      const stem = path.posix.join(path.posix.dirname(file), edge.path);
      const child = [stem, stem + ".ts", stem + "/index.ts"].find(candidate => files.has(candidate));
      return child ? [child] : [];
    }));
  }
  expect(graph.get("src/worker.ts")).toContain("src/worker/operations.ts");
  const visited = new Set<string>(), stack: string[] = [];
  function visit(file: string) {
    const at = stack.indexOf(file);
    if (at >= 0) throw new Error("Runtime cycle: " + [...stack.slice(at), file].join(" -> "));
    if (visited.has(file)) return;
    stack.push(file);
    for (const child of graph.get(file)!) visit(child);
    stack.pop();
    visited.add(file);
  }
  for (const file of files) visit(file);
});
const edges: Record<string, string[]> = {
  application: ["@podible/engine", "@podible/video", "zod"],
  books: ["@podible/policy", "zod"],
  database: ["kysely"],
  engine: [],
  lifecycle: ["@podible/database", "@podible/engine", "zod"],
  movies: ["@podible/video", "zod"],
  operations: [],
  policy: [],
  tv: ["zod"],
  video: ["@podible/engine", "@podible/policy", "zod"],
};

const ts = new Bun.Transpiler({loader:"ts"});
const tsx = new Bun.Transpiler({loader:"tsx"});
function dependencies(file:string, source:string) {
  const parser = file.endsWith("x") ? tsx : ts;
  const names = new Set(parser.scanImports(source).map(edge => edge.path));
  // Bun erases type imports. Read their module specifiers as tokens, not
  // raw characters inside messages, paths or documentation.
  const scanner = createScanner(true,undefined,source);
  let prev = "", before = "";
  while (scanner.scan() !== SyntaxKind.EndOfFile) {
    // Without parser-driven template rescanning a bare '#' in template
    // text can produce a zero-width token. Always advance past it.
    if (scanner.getTokenEnd() === scanner.getTokenStart()) {
      scanner.resetTokenState(scanner.getTokenStart()+1);
      continue;
    }
    const token = scanner.getToken();
    if ((token === SyntaxKind.StringLiteral || token === SyntaxKind.NoSubstitutionTemplateLiteral) &&
        (prev === "from" || prev === "import" || (prev === "(" && (before === "import" || before === "require"))))
      names.add(scanner.getTokenValue());
    before = prev;
    prev = scanner.getTokenText();
  }
  return names;
}

function violations(file: string, source: string) {
  const owner = file.startsWith("packages/") ? file.split("/")[1] : undefined;
  const errors: string[] = [];
  for (const name of dependencies(file,source)) {
    const local = name.startsWith(".");
    const dest = local ? path.posix.normalize(path.posix.join(path.posix.dirname(file), name)) : name;
    const adapter = /^src\/(tv|movies|library)\//;
    const from = adapter.exec(file)?.[1], to = adapter.exec(dest)?.[1];
    if (from && to && from !== to) errors.push(name);
    if ((file.startsWith("src/integrations/") && local && !dest.startsWith("src/integrations/")) ||
        (to && /^src\/media\/(decisions|model-evidence|torrent-cache|torrent|metainfo)\.ts$/.test(file)))
      errors.push(name);
    // Readers are composed by one host module and share only the public
    // reader contracts. They have no package entrypoint of their own.
    const registration = file === "src/runtime/lifecycle-readers.ts" &&
      /^(packages\/engine-readers\/(books|tv|movies)|packages\/engine\/values\/family)$/.test(dest);
    const readerContract = owner === "engine-readers" && /^packages\/engine\/values\/(reading|family|evidence)$/.test(dest);
    if (local && (owner || dest.startsWith("packages/")) && (!owner || !dest.startsWith("packages/" + owner + "/"))
        && !registration && !readerContract) errors.push(name);
    const builtin = ((owner === "lifecycle" || owner === "database") && name === "bun:sqlite") ||
      (file === "packages/application/settings.ts" && name === "node:path") ||
      (["packages/application/reuse-digest.ts", "packages/application/local-files.ts"].includes(file) && name === "node:crypto") ||
      (file === "packages/books/performance.ts" && name === "node:crypto");
    if (owner === "video" && name.startsWith("@podible/engine") && name !== "@podible/engine/values/evidence")
      errors.push(name);
    if (owner === "application" && name.startsWith("@podible/video") &&
        (file !== "packages/application/settings-schema.ts" || name !== "@podible/video/quality"))
      errors.push(name);
    if (owner === "lifecycle" && name.startsWith("@podible/engine") && name !== "@podible/engine/demand") {
      const execution = ["engine-trace", "engine-decision", "engine-readings", "engine-commit", "engine-work", "defect-facts", "shared-publications"].some(module =>
        file === "packages/lifecycle/" + module + ".ts");
      const data = execution && !ts.scanImports(source).some(edge=>edge.path===name) && (name === "@podible/engine/values/engine" ||
        (file.endsWith("/engine-readings.ts") && name === "@podible/engine/values/evidence"));
      const publication = ["packages/lifecycle/publication-facts.ts","packages/lifecycle/engine-commit.ts"].includes(file) &&
        name === "@podible/engine/values/publication" && !ts.scanImports(source).some(edge => edge.path===name);
      const reducer = file === "packages/lifecycle/engine-decision.ts" && name === "@podible/engine/step";
      if (!data && !publication && !reducer) errors.push(name);
    }
    if (owner && !local && !builtin && !edges[owner]?.some(dep => name === dep || name.startsWith(dep + "/")))
      errors.push(name);
  }
  return errors;
}

test("package dependencies are explicit and only point toward shared policy", async () => {
  for (const [pkg, allowed] of Object.entries(edges)) {
    const manifest = await Bun.file(path.join(root, "packages", pkg, "package.json")).json();
    expect(manifest.private).toBe(true);
    expect(Object.keys(manifest.dependencies ?? {}).sort()).toEqual(allowed);
    expect(Object.keys(manifest.exports)).not.toContain("./*");
  }
  const errors = [];
  const scanned = new Set<string>();
  for await (const file of new Bun.Glob("**/*.{ts,tsx}").scan(root)) {
    if (!/^(src|packages|web\/src)\//.test(file) || file.includes("/node_modules/")) continue;
    scanned.add(file);
    for (const dependency of violations(file, await Bun.file(path.join(root, file)).text()))
      errors.push({ file, dependency });
  }
  for (const file of ["src/worker/operation-dispatcher.ts", "src/worker/lifecycle/driver.ts", "packages/engine/step.ts", "packages/video/facts.ts", "packages/books/files.ts", "packages/tv/episodes.ts", "web/src/main.tsx"])
    expect(scanned.has(file)).toBe(true);
  expect(errors).toEqual([]);
});

test("guards reject cross-format, deep relative, undeclared and reverse dependencies", () => {
  for (const module of ["engine-work","defect-facts","shared-publications"]) {
    const projection="packages/lifecycle/"+module+".ts";
    expect(violations(projection,'import type { Change } from "@podible/engine/values/engine"')).toEqual([]);
    expect(violations(projection,'import "@podible/engine/values/engine"')).toHaveLength(1);
    expect(violations(projection,'import "@podible/engine/step"')).toHaveLength(1);
  }
  const facts = "packages/lifecycle/publication-facts.ts";
  expect(violations(facts, 'import type { Publication } from "@podible/engine/values/publication"')).toEqual([]);
  expect(violations(facts, 'import "@podible/engine/values/publication"')).toHaveLength(1);
  expect(violations(facts, 'import type { Decision } from "@podible/engine/values/engine"')).toHaveLength(1);
  expect(violations(facts, 'import "@podible/engine/step"')).toHaveLength(1);
  expect(violations("packages/lifecycle/store.ts", 'import "@podible/engine/step"')).toHaveLength(1);
  expect(violations("packages/lifecycle/engine-commit.ts", 'import "@podible/engine/step"')).toHaveLength(1);
  expect(violations("packages/lifecycle/engine-decision.ts", 'import "@podible/engine/plans"')).toHaveLength(1);
  expect(violations("packages/lifecycle/engine-decision.ts", 'import "@podible/engine/step"')).toHaveLength(0);
  expect(violations("packages/application/other.ts", 'import "node:crypto"')).toHaveLength(1);
  expect(violations("src/worker/other.ts", 'import "../../packages/engine-readers/books"')).toHaveLength(1);
  expect(violations("packages/engine-readers/books.ts", 'import "../engine/step"')).toHaveLength(1);
  expect(violations("packages/engine-readers/books.ts", 'import "../engine/values/reading"')).toHaveLength(0);
  for (const pkg of ["movies","tv","video"]) {
    expect(violations("packages/"+pkg+"/quality.ts", 'import { step } from "@podible/engine/step"')).toHaveLength(1);
    expect(violations("packages/"+pkg+"/quality.ts", 'import type { Profile } from "@podible/engine/values/evidence"'))
      .toHaveLength(pkg==="video" ? 0 : 1);
  }
  expect(violations("packages/books/x.ts", 'const message = "Unable to import"; // from "unrelated"')).toEqual([]);
  expect(violations("packages/books/x.ts", 'const msg = `head ${n} # comment`; import "bun:sqlite"')).toEqual(["bun:sqlite"]);
  expect(violations("packages/books/x.ts", 'export type { Item } from /* comment */ "@podible/tv/episodes"')).toHaveLength(1);
  expect(violations("packages/engine/item.ts", 'import "../../src/repo"')).toHaveLength(1);
  expect(violations("packages/engine/item.ts", 'import "bun:sqlite"')).toHaveLength(1);
  expect(violations("packages/lifecycle/store.ts", 'import "../../src/repo"')).toHaveLength(1);
  expect(violations("packages/database/index.ts", 'import type { JobRow } from "../../src/app-types"')).toHaveLength(1);
  expect(violations("packages/database/index.ts", 'import "@podible/lifecycle/store"')).toHaveLength(1);
  expect(violations("packages/lifecycle/store.ts", 'import "@podible/engine/acquisition"')).toHaveLength(1);
  expect(violations("packages/engine/demand.ts", 'import "@podible/lifecycle/store"')).toHaveLength(1);
  expect(violations("packages/engine/acquisition.ts", 'import "reflow-ts"')).toHaveLength(1);
  expect(violations("src/tv/x.ts", 'import type { X } from "../movies/x"')).toHaveLength(1);
  expect(violations("src/movies/x.ts", 'import("../tv/x")')).toHaveLength(1);
  expect(violations("src/movies/x.ts", 'import type { X } from "../library/decisions"')).toHaveLength(1);
  expect(violations("src/library/x.ts", 'import("../tv/example")')).toHaveLength(1);
  expect(violations("src/integrations/decisions.ts", 'import "../media/decisions"')).toHaveLength(1);
  expect(violations("src/media/torrent-cache.ts", 'import "../library/torrent"')).toHaveLength(1);
  expect(violations("src/a.ts", 'export * from "../packages/video/facts"')).toHaveLength(1);
  expect(violations("packages/policy/a.ts", 'import "@podible/video/quality"')).toHaveLength(1);
  for (const owner of ["books", "tv", "movies"]) {
    for (const other of ["books", "tv", "movies"]) {
      if (owner !== other) expect(violations(`packages/${owner}/rules.ts`,
        `import type { Item } from "@podible/${other}/item"`)).toHaveLength(1);
    }
  }
  expect(violations("packages/video/a.ts", 'require("../../src/repo")')).toHaveLength(1);
});
