import { expect, test } from "bun:test";
import path from "node:path";

const root = path.resolve(import.meta.dir, "../..");
const edges: Record<string, string[]> = {
  engine: [],
  policy: [],
  video: ["@podible/policy", "zod"],
};

function violations(file: string, source: string) {
  const owner = file.startsWith("packages/") ? file.split("/")[1] : undefined;
  const errors: string[] = [];
  // Include type-only imports, which are erased by the bundler.
  for (const match of source.matchAll(/(?:\bfrom\s*|\bimport\s*|\b(?:import|require)\s*\(\s*)["']([^"']+)["']/gu)) {
    const name = match[1]!;
    const local = name.startsWith(".");
    const dest = local ? path.posix.normalize(path.posix.join(path.posix.dirname(file), name)) : name;
    const forbidden = file.startsWith("src/tv/") ? "src/movies/" : file.startsWith("src/movies/") ? "src/tv/" : null;
    if (forbidden && dest.startsWith(forbidden)) errors.push(name);
    if (local && (owner || dest.startsWith("packages/")) && (!owner || !dest.startsWith("packages/" + owner + "/")))
      errors.push(name);
    if (owner && !local && !edges[owner]?.some(dep => name === dep || name.startsWith(dep + "/")))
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
  for (const file of ["src/tv/acquisition.ts", "src/movies/acquisition.ts", "packages/engine/acquisition.ts", "packages/video/probe.ts", "web/src/main.tsx"])
    expect(scanned.has(file)).toBe(true);
  expect(errors).toEqual([]);
});

test("guards reject cross-format, deep relative, undeclared and reverse dependencies", () => {
  expect(violations("packages/engine/item.ts", 'import "../../src/repo"')).toHaveLength(1);
  expect(violations("packages/engine/acquisition.ts", 'import "reflow-ts"')).toHaveLength(1);
  expect(violations("src/tv/x.ts", 'import type { X } from "../movies/x"')).toHaveLength(1);
  expect(violations("src/movies/x.ts", 'import("../tv/x")')).toHaveLength(1);
  expect(violations("src/a.ts", 'export * from "../packages/video/probe"')).toHaveLength(1);
  expect(violations("packages/policy/a.ts", 'import "@podible/video/quality"')).toHaveLength(1);
  expect(violations("packages/video/a.ts", 'require("../../src/repo")')).toHaveLength(1);
});
