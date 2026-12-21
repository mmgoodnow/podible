import { expect } from "bun:test";
import { cpSync, existsSync, mkdirSync, mkdtempSync, readdirSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { applicationGraph, applicationViolations } from "../../scripts/history/application-boundaries";

const project = resolve(import.meta.dir, "../..");

// Never mutate a checkout, resolve a workspace back into the host, or reuse a
// cached project configuration across distinct mutations.
export function isolatedApplication(run: (root: string) => void, production = false) {
  const root = realpathSync(mkdtempSync(join(tmpdir(), "podible-imports-")));
  try {
    if (production) {
      for (const path of ["src", "packages", "server.ts", "package.json", "tsconfig.json"])
        cpSync(join(project, path), join(root, path), { recursive: true, filter: file => !file.endsWith("/node_modules") });
      function linkExternals(path: string) {
        const deps = join(project, path, "node_modules");
        if (!existsSync(deps)) return;
        const modules = join(root, path, "node_modules");
        mkdirSync(modules, { recursive: true });
        for (const name of readdirSync(deps))
          if (!name.startsWith(".") && name !== "@podible") symlinkSync(join(deps, name), join(modules, name));
      }
      linkExternals(".");
      const workspaces = join(root, "node_modules/@podible");
      mkdirSync(workspaces);
      for (const name of readdirSync(join(root, "packages"))) {
        linkExternals(join("packages", name));
        symlinkSync(join(root, "packages", name), join(workspaces, name));
      }
    }
    run(root);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

export function writeModules(root: string, files: Record<string, string>) {
  for (const [path, contents] of Object.entries(files)) {
    mkdirSync(dirname(join(root, path)), { recursive: true });
    writeFileSync(join(root, path), contents);
  }
}

export function checkApplicationImports() {
  isolatedApplication(root => {
    writeModules(root, {
      "tsconfig.json": JSON.stringify({ compilerOptions: { paths: { "public/*": ["./shared/*"] } } }),
      "src/application/search.ts": 'import type { Query } from "public/query"; export type Result = Query;',
      "shared/query.d.ts": 'export type { Shape as Query } from "./types";',
      "shared/types.ts": 'export type Shape = { title: string };',
      "src/http.ts": 'export const setup = () => ({});',
      "src/http/feed-routes.ts": 'export type { Session } from "public/login";',
      "shared/login.ts": 'export type Session = { id: number };',
      "src/worker/metadata-hydration.ts": 'export { refresh } from "../library/catalog";',
      "src/library/catalog.ts": 'export const refresh = () => "ok";',
      "src/runtime/rpc/dispatch.ts": 'export function createRpcDispatcher(source: { write(): void }) { return source; }',
      "src/worker/operation-admission.ts": 'export function createAdmission() {}',
    });
    const clean = applicationGraph(root);
    expect(applicationViolations(clean)).toEqual([]);
    expect(clean.edges.get("src/application/search.ts")?.has("shared/query.d.ts")).toBe(true);
    expect(clean.edges.get("src/http/feed-routes.ts")?.has("shared/login.ts")).toBe(true);
    writeModules(root, {
      "shared/types.ts": 'export type Shape = Parameters<typeof import("../src/runtime/rpc/dispatch").createRpcDispatcher>[0];',
      "src/library/catalog.ts": 'export { createAdmission as refresh } from "../worker/operation-admission";',
      "src/application/profile.ts": 'export function profile() { const route = "../http"; return import(route); }',
      "shared/login.ts": 'export type Session = ReturnType<typeof import("../src/http").setup>;',
    });
    const broken = applicationGraph(root);
    expect(broken.runtime.get("shared/types.ts")?.size).toBe(0);
    expect(broken.runtime.get("src/library/catalog.ts")?.has("src/worker/operation-admission.ts")).toBe(true);
    const errors = applicationViolations(broken);
    expect(errors).toContain("src/application/search.ts -> shared/query.d.ts -> shared/types.ts -> src/runtime/rpc/dispatch.ts");
    expect(errors).toContain("src/worker/metadata-hydration.ts -> src/library/catalog.ts -> src/worker/operation-admission.ts");
    expect(errors).toContain("src/application/profile.ts -> unresolved:computed module");
    expect(errors).toContain("src/http/feed-routes.ts -> shared/login.ts -> src/http.ts");
  });
}
