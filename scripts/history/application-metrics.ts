import { execFileSync } from "node:child_process";
import { mkdirSync, mkdtempSync, readFileSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import * as ts from "typescript/unstable/ast";
import { API } from "typescript/unstable/async";
import { createVirtualFileSystem } from "typescript/unstable/fs";
import { graph } from "./boundaries";

const repo = resolve(import.meta.dir, "../..");
const source = /\.[cm]?[jt]sx?$/;
const excluded = /(^|\/)(tests?|__tests__|node_modules)\/|\.(test|spec)\./;
const services = "src/service-operations.ts";

// Tarjan's components partition the modules, even when several cycles overlap.
function cycles(edges: Map<string, Set<string>>) {
  const index = new Map<string, number>(), active = new Set<string>(), stack: string[] = [];
  let cyclicModules = 0, rpcCycle = 0, workerCycle = 0;
  function visit(file: string): number {
    const id = index.size;
    index.set(file, id);
    active.add(file);
    stack.push(file);
    let low = id;
    const deps = edges.get(file)!;
    for (const dep of deps) {
      if (!edges.has(dep)) continue;
      if (!index.has(dep)) low = Math.min(low, visit(dep));
      else if (active.has(dep)) low = Math.min(low, index.get(dep)!);
    }
    if (low !== id) return low;
    const component: string[] = [];
    do {
      const member = stack.pop()!;
      active.delete(member);
      component.push(member);
    } while (component.at(-1) !== file);
    if (component.length > 1 || deps.has(file)) {
      cyclicModules += component.length;
      if (component.some(f => f === "src/rpc.ts" || f.startsWith("src/rpc/")))
        rpcCycle = Math.max(rpcCycle, component.length);
      if (component.some(f => f === "src/worker.ts" || f.startsWith("src/worker/")))
        workerCycle = Math.max(workerCycle, component.length);
    }
    return low;
  }
  for (const file of edges.keys()) if (!index.has(file)) visit(file);
  return { rpcCycle, workerCycle, cyclicModules };
}

function workerKinds(file: ts.SourceFile, policy: string, name: string) {
  for (const statement of file.statements) {
    if (!ts.isVariableStatement(statement)) continue;
    for (const decl of statement.declarationList.declarations) {
      if (!ts.isIdentifier(decl.name) || decl.name.text !== name || !decl.initializer) continue;
      const value = ts.skipOuterExpressions(decl.initializer);
      if (!ts.isObjectLiteralExpression(value)) break;
      const keys = value.properties.map(property => {
        if (!ts.isSpreadAssignment(property)) {
          const key = property.name;
          if (ts.isIdentifier(key) || ts.isStringLiteralLikeNode(key)) return key.text;
          if (ts.isComputedPropertyName(key) && ts.isStringLiteralLikeNode(key.expression)) return key.expression.text;
        }
        throw Error("Cannot statically enumerate " + name + " in " + policy);
      });
      return new Set(keys).size;
    }
  }
  throw Error("Missing literal " + name + " in " + policy);
}

// Count syntax sites, not routes generated at runtime or indirect aliases.
async function inventory(root: string, files: string[]) {
  // Older commits in History predate direct service operations.
  const policy = files.includes(services) ? services : "src/job-types.ts";
  const sources = files.filter(f => f === policy || (f.startsWith("src/rpc/") && !/\.d\.[cm]?ts$/.test(f)));
  const fs = createVirtualFileSystem({
    ...Object.fromEntries(sources.map(f => ["/audit/" + f, readFileSync(join(root, f), "utf8")])),
    "/audit/tsconfig.json": '{"compilerOptions":{"allowJs":true,"noLib":true,"noResolve":true}}',
  });
  const api = new API({ cwd: "/audit", fs });
  try {
    const snapshot = await api.updateSnapshot({ openProject: "/audit/tsconfig.json" });
    const { program } = snapshot.getProjects()[0];
    if ((await program.getSyntacticDiagnostics()).length) throw Error("Invalid RPC or worker policy syntax");
    let rpcMethods = 0, rpcRepoRefs = 0;
    function named(expr: ts.Expression, name: string) {
      const value = ts.skipOuterExpressions(expr);
      return ts.isIdentifier(value) && value.text === name;
    }
    function visit(node: ts.Node) {
      if (ts.isCallExpression(node) && named(node.expression, "defineMethod")) rpcMethods++;
      if (ts.isPropertyAccessExpression(node) && named(node.expression, "ctx") && node.name.text === "repo")
        rpcRepoRefs++;
      if (ts.isElementAccessExpression(node) && named(node.expression, "ctx") &&
          ts.isStringLiteralLikeNode(node.argumentExpression) && node.argumentExpression.text === "repo")
        rpcRepoRefs++;
      node.forEachChild(visit);
    }
    let kinds: number | undefined;
    for (const file of sources) {
      const ast = await program.getSourceFile("/audit/" + file);
      if (!ast) throw Error("Missing source: " + file);
      if (file === policy) kinds = workerKinds(ast, policy, policy === services ? "servicePolicy" : "jobPolicy");
      else visit(ast);
    }
    if (kinds === undefined) throw Error("Missing " + policy);
    return { rpcMethods, rpcRepoRefs, workerKinds: kinds };
  } finally {
    await api.close();
  }
}

// Seed all production modules (including unreferenced modules and declarations).
// Include resolved bridges. Consumers and component sizes include type-only edges.
export async function applicationMetrics(root: string) {
  root = realpathSync(root);
  const files = ["{src,packages}/**/*", "web/src/**/*", "{server,dev}.ts"]
    .flatMap(pattern => Array.from(new Bun.Glob(pattern).scanSync({ cwd: root })))
    .filter(file => source.test(file) && !excluded.test(file)).sort();
  const { edges, runtime } = graph(root, files);
  const consumers = (target: string) => [...edges].filter(([file, deps]) => file !== target && deps.has(target)).length;
  return { ...await inventory(root, files), storeConsumers: consumers("src/runtime/store-ports.ts"),
    ...cycles(edges), runtimeCyclicModules: cycles(runtime).cyclicModules, repoConsumers: consumers("src/repo.ts") };
}

// Materialize only regular source/config blobs, never revision tooling, links,
// Bun preloads or install scripts. Resolve @podible workspaces inside this tree.
async function revisionMetrics(revision: string) {
  const git = (args: string[], input?: string) =>
    execFileSync("git", args, { cwd: repo, input, maxBuffer: 128 << 20 });
  const tree = git(["rev-parse", "--verify", "--end-of-options", revision + "^{tree}"]).toString().trim();
  const entries = git(["ls-tree", "-rz", tree]).toString().split("\0")
    .map(row => row.split("\t")).filter(([, file]) => file && !excluded.test(file) &&
      (source.test(file) || /(^|\/)(package|tsconfig)\.json$/.test(file)));
  const blobs = git(["cat-file", "--batch"], entries.map(([meta]) => meta.split(" ")[2] + "\n").join(""));
  const root = mkdtempSync(join(tmpdir(), "podible-metrics-"));
  try {
    let offset = 0;
    mkdirSync(join(root, "node_modules/@podible"), { recursive: true });
    for (const [meta, file] of entries) {
      const start = blobs.indexOf(10, offset) + 1;
      const size = Number(blobs.toString("ascii", offset, start).split(" ")[2]);
      if (!meta.startsWith("100") || !Number.isSafeInteger(size) || file.split("/").includes(".."))
        throw Error("Invalid source blob: " + file);
      const dir = dirname(join(root, file));
      mkdirSync(dir, { recursive: true });
      writeFileSync(join(root, file), blobs.subarray(start, start + size));
      offset = start + size + 1;
      const workspace = /^packages\/([^/]+)\/package\.json$/.exec(file);
      if (workspace) symlinkSync(dir, join(root, "node_modules/@podible", workspace[1]));
    }
    return await applicationMetrics(root);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

if (import.meta.main)
  console.log(JSON.stringify(await (process.argv[2] ? revisionMetrics(process.argv[2]) : applicationMetrics(repo))));
