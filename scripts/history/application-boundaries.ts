import { existsSync, readFileSync, realpathSync } from "node:fs";
import { dirname, isAbsolute, join, relative } from "node:path";
import { createScanner, SyntaxKind } from "typescript/unstable/ast";
import { graph } from "./boundaries";

type Graph = Map<string, Set<string>>;
type ApplicationGraph = { edges: Graph; runtime: Graph };
const source = /\.[cm]?[jt]sx?$/;
const tests = /(^|\/)(tests?|__tests__)\/|\.(test|spec)\./;

function resolveEdge(root: string, file: string, dep: string, types: boolean) {
  const spec = dep.replace(/^unresolved:/, "");
  const dir = dirname(join(root, file));
  // Bun normally omits declaration files in extension searches. An erased
  // edge can be the only reference to a declaration-only barrel.
  for (const suffix of types ? ["", ".d.ts", "/index.d.ts"] : [""]) {
    let path: string;
    try { path = Bun.resolveSync(spec + suffix, dir); }
    catch { continue; }
    if (!isAbsolute(path)) return spec;
    const local = relative(root, realpathSync(path));
    if (local.startsWith("node_modules/") || local.includes("/node_modules/")) return dep;
    return local.startsWith("../") ? "unresolved:" + spec : local;
  }
  return "unresolved:" + spec;
}

// Neither the compiler trace nor the emitted graph promises an edge for
// import(variable). Require statically enumerable loads even on cold paths.
function computedLoad(text: string) {
  if (!/\b(import|require)\s*[(\/]/.test(text)) return false;
  const scanner = createScanner(true, undefined, text);
  for (let token = scanner.scan(); token !== SyntaxKind.EndOfFile; token = scanner.scan()) {
    if (token !== SyntaxKind.ImportKeyword && scanner.getTokenText() !== "require") continue;
    if (scanner.scan() !== SyntaxKind.OpenParenToken) continue;
    const arg = scanner.scan();
    if (arg !== SyntaxKind.StringLiteral && arg !== SyntaxKind.NoSubstitutionTemplateLiteral) return true;
    const end = scanner.scan();
    if (end !== SyntaxKind.CloseParenToken && end !== SyntaxKind.CommaToken) return true;
  }
  return false;
}

// The history trace deliberately uses --ignoreConfig. Keep its erased and
// emitted edges, resolving remaining bare names from the importing directory
// (including path mappings and package imports). Follow newly found bridges
// even when they live outside src/ and packages/.
export function applicationGraph(root: string): ApplicationGraph {
  root = realpathSync(root);
  const result: ApplicationGraph = { edges: new Map(), runtime: new Map() };
  let files = ["server.ts", "{src,packages}/**/*"].flatMap(pattern => [...new Bun.Glob(pattern).scanSync({ cwd: root })])
    .filter(file => source.test(file) && !tests.test(file) && !file.includes("/node_modules/")).sort();
  if (!files.length) throw Error("No production modules");
  while (files.length) {
    const batch = graph(root, files);
    const next = new Set<string>();
    for (const kind of ["edges", "runtime"] as const) {
      for (const [file, deps] of batch[kind]) {
        const targets = new Set<string>();
        if (kind === "edges" && computedLoad(readFileSync(join(root, file), "utf8")))
          targets.add("unresolved:computed module");
        for (const dep of deps) {
          const target = batch.edges.has(dep) || result.edges.has(dep)
            ? dep : resolveEdge(root, file, dep, kind === "edges");
          targets.add(target);
          if (!batch.edges.has(target) && !result.edges.has(target) && source.test(target) &&
              !target.startsWith("unresolved:") && existsSync(join(root, target))) next.add(target);
        }
        result[kind].set(file, targets);
      }
    }
    files = [...next];
  }
  return result;
}

// Permit composition only at its owners. The default for a new module,
// including domain handlers outside src/application and src/worker, is inward.
const retired = /^src\/(repo|runtime\/(store-ports|capabilities))\.ts$/;
const transport = /^src\/((t?rpc|http)\/|t?rpc\.ts$)/;
const assembly = /^(server\.ts|src\/(http|worker)\.ts|src\/runtime\/(worker-entry|worker-bootstrap|background-worker|family-host)\.ts)$/;
const rpc = /^src\/runtime\/rpc\//;
const persistence = /^src\/runtime\/persistence\//;
const admission = /^src\/worker\/(operation-admission|job-operation|job-connection)\.ts$/;
const worker = /^src\/worker\/(bindings\/|(binding|invoker|operations|operation-dispatcher|operation-runtime|metrics-operation|copy-clock)\.ts$)/;
const composition = (file: string) => assembly.test(file) || admission.test(file) ||
  rpc.test(file) || persistence.test(file) || worker.test(file) || file === "src/http/support.ts";

export function reachable(edges: Graph, roots: string[], stop?: (file: string) => boolean) {
  const paths = new Map(roots.map(file => [file, file]));
  for (const [from, path] of paths) {
    if (stop?.(from)) continue;
    for (const to of edges.get(from) ?? [])
      if (!paths.has(to)) paths.set(to, path + " -> " + to);
  }
  return paths;
}

export function cyclicFiles(edges: Graph) {
  return [...edges.keys()].filter(file => reachable(edges, [...edges.get(file)!]).has(file)).sort();
}

export function applicationViolations({ edges, runtime }: ApplicationGraph) {
  const errors = new Set<string>();
  const files = [...edges.keys()];
  function check(graph: Graph, roots: string[], blocked: (dep: string) => boolean) {
    for (const [file, path] of reachable(graph, roots, blocked)) if (blocked(file)) errors.add(path);
  }
  for (const [from, deps] of edges) {
    if (retired.test(from)) errors.add(from);
    for (const dep of deps) {
      if (retired.test(dep) || tests.test(dep) || dep.startsWith("unresolved:"))
        errors.add(from + " -> " + dep);
    }
  }
  const inner = files.filter(f => /^(src|packages)\//.test(f) && !composition(f) && !transport.test(f));
  const handlers = inner.filter(f => /^(src\/(application|worker)|packages\/(application|policy))\//.test(f));
  const routes = files.filter(f => transport.test(f) && !composition(f));
  const outward = (dep: string) => composition(dep) || transport.test(dep);
  // Check both the handler-to-authority path and the last inward helper.
  check(edges, inner, outward);
  check(edges, handlers, outward);
  check(edges, routes, composition);
  check(edges, files.filter(f => persistence.test(f)), dep => !persistence.test(dep) && (outward(dep) || dep.startsWith("src/worker/")));
  check(edges, files.filter(f => admission.test(f)), dep => worker.test(dep) || rpc.test(dep) || assembly.test(dep));

  // DTOs still refer to leaf stores in erased signatures. They must not
  // introduce an executable path to SQLite or the lease-issuing store.
  const database = (file: string) => /^(bun:sqlite|node:sqlite|src\/db(\/job-store)?\.ts)$/.test(file);
  check(runtime, [...handlers, ...routes], database);
  for (const from of [...handlers, ...routes]) {
    for (const dep of edges.get(from) ?? [])
      if (database(dep) && dep !== "src/db/job-store.ts") errors.add(from + " -> " + dep);
  }
  for (const file of cyclicFiles(runtime)) errors.add("runtime cycle: " + file);
  for (const file of cyclicFiles(edges))
    if (/^src\/(rpc|worker)[./]/.test(file)) errors.add("type or value cycle: " + file);
  return [...errors];
}
