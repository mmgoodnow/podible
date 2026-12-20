import { execFileSync, spawnSync } from "node:child_process";
import { existsSync, mkdtempSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync, symlinkSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, relative, resolve } from "node:path";
import { createScanner, SyntaxKind } from "typescript/unstable/ast";

const families = ["books", "movies", "tv"];
const repo = resolve(import.meta.dir, "../..");
const compiler = join(repo, "node_modules/typescript/bin/tsc");
const source = /\.[cm]?[jt]sx?$/;
type Check = { id: string; label: string; pass: boolean; detail: string };
type Graph = Map<string, Set<string>>;

function tsc(cwd: string, ...args: string[]) {
  const result = spawnSync(process.execPath, [compiler, "--pretty", "false", ...args], {
    cwd, encoding: "utf8", maxBuffer: 128 * 1024 ** 2,
  });
  if (result.error) throw result.error;
  return result;
}

function independentlyTyped(root: string, name: string, files: string[]) {
  const dir = join(root, "packages", name);
  const manifest = join(dir, "package.json");
  if (!existsSync(manifest)) return "missing " + relative(root, manifest);
  const pkg = JSON.parse(readFileSync(manifest, "utf8"));
  if (pkg.private !== true || pkg.name !== "@podible/" + name)
    return "expected private @podible/" + name;
  if (!files.some(f => /\.tsx?$/.test(f) && !f.endsWith(".d.ts"))) return "no TypeScript implementation";
  if (!existsSync(join(dir, "tsconfig.json"))) return "missing packages/" + name + "/tsconfig.json";
  const run = tsc(root, "-p", dir, "--noEmit", "--noCheck", "false", "--strict", "--listFiles",
    "--incremental", "--tsBuildInfoFile", "/dev/null");
  if (run.status !== 0) return (run.stderr || run.stdout).split("\n")[0] || "compiler failed";
  const checked = new Set(run.stdout.split(/\r?\n/).map(f => relative(root, resolve(root, f))));
  const omitted = files.find(f => !checked.has(f));
  return omitted && "not typechecked: " + omitted;
}

// Single-threaded resolution keeps each request adjacent to its result, including
// cache hits. Unlike a bundle graph this retains erased imports and re-exports.
function trace(root: string, files: string[], edges: Graph) {
  const run = tsc(root, "--ignoreConfig", "--moduleResolution", "bundler", "--allowJs",
    "--singleThreaded", "--traceResolution", "--listFilesOnly", ...files);
  if (run.status !== 0) throw Error(run.stderr || run.stdout.slice(0, 500));
  let from = "";
  for (const line of run.stdout.split("\n")) {
    if (!line.startsWith("======== ")) continue;
    const request = line.match(/^======== Resolving module '(.+)' from '(.+)'\./);
    if (request) {
      from = relative(root, request[2]);
      if (from.startsWith("node_modules/") || from.startsWith("../")) from = "";
      continue;
    }
    if (!from) continue;
    const result = line.match(/^======== Module name '(.+?)' (?:was successfully resolved to '([^']+)'|was not resolved)/);
    if (!result) continue;
    const [, spec, path] = result;
    const target = path && relative(root, path);
    const deps = edges.get(from) ?? new Set<string>();
    if (target && !target.startsWith("node_modules/") && !target.startsWith("../")) deps.add(target);
    else if (/^(\.|@podible\/|#)/.test(spec)) deps.add("unresolved:" + spec);
    else deps.add(spec);
    edges.set(from, deps);
    from = "";
  }
}

function graph(root: string, files: string[]) {
  const edges: Graph = new Map();
  const ts = new Bun.Transpiler({ loader: "ts" });
  const tsx = new Bun.Transpiler({ loader: "tsx" });
  const seen = new Set(files);
  // TS can skip require() in .ts. Trace newly discovered bridges in turn:
  // a CommonJS-only dependency can itself contain erased type imports.
  for (let batch = files; batch.length;) {
    trace(root, batch, edges);
    const next: string[] = [];
    for (const file of batch) {
      const deps = edges.get(file) ?? new Set<string>();
      const parser = file.endsWith("x") ? tsx : ts;
      for (const { kind, path } of parser.scanImports(readFileSync(join(root, file), "utf8"))) {
        if (kind !== "require-call" && kind !== "dynamic-import" && edges.has(file)) continue;
        if (!/^(\.|@podible\/|#|\/)/.test(path)) {
          deps.add(path);
          continue;
        }
        try {
          const target = relative(root, Bun.resolveSync(path, join(root, dirname(file))));
          deps.add(target.startsWith("../") ? "unresolved:" + path : target);
        } catch {
          deps.add("unresolved:" + path);
        }
      }
      edges.set(file, deps);
      for (const dep of deps) {
        if (seen.has(dep) || !source.test(dep) || dep.startsWith("unresolved:") || !existsSync(join(root, dep))) continue;
        seen.add(dep);
        next.push(dep);
      }
    }
    batch = next;
  }
  return edges;
}

function forbidden(file: string, owner: string) {
  if (file.startsWith("unresolved:")) return true;
  if (/^(bun:sqlite|node:sqlite|better-sqlite3|sqlite3?|kysely)(\/|$)/.test(file)) return true;
  if (/^(src|web|scripts)\/|^(dev|server)\.ts$/.test(file)) return true;
  if (/(^|\/)(worker|sqlite|rtorrent|transmission|torrent-client|client-control)([-./]|$)/.test(file)) return true;
  return families.some(f => f !== owner && file.startsWith("packages/" + f + "/"));
}

function familyBranch(root: string, files: string[]) {
  for (const file of files) {
    const text = readFileSync(join(root, file), "utf8");
    const scanner = createScanner(true, undefined, text);
    while (scanner.scan() !== SyntaxKind.EndOfFile) {
      const token = scanner.getToken();
      const literal = token === SyntaxKind.StringLiteral || token === SyntaxKind.NoSubstitutionTemplateLiteral;
      const value = literal ? scanner.getTokenValue() : scanner.getTokenText();
      // Include dispatch table keys and named predicates, not just switches.
      if ((literal && /^(books?|audiobooks?|ebooks?|movies?|tv|episodes?|series|albums?)$/i.test(value)) ||
          /^(is(Book|Ebook|Audiobook|Movie|TV|Tv|Episode|Album)s?|books?|movies?|tv|albums?)$/.test(value))
        return file + ":" + text.slice(0, scanner.getTokenStart()).split("\n").length + " " + value;
    }
  }
}

const worker = (file: string) => file === "src/worker.ts" || file.startsWith("src/worker/");
const bootstrap = "src/runtime/worker-bootstrap.ts";

// Seed every production module, not just entrypoints. Report the shortest
// offending edges, including bridges outside the set of production roots.
function crossings(edges: Graph, roots: string[], blocked: (dep: string) => boolean) {
  const paths = new Map(roots.map(file => [file, file]));
  const errors: string[] = [];
  for (const [file, path] of paths) {
    for (const dep of edges.get(file) ?? []) {
      // The thread entry loads the composition root, not the worker API.
      if (file === "src/runtime/worker-entry.ts" && dep === bootstrap) continue;
      const next = path + " -> " + dep;
      if (blocked(dep)) errors.push(next);
      else if (!paths.has(dep)) paths.set(dep, next);
    }
  }
  return errors.join("\n");
}

const packageOf = (file: string) => /^packages\/([^/]+)\//.exec(file)?.[1];

function packageDependencies(root: string, edges: Graph) {
  const dependencies = new Map<string, Set<string>>();
  const declared = new Map<string, string[]>();
  for (const file of new Bun.Glob("packages/*/package.json").scanSync({ cwd: root })) {
    const pkg = JSON.parse(readFileSync(join(root, file), "utf8"));
    declared.set(packageOf(file)!, Object.keys({...pkg.dependencies, ...pkg.peerDependencies,
      ...pkg.optionalDependencies, ...pkg.devDependencies}));
  }
  function add(owner: string, dep?: string) {
    if (!dep || dep === owner) return;
    if (!dependencies.has(owner)) dependencies.set(owner, new Set());
    dependencies.get(owner)!.add(dep);
  }
  for (const [owner, names] of declared)
    for (const name of names) if (name.startsWith("@podible/")) add(owner, name.slice("@podible/".length));
  for (const [file, deps] of edges) {
    const owner = packageOf(file);
    if (owner) for (const dep of deps) add(owner, packageOf(dep));
  }
  // Collapse files first: A/x -> B/y and B/z -> A/w is a package cycle
  // even when the file graph is acyclic.
  for (const start of [...dependencies.keys()].sort()) {
    const paths = new Map([[start, start]]);
    for (const [owner, path] of paths) {
      for (const dep of dependencies.get(owner) ?? []) {
        if (dep === start) return { declared, cycle: path + " -> " + dep };
        if (!paths.has(dep)) paths.set(dep, path + " -> " + dep);
      }
    }
  }
  return { declared };
}

function directFamilyImports(edges: Graph, files: string[]) {
  const errors: string[] = [];
  for (const file of files) {
    const owner = /^src\/(library|movies|tv|db)\//.exec(file)?.[1];
    if (!owner) continue;
    for (const dep of edges.get(file) ?? []) {
      const target = /^src\/(library|movies|tv|media)\//.exec(dep)?.[1];
      const other = packageOf(dep);
      const crossSource = target && target !== "media" && target !== owner;
      const crossPackage = other && families.includes(other) && other !== (owner === "library" ? "books" : owner);
      if (owner === "db" ? target : crossSource || crossPackage) errors.push(file + " -> " + dep);
    }
  }
  return errors.join("\n");
}

export function boundaries(root: string): Check[] {
  root = realpathSync(root);
  const files = Array.from(new Bun.Glob("{packages,src}/**/*").scanSync({ cwd: root }))
    .filter(f => source.test(f) && !f.includes("/node_modules/") && !/\.(test|spec)\./.test(f)).sort();
  const edges = graph(root, files);
  const checks: Check[] = [];
  function check(label: string, error?: string) {
    const id = "BD" + String(checks.length + 1).padStart(2, "0");
    checks.push({ id, label, pass: !error, detail: error || "OK" });
  }
  for (const owner of [...families, "engine"]) {
    const roots = files.filter(f => f.startsWith("packages/" + owner + "/"));
    if (owner !== "engine") check(owner + ": private, independently typed", independentlyTyped(root, owner, roots));
    const absent = roots.length ? undefined : "no sources in packages/" + owner;
    check(owner + ": isolated dependencies", absent || crossings(edges, roots, dep => forbidden(dep, owner)));
    if (owner === "engine") check("Generic engine has no family dispatch", absent || familyBranch(root, roots));
  }
  const src = files.filter(file => file.startsWith("src/"));
  const packages = files.filter(file => file.startsWith("packages/"));
  const application = packages.filter(file => packageOf(file) === "application");
  const { declared, cycle } = packageDependencies(root, edges);
  check("Only the worker and its bootstrap reach worker internals",
    crossings(edges, src.filter(file => !worker(file) && file !== bootstrap), worker));
  check("Packages cannot reach src", crossings(edges, packages, dep => dep.startsWith("src/")));
  check("Package dependencies are acyclic", cycle);
  check("application: private, independently typed", independentlyTyped(root, "application", application));
  // Application contracts include persisted media discriminants, unlike
  // engine dispatch. Bound their dependencies, not the vocabulary of DTOs.
  const core = new Set(["application", "engine", "policy"]);
  const allowed = (name: string) => name === "zod" || name === "node:crypto" ||
    (name.startsWith("@podible/") && core.has(name.slice("@podible/".length)));
  check("application: contracts, capabilities and providers only", [
    !application.length && "no sources in packages/application",
    crossings(edges, application, dep => !core.has(packageOf(dep) ?? "") && !allowed(dep)),
    ...(declared.get("application") ?? []).filter(name => !allowed(name))
      .map(name => "packages/application/package.json -> " + name),
  ].filter(Boolean).join("\n"));
  check("No direct cross-family or database-to-adapter imports", directFamilyImports(edges, src));
  return checks;
}

function revisionChecks(rev: string) {
  const git = (...args: string[]) => execFileSync("git", args, { cwd: repo, maxBuffer: 128 * 1024 ** 2 });
  const tree = git("rev-parse", "--verify", "--end-of-options", rev + "^{tree}").toString().trim();
  const root = mkdtempSync(join(tmpdir(), "podible-boundaries-"));
  try {
    const paths = git("ls-tree", "--name-only", tree).toString().split("\n")
      .filter(p => /^(packages|src|package\.json|tsconfig.*\.json)$/.test(p) || source.test(p));
    if (!paths.includes("packages")) return boundaries(root);
    execFileSync("tar", ["-xf", "-", "-C", root], { input: git("archive", tree, ...paths) });
    const modules = join(root, "node_modules");
    mkdirSync(join(modules, "@podible"), { recursive: true });
    for (const name of readdirSync(join(repo, "node_modules")))
      if (!name.startsWith(".") && name !== "@podible")
        symlinkSync(join(repo, "node_modules", name), join(modules, name));
    for (const name of readdirSync(join(root, "packages")))
      symlinkSync(join(root, "packages", name), join(modules, "@podible", name));
    return boundaries(root);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}

if (import.meta.main) console.log(JSON.stringify(process.argv[2] ? revisionChecks(process.argv[2]) : boundaries(repo)));
