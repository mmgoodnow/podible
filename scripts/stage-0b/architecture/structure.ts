import { unusedRuntimeFunctions } from "./runtime-exports";
import { createScanner, SyntaxKind } from "typescript/unstable/ast";
import { applicationGraph, applicationViolations, reachable } from "../../history/application-boundaries";
import { audit, sources } from "../../history/writers";
import { discoveryViolations } from "./discovery";
import { schedulingViolations } from "./scheduling";

type Roots = {
  values: string[];
  readerHelpers?: string[];
  sharedReaders?: Record<string, string[]>;
  readers: Record<string, string[]>;
  composition: string[];
};
const current: Roots = {
  values: ["packages/engine/values/evidence.ts", "packages/engine/values/engine.ts", "packages/engine/values/family.ts",
    "packages/engine/values/publication.ts"],
  readerHelpers: ["packages/engine/values/reading.ts"],
  sharedReaders: { "packages/engine-readers/video.ts": ["movies", "tv"] },
  readers: {
    // Each family starts with its production entry point, followed by its private modules.
    books: ["packages/engine-readers/books.ts", "packages/engine-readers/book-titles.ts",
      "packages/engine-readers/book-filenames.ts", "packages/engine-readers/book-parts.ts"],
    movies: ["packages/engine-readers/movies.ts"],
    tv: ["packages/engine-readers/tv.ts", "packages/engine-readers/episode-coordinates.ts",
      "packages/engine-readers/episode-numbers.ts"],
  },
  composition: ["src/runtime/lifecycle-readers.ts"],
};

const retired = /^src\/worker\/(?:book-(?:input|selection|progress|registration|recovery)|video-(?:input|attempt|selection|transfer|settlement|import|publication)|ordered-[^/]+|bindings\/(?:books|video|ordered|families))\.ts$/;

export function obsolete(files: Map<string, string>) {
  const modules: string[] = [], callbacks: string[] = [];
  for (const [file, source] of files) {
    if (retired.test(file)) modules.push(file);
    if (file.endsWith(".sql") || (!source.includes("AcquisitionPlan") &&
        file !== "src/worker/acquisition.ts" && file !== "src/worker/acquisition-types.ts")) continue;
    const scan = createScanner(true, undefined, source);
    while (scan.scan() !== SyntaxKind.EndOfFile) {
      if (scan.getTokenText() !== "type" && scan.getTokenText() !== "interface") continue;
      if (scan.scan() !== SyntaxKind.Identifier) continue;
      const name = scan.getTokenText();
      if (name === "AcquisitionPlan" || (name === "Projection" && file === "src/worker/acquisition.ts")
        || (name === "Intent" && file === "src/worker/acquisition-types.ts"))
        callbacks.push(file + " " + name);
    }
  }
  return { modules: modules.sort(), callbacks: callbacks.sort() };
}

export function boundaries(edges: Map<string, Set<string>>, roots: Roots) {
  const owners = new Map<string, string>();
  const errors: string[] = [];
  function register(owner: string, paths: string[]) {
    if (!paths.length) errors.push("missing production roots for " + owner);
    for (const p of paths) {
      const modules = [...edges.keys()].filter(file => {
        // Only the named shared modules may live under the engine without
        // belonging to the decision layer. Unreviewed helpers stay private.
        if (owner === "engine" && ["values", "reader-helpers"].includes(owners.get(file) ?? "")) return false;
        return p.endsWith("/") ? file.startsWith(p) : file === p;
      });
      if (!modules.length) errors.push("unresolved production root " + p);
      for (const file of modules) {
        if (owners.has(file)) errors.push("overlapping roots for " + file);
        owners.set(file, owner);
      }
    }
  }
  register("values", roots.values);
  if (roots.readerHelpers) register("reader-helpers", roots.readerHelpers);
  for (const file of Object.keys(roots.sharedReaders ?? {})) register("reader/shared", [file]);
  register("engine", ["packages/engine/"]);
  register("composition", roots.composition);
  if (!Object.keys(roots.readers).length) errors.push("missing production reader registrations");
  for (const [family, paths] of Object.entries(roots.readers)) register("reader/" + family, paths);

  // Check every edge inside a pure layer, including type-only imports and
  // barrels. A helper outside a reviewed root cannot serve as a bridge.
  for (const [from, imports] of edges) {
    const owner = owners.get(from);
    if (from.startsWith("packages/engine-readers/") && !owner?.startsWith("reader/"))
      errors.push("unregistered reader module " + from);
    for (const to of imports) {
      const target = owners.get(to);
      if (owner === target) continue;
      if (target === "reader-helpers" && owner?.startsWith("reader/")) continue;
      if (target === "reader/shared" && roots.sharedReaders?.[to]?.some(name => owner === "reader/" + name)) continue;
      if ((owner && owner !== "composition" && target !== "values") ||
          target === "reader-helpers" ||
          (target?.startsWith("reader/") && owner !== "composition"))
        errors.push(from + " -> " + to);
    }
  }
  return errors.sort();
}

export function readerLoadingErrors(runtime: Map<string, Set<string>>, roots: Roots) {
  const errors: string[] = [];
  for (const [entry, ...modules] of Object.values(roots.readers)) {
    if (!roots.composition.some(root => runtime.get(root)?.has(entry)))
      errors.push("composition must load " + entry);
    const loaded = reachable(runtime, [entry]);
    for (const file of modules) if (!loaded.has(file)) errors.push(entry + " must load " + file);
  }
  return errors;
}

export async function inspect() {
  const files = sources();
  const graph = applicationGraph(process.cwd());
  const writers = await audit(files);
  const layers = boundaries(graph.edges, current);
  layers.push(...discoveryViolations(files, graph.edges), ...schedulingViolations(files, graph));
  layers.push(...readerLoadingErrors(graph.runtime, current));
  const { modules, callbacks } = obsolete(files);
  callbacks.push(...await unusedRuntimeFunctions(files));
  const violations = applicationViolations(graph);
  const failures = writers.filter(row => !row.pass).map(row => row.id + " " + row.detail);
  for (let i = 1; i <= 10; i++) {
    const id = "WR" + String(i).padStart(2, "0");
    if (!writers.some(row => row.id === id)) failures.push("missing writer audit " + id);
  }
  return { scanned: graph.edges.size, writers: writers.length, modules, callbacks, layers, violations, failures };
}
