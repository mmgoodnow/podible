import { createScanner, SyntaxKind } from "typescript/unstable/ast";
import { applicationGraph, applicationViolations } from "../../history/application-boundaries";
import { audit, sources } from "../../history/writers";

// Supply reviewed production roots when those modules exist. Never classify
// docs/engine-contract or the test family as production evidence.
type Roots = {
  values: string[];
  readers: Record<string, string[]>;
  composition: string[];
};
const current: Roots = { values: [], readers: {}, composition: [] };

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
      const modules = [...edges.keys()].filter(file => p.endsWith("/") ? file.startsWith(p) : file === p);
      if (!modules.length) errors.push("unresolved production root " + p);
      for (const file of modules) {
        if (owners.has(file)) errors.push("overlapping roots for " + file);
        owners.set(file, owner);
      }
    }
  }
  register("engine", ["packages/engine/"]);
  register("values", roots.values);
  register("composition", roots.composition);
  if (!Object.keys(roots.readers).length) errors.push("missing production reader registrations");
  for (const [family, paths] of Object.entries(roots.readers)) register("reader/" + family, paths);

  // Check every edge inside a pure layer, including type-only imports and
  // barrels. A helper outside a reviewed root cannot serve as a bridge.
  for (const [from, imports] of edges) {
    const owner = owners.get(from);
    for (const to of imports) {
      const target = owners.get(to);
      if (owner === target) continue;
      if ((owner && owner !== "composition" && target !== "values") ||
          (target?.startsWith("reader/") && owner !== "composition"))
        errors.push(from + " -> " + to);
    }
  }
  return errors.sort();
}

export async function inspect() {
  const files = sources();
  const graph = applicationGraph(process.cwd());
  const writers = await audit(files);
  const layers = boundaries(graph.edges, current);
  const { modules, callbacks } = obsolete(files);
  const violations = applicationViolations(graph);
  const failures = writers.filter(row => !row.pass).map(row => row.id + " " + row.detail);
  for (let i = 1; i <= 10; i++) {
    const id = "WR" + String(i).padStart(2, "0");
    if (!writers.some(row => row.id === id)) failures.push("missing writer audit " + id);
  }
  return { scanned: graph.edges.size, writers: writers.length, modules, callbacks, layers, violations, failures };
}
